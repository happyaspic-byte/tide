# tide 검증 기록

Linux 한 대에서 실제 `tide` 프로세스와 로컬 TCP·TLS 연결을 사용했다. 아래 결과는 이 조건에서의 관측값이다. 실제 DS920+ 디스크, Tailscale 직접 연결과 릴레이, 모바일 기기, 전원 손실이나 장기 무인 운전에 대한 판단은 별도의 실기기 검증이 필요하다.

## 검증 환경

- Debian 13 x86_64, 컨테이너 CPU 한도 4코어, 메모리 한도 32 GiB, 로컬 overlay 파일 시스템
- Rust 1.100.1 stable 및 최소 버전 Rust 1.89.0, 저장소의 `Cargo.lock`, Python 3.12.14
- 비교 기준은 변경 전 커밋 `f1fd241`이다. 성능 시험은 두 쪽 모두 같은 버전의 배포용 바이너리를 사용했다.
- Python 스크립트는 Python 3.9 이상을 사용한다. 파일과 데이터 디렉터리는 매번 임시 경로에 만들며 Tailscale 자동 탐색은 끈다. 저장 공간이 충분한 볼륨에 `TMPDIR`를 지정할 수 있다. 1 GiB 복구 시험에는 원본·양쪽 청크·조립 파일을 담을 수 있게 최소 5 GiB의 여유 공간을 권장한다.

## 빌드와 회귀 검사

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
cargo test --workspace --locked
cargo test --workspace --release --locked
cargo +1.89.0 test --workspace --locked
cargo build --workspace --release --locked
```

Rust 1.100.1의 디버그·배포용 최적화·musl 정적 최적화 빌드와 Rust 1.89.0의 디버그 빌드에서 각각 **116개** 테스트를 통과했다. CLI는 실제 `tide`와 `tidectl`을 실행한다. 동기화 통합 테스트는 임시 노드를 만들고 TCP·TLS를 사용한다.

| 범위 | 테스트 수 | 주요 확인 사항 |
|---|---:|---|
| tide-core | 39 | DB 마이그레이션, 인덱스 순번, 청크 검증, 초대 정보, 경로와 충돌 이름 |
| tide-net | 8 | 메시지 왕복, TLS, Tailscale 응답 파싱 |
| tide-node 단위 | 19 | 충돌 판단, 세션 중단, 청크 배분, 작은 파일 동시 요청 |
| 파일 시스템 통합 | 15 | 스캔 실패·마운트 복구, 대량 삭제 보류, GC, 복원 및 DB 실패 시 원복 |
| 동기화 통합 | 25 | 오프라인 합류·승인, 피어 제거, 양방향 전파, 충돌·손상·재시작 |
| tide-api | 5 | 인증, API 응답, 파일 목록 페이지, 정리와 승인 |
| tide-cli | 5 | HTTP 응답 조립, JSON 출력, 이름 해석, 합류 대기와 정상 종료 |

병렬로 파일을 수신하면 작은 파일이 먼저 완성될 수 있다. 충돌 사본을 검증하는 테스트는 임시 파일 개수나 다른 경로의 전송 순서에 의존하지 않고, 필요한 최종 경로와 내용이 모두 일치할 때까지 기다린다. 수정 후 동기화 테스트 25개를 10개 스레드로 디버그와 배포용 빌드에서 각각 24회 반복해 **총 1,200회 모두 통과**했다. 아래 명령으로 같은 검사를 실행할 수 있다.

```sh
(
  set -e
  for i in $(seq 1 24); do
    cargo test --locked -p tide-node --test sync_integration -- --test-threads 10
    cargo test --release --locked -p tide-node --test sync_integration -- --test-threads 10
  done
)
```

## 작은 파일과 변경 전송

```sh
python3 scripts/bench_sync.py --files 10000 --edits 5
python3 scripts/bench_sync.py --files 100000 --edits 10 --timeout 900
for i in 1 2 3; do
  python3 scripts/bench_sync.py --files 256 --edits 3 --rtt-ms 20
done
```

[측정 스크립트](../scripts/bench_sync.py)는 서로 다른 21바이트 파일을 미리 만든다. 폴더 등록 요청부터 응답까지를 색인 시간으로, 초대 발급 직전부터 수신 측 색인에서 해당 파일 수가 확인될 때까지를 최초 동기화 시간으로 잰다. 그 뒤 **모든 파일의 바이트**를 비교한다. 수정 지연은 한 파일을 덮어쓴 시점부터 상대 디스크에 같은 내용이 나타날 때까지 20ms 간격으로 관측한다. 동기화 확인 주기는 시험용 100ms이며 제품 기본값은 500ms다. 시간에는 운영체제 캐시, HTTP 조회와 스케줄링의 영향이 포함된다.

| 파일 수와 버전 | 최초 색인 | 최초 동기화 | 수정 중앙값 / 최대 | 합산 CPU 시간 | 단일 노드 최대 RSS |
|---|---:|---:|---:|---:|---:|
| 1만 · `f1fd241` | 3.441초 | 12.410초 | 368 / 404ms | 14.133초 | 94.4 MiB |
| 1만 · 변경 후 | 1.949초 | 12.249초 | 203 / 304ms | 11.067초 | 19.0 MiB |
| 10만 · 변경 후 | 12.471초 | 112.429초 | 202 / 265ms | 94.697초 | 75.6 MiB |

파일 1만 개를 전송한 한 쌍의 실행에서 최초 동기화 시간은 비슷했다. 같은 파일을 5번 수정했을 때 반영 시간 중앙값은 약 45% 줄었다. 단일 노드의 최대 RSS는 약 80% 줄었다. 이 수치는 시험별로 달라질 수 있다.

10만 개 파일의 내용이 모두 일치했다. 최초 전송을 마친 뒤 송신 측에서 3초간 관측한 색인 전송·파일 검사·청크 제공은 각각 0건이었다. 이어서 같은 파일을 10번 수정하자 색인 항목 전송, 묶음 전송, 파일 검사와 청크 제공이 각각 10건 증가했다.

256개 파일에 왕복 지연 20ms를 추가하고 변경 전과 변경 후를 순서대로 번갈아 세 번씩 실행했다. 최초 동기화 시간의 중앙값은 **11.149초에서 3.010초로 약 73% 감소**했다.

| 버전 | 1회 | 2회 | 3회 | 중앙값 |
|---|---:|---:|---:|---:|
| `f1fd241` | 11.151초 | 11.149초 | 11.076초 | 11.149초 |
| 변경 후 | 3.010초 | 3.115초 | 2.963초 | 3.010초 |

Linux에서 출력하는 CPU 시간은 `getrusage(RUSAGE_CHILDREN)`가 집계한 두 노드의 사용자·커널 시간 합계다. 최대 상주 메모리(peak RSS)는 두 프로세스 중 더 큰 값으로, 전체 시험 동안의 최댓값이다. 파일을 생성하고 결과를 비교하는 Python 프로세스는 두 값 모두에서 제외된다.

`--rtt-ms`는 시험용 로컬 TCP 연결에서 양방향으로 각각 지정값의 절반만큼 전달을 지연한다. 호스트 네트워크 설정은 건드리지 않는다. 이 시험에는 실제 WAN의 손실·대역폭 제한과 릴레이 특성이 포함되지 않는다.

### 이전 버전과의 통신

기존 실행 파일의 경로를 `OLD_TIDE`에 지정하면 각 방향을 확인할 수 있다. 두 조합 모두 1,050개 파일의 초기 내용과 이후 5회 수정 내용이 일치했다. 이전 버전이 송신하는 색인에는 기존 전송 방식이 적용된다.

```sh
python3 scripts/bench_sync.py --peer "$OLD_TIDE" --files 1050 --edits 5
python3 scripts/bench_sync.py --binary "$OLD_TIDE" --peer target/release/tide --files 1050 --edits 5
```

### 기존 DB 업그레이드

변경 전 바이너리로 보관용 임시 노드 두 대를 만들고 520개 파일을 공유했다. 한 파일은 두 번째 버전으로 수정하고 다른 파일은 휴지통에 보냈다. 두 노드를 종료한 뒤 기존 DB에 `file_state` 테이블이 없음을 확인하고, 각 노드에서 서로 다른 파일을 수정했다.

새 정적 바이너리로 같은 데이터 디렉터리와 포트를 사용해 시작했다. 초대를 다시 받지 않고 양방향 수정이 반영됐다. 이전 버전에서 만든 파일 이력과 휴지통 기록을 각각 복원한 뒤 두 노드의 520개 파일을 전부 대조했다. 한 번 더 재시작해 기기 ID, 폴더 ID, 연결 상태, `file_state` 행 수와 두 DB의 무결성을 확인했다.

실제 업데이트 전에는 데몬을 종료하고 사용자 파일과 데이터 디렉터리를 함께 백업한다. 키·DB·청크 저장소가 함께 있어야 기존 기기와 이력을 이어 쓸 수 있다.

## 세 기기의 변경과 복구

```sh
python3 scripts/check_convergence.py --rounds 30
python3 scripts/check_recovery.py --mib 1024
```

- [세 기기 시험](../scripts/check_convergence.py)은 기기별로 분리한 경로에서 파일 생성, 교체, 이름 변경, 삭제를 동시에 수행한다. 세 번째 회차마다 두 수신 기기를 번갈아 끈 상태로 편집한 뒤 다시 시작한다. 30회 동안 10번 재시작했고, 매회 세 기기의 상대 경로와 파일별 SHA-256을 예상 목록과 대조했다. 최종적으로 기기마다 **2,628개** 파일이 일치했다. 같은 경로에서의 동시 수정은 별도의 Rust 통합 테스트로 검증한다.
- [강제 종료 시험](../scripts/check_recovery.py)은 임시 수신 프로세스만 두 번 강제 종료한다. 1 GiB 난수 파일의 4,096개 청크 중 첫 종료 후 1,029개가 남았다. 재시작 후 3,067개만 다시 요청했다. 파일 조립 중 두 번째 종료 후에는 새 청크 요청이 없었다. 완성 파일의 SHA-256과 원본이 일치했고 미완료 기록·임시 파일이 남지 않았다. 양쪽 DB의 `PRAGMA integrity_check` 결과가 `ok`였다. 종료 시점에 따라 청크 개수는 달라진다.

## x86_64 정적 빌드

정적 빌드에는 Rust의 `x86_64-unknown-linux-musl` 표준 라이브러리와 대상용 C 컴파일러가 필요하다. 일반적인 Linux 환경에서 `musl-gcc`를 쓴다면 다음과 같이 빌드한다.

```sh
rustup target add x86_64-unknown-linux-musl
export CC_x86_64_unknown_linux_musl=musl-gcc
cargo build -p tide-cli --locked --release --target x86_64-unknown-linux-musl
cargo test --workspace --locked --release --target x86_64-unknown-linux-musl
file target/x86_64-unknown-linux-musl/release/{tide,tidectl}
```

이 환경에서는 C 컴파일러로 Zig 0.14.1을 썼다. `CC_x86_64_unknown_linux_musl`에 아래와 같은 Bash 실행 파일의 경로를 지정했다. Rust의 대상 이름을 Zig 형식으로 지정해 중복 전달을 피한다.

```bash
#!/usr/bin/env bash
set -eu
args=()
for arg in "$@"; do
  if [[ "$arg" != "--target=x86_64-unknown-linux-musl" ]]; then args+=("$arg"); fi
done
exec zig cc -target x86_64-linux-musl "${args[@]}"
```

`file`과 `readelf -l`로 두 실행 파일의 static PIE 형식과 외부 로더가 없음을 확인했다. 압축을 풀어 `tide` 데몬과 `tidectl` 클라이언트로 폴더 등록, JSON 상태 조회, 청크 정리 미리보기를 실행했다. 같은 바이너리로 세 기기 시험을 9회 반복해 최종 801개 파일을 대조했다. 256 MiB 복구 시험에서는 1,024개 청크 중 256개를 재사용하고 나머지 768개만 받았다.

## 컨테이너와 대시보드

```sh
docker build -t tide:local-verification .
python3 scripts/check_container.py --image tide:local-verification
python3 scripts/check_dashboard.py --chromium /usr/bin/chromium
```

- [Docker 시험](../scripts/check_container.py)은 사전에 빌드한 로컬 이미지만 사용한다. 임시 내부 네트워크에 일반 사용자 `tide`로 두 컨테이너를 띄우고 호스트 포트를 열지 않는다. 기기별 관리 토큰을 매번 새로 만들어 컨테이너 환경 변수로 전달한다. 초대, 파일 전송, SIGTERM 종료 코드 0, 재시작 후 누락 변경 적용, 역방향 전송, GC 미리보기를 확인하고 시험 컨테이너·해당 볼륨·임시 네트워크를 제거했다. 이 환경은 첫 빌드에서 호스트 CA가 필요해 `docker build`에 `--secret id=cargo_ca,src=/etc/ssl/certs/ca-certificates.crt`를 추가했다. 이후 BuildKit 캐시를 이용해 `docker build --network=none`으로 최종 이미지를 빌드했다. 로컬 이미지를 `docker save`로 내보내고 `docker load`로 다시 불러와 같은 시험을 통과했다.
- 데이터 디렉터리와 사용자 폴더를 별도 Docker 볼륨에 둔 상태로 컨테이너를 종료해 제거했다. 두 볼륨을 새 컨테이너에 연결한 후 기존 기기 ID, 폴더 ID와 파일 내용을 확인하고 이전 컨테이너에서 생성한 파일 이력을 복원했다. 이 시험은 Docker의 로컬 볼륨을 사용했다. DSM 공유 폴더의 ACL은 확인하지 않았다.
- [대시보드 시험](../scripts/check_dashboard.py)은 Python `playwright` 패키지와 Chromium이 필요하다. Playwright 관리 브라우저를 쓰면 `--chromium`을 생략한다. Playwright 1.62.0과 Chromium 156에서 50개 단위 페이지 이동, 삭제 기록 필터, 따옴표·한글이 있는 경로의 이력 복원, 청크 정리 미리보기·취소·실행, 폴더 제거 취소를 확인했다. 너비 320·390·1,280px에서 가로 넘침이 없었다. 실제 모바일 앱 테스트는 별도로 남아 있다.

## Windows x64 실행 파일

Linux에서 MinGW-w64와 Rust의 `x86_64-pc-windows-gnu` 대상으로 아래 명령을 실행했다.

```sh
rustup target add x86_64-pc-windows-gnu
cargo build --release --locked --target x86_64-pc-windows-gnu -p tide-cli
```

Wine 10에서 [Windows 시작 파일](../scripts/Start-Tide.cmd)로 `tide.exe`를 실행하고 `tidectl.exe status`로 상태를 확인했다. 시험용 Tailscale 명령은 로컬 주소 `127.0.0.1`을 반환하도록 설정했다. Linux와 Windows 실행 파일이 각각 초대를 발급하는 두 경우 모두 한글 하위 경로의 파일을 복사하고 양쪽 수정과 1,100,000바이트 난수 파일 전송 결과를 바이트 단위로 비교했다. 실제 Windows의 NTFS, 방화벽과 Tailscale 연결은 별도 검증이 필요하다.
