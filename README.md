# tide

**tide**는 Tailscale 위에서 동작하는 자체 구현 파일 동기화 도구(MVP)다. Resilio Sync 대체를 목표로 2026년에 클린룸으로 새로 작성했으며, 폴더 단위 양방향 동기화·토렌트 방식 청크 전송(분할·해시 검증·이어받기)·기기 ed25519 신원 기반 TLS(mTLS)·초대 링크·충돌 사본·히스토리/휴지통·선택 동기화·읽기전용 공유(쓰기 승인제)를 제공한다. 관리 평면은 CLI(`tide`/`tidectl`), REST API, 내장 웹 대시보드다.

> 이 저장소는 **MVP**다. 단위·통합 테스트는 모두 통과하지만, 실제 시놀로지 NAS·모바일에서는 아직 실행 검증하지 않았다. 속도·대역폭·CPU/메모리 부하 수치는 측정하지 않았으며 문서에도 적지 않는다.

---

## 1. 아키텍처

```
관리 평면   tide-cli (tide/tidectl) · tide-api (REST, axum) · 정적 웹 대시보드
             ── 폴더·피어·설정·이벤트·진행률·히스토리·휴지통·쓰기 승인
동기화 계층  폴더 스캔 · 변경 감지(notify + 재스캔) · 변경 저널 · 파일 인덱스(SQLite WAL)
             · 버전/충돌/휴지통 · 선택 동기화(.tideignore, 기기별 제외, 하위 경로)
세션 계층    피어 세션 · 기기 ed25519 신원 · rustls mTLS(자체 서명 ed25519 인증서)
             · Signed Hello/HelloAck(논스 바인딩) · 폴더별 ACL
전송 계층    자체 청커(BLAKE3, 기본 256 KiB 고정 청크) · manifest(피스맵) · 해시 검증
             · 청크 단위 이어받기 · ChaCha20-Poly1305 폴더 키 암호화
발견 계층    Tailscale `status --json` 피어 목록(online, IPv4 우선) + 수동 피어 주소
             ── 공개 트래커·DHT·릴레이·LAN 브로드캐스트·UPnP 없음
```

Resilio의 토렌트식 청크 전송 개념을 따르되, BitTorrent 프로토콜·`librqbit`은 쓰지 않고 자체 청커로 구현했다(의존성·프로토콜을 단순하게 유지하기 위해). 상세 설계는 [`docs/DESIGN.md`](docs/DESIGN.md).

### 크레이트

| 크레이트 | 역할 |
|---|---|
| `crates/tide-core` | 인덱스·저널 DB(SQLite WAL), 청커/manifest, 청크 저장소, 폴더 키 암호화, ed25519 신원, 초대 링크, `.tideignore`/제외 규칙, 충돌 파일명, 설정 |
| `crates/tide-net` | 와이어 프로토콜(bincode 프레임), TLS(자체 서명 ed25519 인증서 검증), Tailscale 발견 |
| `crates/tide-node` | 동기화 엔진: 폴더 스캔, 파일 감시, 피어 세션/동기화 루프, 충돌 해소, 버전/휴지통, 읽기전용 승인 |
| `crates/tide-api` | REST API(axum) + 내장 정적 웹 대시보드(`web/index.html`) |
| `crates/tide-cli` | 바이너리 `tide`, `tidectl` (데몬 `serve` + REST 클라이언트 CLI) |

---

## 2. 빌드

요구사항: Rust(stable, 1.75+), C 컴파일러(gcc/clang/zig cc 등 — `rusqlite` 번들 SQLite 컴파일에 필요).

```sh
cargo build --release
# 결과물: target/release/tide , target/release/tidectl
cargo test --workspace
```

`Cargo.lock`이 저장되어 있어 `--locked` 빌드가 가능하다. `Dockerfile`도 포함되어 있다(`docker build -t tide:0.1.0 .`).

---

## 3. 빠른 시작 (2대)

두 기기가 같은 Tailscale tailnet에 있고, 서로의 tailnet IP로 7654 포트에 닿는다고 가정한다. 데이터 디렉터리 기본값은 `~/.tide`(환경변수 `TIDE_DATA_DIR`).

```sh
# 기기 A (예: NAS) — 피어 리스너와 관리 API를 tailnet 주소에만 연다
tide serve --data-dir ~/.tide \
  --listen 100.64.0.2:7654 --advertise-addr 100.64.0.2:7654 \
  --api-listen 100.64.0.2:8787 --api-token '<긴 랜덤 토큰>' --device-name nas

# 기기 A에서 폴더 추가 → 색인 → 초대 링크 발급 (링크는 지금 한 번만 전체 표시된다)
tide folder add ~/Docs --name Docs
tide invite Docs                 # 기본: 1회용 · 24시간 만료 · 읽기/쓰기
# 읽기전용(쓰기 승인제)으로 공유하려면:  tide invite Docs --read-only

# 기기 B
tide serve --data-dir ~/.tide --listen 100.64.0.3:7654 --advertise-addr 100.64.0.3:7654 --no-tailscale
tide join 'tide://invite/...' ~/Docs
tide status
```

- CLI는 기본적으로 `http://127.0.0.1:8787`의 API에 붙는다. 다른 주소/토큰은 `--api http://100.64.0.2:8787 --api-token …` 또는 환경변수 `TIDE_API`, `TIDE_API_TOKEN`.
- 웹 대시보드: `http://<노드>:8787/` (토큰 설정 시 `http://<노드>:8787/?token=<토큰>`).
- `tide serve`는 첫 실행 시 `<data_dir>/config.json`을 만든다. Tailscale은 `tailscale status --json` CLI로 발견하며, 없으면 미사용으로 표시되고 수동 피어 주소만 쓴다.
- API를 루프백이 아닌 주소에 열면 `api_token`이 **필수**다(설정 검증 단계에서 거부).

### CLI 명령 요약

```
tide serve [--config F] [--data-dir D] [--listen ADDR] [--api-listen ADDR|none]
           [--advertise-addr ADDR] [--device-name N] [--manual-peer host:port]
           [--api-token T] [--no-watch] [--no-tailscale] [--sync-tick-ms N] [--chunk-size N]
tide status                              전체 상태(폴더·피어·전송·발견·이벤트·통계)
tide identity                            기기 id/이름/주소
tide folder list|add <path>|rm|rescan|files <id>|exclude <id> p1,p2|subpaths <id> a,b
tide invite <folder> [--read-only] [--expires SEC] [--multi-use]
tide join <tide://invite/...> <local path> [--name N]
tide peer list|add <host:port>|rm <device_id>
tide events [--limit N] [--since ID]
tide history <folder> <path>             파일 버전 히스토리
tide restore <folder> <path> <version_id>
tide trash list|restore <id>             휴지통(30일 보관)
tide requests list|approve <folder> <req>|reject <folder> <req>
tide discovery                           Tailscale/수동 피어 발견 상태
```

모든 명령에 `--json`을 붙이면 JSON 원문을 출력한다. `<folder>` 인자에는 폴더 id(앞부분 가능) 또는 이름을 쓸 수 있다.

### REST API 요약

`/api` 아래에 노출되며 CLI·웹 대시보드가 쓰는 것과 같다. 쓰기는 비밀번호급 취급 대상(초대 링크)을 제외하면 제한 없다.

```
GET  /api/status                 기기·폴더·피어·전송·발견·최근 이벤트·통계
GET  /api/identity
GET  /api/folders                POST /api/folders {path,name}
GET  /api/folders/:id            DELETE /api/folders/:id
GET  /api/folders/:id/files      POST /api/folders/:id/rescan
PUT  /api/folders/:id/options    {selected_subpaths?, excludes?}
GET  /api/folders/:id/history?path=…     POST /api/folders/:id/restore {path,version_id}
POST /api/folders/:id/invite {read_only?,expires_in_secs?,one_time?}   ← 전체 링크는 이 응답에서 1회만
GET  /api/folders/:id/invites    DELETE /api/invites/:id (폐기)
POST /api/invites/accept {link,path,name?}
GET  /api/folders/:id/requests   POST /api/folders/:id/requests/:req/approve|reject
GET  /api/peers                  POST /api/peers {address}   DELETE /api/peers/:device_id
GET  /api/events?since=&limit=   GET /api/trash   POST /api/trash/:id/restore
GET  /api/discovery              GET /api/partials/:id
```

---

## 4. 기능 목록 (1차 MVP)

| # | 기능 | 구현 내용 |
|---|---|---|
| F1 | 폴더 동기화 | 양방향, 재시작 후 SQLite 인덱스·청크 저장소·manifest로 이어서 동기화 |
| F2 | 변경 저널 | `notify` 감시(200ms 디바운스) → 재스캔, 시작 시 재스캔 복구, `journal` 테이블에 변경 기록 |
| F3 | 파일 인덱스 | SQLite WAL: 경로·파일 해시·크기·mtime·버전·기기 id·동기화 기준 해시 |
| F4 | 초대 링크 | `tide://invite/<base64url(json)>`에 폴더 id·폴더 키·주소·읽기전용 여부·invite id·토큰·만료·1회용 포함, ed25519 서명. 기본 1회용·24h, 폐기(revoke) API |
| F5 | 세션 암호화 | 기기 ed25519 키(`identity.key`, 0600), 자체 서명 ed25519 X.509 인증서로 rustls mTLS, Hello/HelloAck 논스 서명으로 TLS 키=기기 id 바인딩, 청크는 ChaCha20-Poly1305 폴더 키로 암호화 |
| F6 | Tailscale 발견 | `tailscale status --json`의 `Peer`/`TailscaleIPs`(online·IPv4 우선) + 수동 피어 주소 + 초대 링크의 초대자 주소 |
| F7 | 웹·CLI 관리 | REST API 전 기능 + 내장 대시보드(폴더/피어/전송 진행률/요청/휴지통/이벤트/히스토리) + CLI |
| F8 | 충돌 처리 | 동시 수정 시 양쪽 버전을 `(version, device_id)`로 결정적 우선순위 결정, 패배 쪽이 `파일명 (충돌 - 기기명).확장자`로 보존(양 기기에 전파), `conflict` 이력·이벤트 기록 |
| F9 | 히스토리 | 파일 변경마다 이전 버전 기록(경로당 기본 10개), 청크 저장소에서 복원. 원격 삭제는 30일 휴지통 경유 후 복원 |
| F10 | 선택 동기화 | `.tideignore`(gitignore 문법), 기기별 제외 패턴, 하위 경로 선택(`selected_subpaths`) — 제외 경로는 내려받지도 올리지도 않음 |
| F11 | 읽기전용 공유 | 읽기전용 폴더는 로컬 변경 시 `write_requests`를 만들고 소유자에게 승인 요청, 소유자가 승인하면 ACL이 읽기/쓰기로 바뀌고 그때 변경이 전파됨 |

2차(이번에 구현하지 않음): 속도 제한·시간대 스케줄, 웹훅/알림, 파일 잠금, 모바일 사진 백업(native 클라이언트), 다중 피어 대역폭 분산, 휴지통 기간 설정, 감시 폴더 통계, CLI 패키지 배포·자동 업데이트, 패스프레이즈 파생 키(기밀 폴더) 등.

---

## 5. 보안 기본값과 기밀 취급

- **바인드**: 기본 리스너 `127.0.0.1:7654`, API `127.0.0.1:8787`. 운영에서는 tailnet IP를 지정한다. 공인 포트를 여는 기능·UPnP·트래커·DHT·릴레이는 없다. 루프백이 아닌 API 주소는 `api_token` 없이는 설정 검증에서 거부한다.
- **TLS**: 양쪽이 자체 서명 ed25519 인증서를 제시하고, 상대 인증서의 ed25519 SPKI·서명 알고리즘·자체 서명·유효기간을 검증한다. `disable_cert_check` 같은 완화 옵션은 없다. 세션 계층에서 인증서 공개키 = Hello의 `device_id`를 확인하고 논스 서명으로 재생을 막는다.
- **초대 링크 = 비밀번호급**: 링크 안에 폴더 키가 들어 있으므로 얻은 사람은 누구나 폴더 키를 가진다(ed25519 서명은 위·변조 방지일 뿐 기밀은 아니다).
  - 링크는 **생성 직후 1회만** 전체 표시한다(CLI 출력·생성 API 응답·대시보드 토스트). 목록 조회(`GET /api/folders/:id/invites`)에는 링크·토큰 해시·폴더 키가 나오지 않는다.
  - 로그(tracing)·콘솔·이벤트 스트림에는 링크와 키를 마스킹해서만 남긴다(`tide_core::mask`). 이벤트 메시지에 링크·토큰·키를 넣지 않는다(테스트로 검증).
  - 기본값은 **1회용 + 24시간 만료**이며 `tide invite … --multi-use --expires N`으로만 바꾼다. `DELETE /api/invites/:id`(revoke)로 언제든 폐기한다.
  - 폴더 키는 데이터 디렉터리의 SQLite(`tide.db`)에 저장된다 — 디스크/디렉터리 권한과 전체 디스크 암호화에 의존한다.
- **알려진 한계 (지금 고치지 않고 기록만 함)**: 청크 nonce를 평문 청크 해시에서 결정적으로 파생한다(`blake3("tide-chunk-nonce-v1:" + chunk_hash)`). 그래서 **같은 폴더 키 아래에서는 같은 평문 청크가 항상 같은 암호문**이 되고, 청크 저장소를 읽을 수 있는 사람은 어떤 파일들이 같은 블록을 공유하는지(중복 여부) 알 수 있고 평문 후보를 알고 있으면 존재 여부를 시험할 수 있다. 폴더 키가 다르면 비교할 수 없다. 이는 이어받기·중복 제거의 이점을 위해 MVP에서 받아들인 설계이며, 2차에서 청크별 랜덤 nonce(또는 keyed PRF)로 바꾸는 것을 TODO로 남긴다(`crates/tide-core/src/crypto.rs`).
- **패스프레이즈 파생 키(기밀 폴더)**: 이번 범위에서 **만들지 않는다**. 링크에 키를 싣지 않고 패스프레이즈(argon2 등)에서 폴더 키를 파생하는 방식은 2차 로드맵.
- **삭제**: 원격 삭제는 즉시 지우지 않고 `~/.tide/trash/`로 이동 후 30일 보관(기본)하며 API/CLI로 복원할 수 있다. 로컬 삭제도 이전 버전을 히스토리에 남긴다.
- **경로 안전**: 원격 경로는 상대 경로만 허용(`..`·절대 경로·백슬래시·`.tide`·`.sync`·임시 파일명 거부), 폴더 밖으로 나가는 심볼릭 링크 통과/덮어쓰기 거부. 폴더 안의 심볼릭 링크·특수 파일은 색인하지 않는다.
- **비밀 키**: `identity.key`, `priority` 등 어떤 키도 저장소에 커밋하지 않는다. 테스트는 임시 디렉터리와 랜덤 키만 쓴다.

---

## 6. 기존 Resilio Sync 폴더 채택(마이그레이션)

확정된 규칙: **Resilio와의 바이트·프로토콜·DB 호환은 하지 않는다.** 기존 폴더를 tide 폴더로 그대로 채택하되 새로 전체 색인한다.

1. **동시 사용 금지**: Resilio Sync와 tide를 같은 폴더에 동시에 물리지 않는다. Resilio에서 해당 폴더를 일시중지하거나(또는 Resilio 서비스 중지) 두고 진행한다.
2. `tide folder add <경로>` 하면:
   - `.sync/` 디렉터리는 **기본 제외**한다(색인·동기화·수정 안 함). `.sync/Archive`도 건드리지 않는다.
   - `.sync/IgnoreList`(없으면 구 이름 `/.SyncIgnore`)가 있으면 **1회만** 읽어 `.tideignore`로 가져온다. 기존 `.tideignore`가 있으면 덮어쓰지 않고 없는 패턴만 뒤에 병합한다(중복 제거, 헤더 주석 추가). 없으면 조용히 건너뛴다. 가져오면 `resilio_adopted` 이벤트가 남는다.
   - 기존 `*.Conflict` 파일은 이름·내용을 바꾸지 않고 그대로 둔다. tide에게는 일반 파일로 보이므로 다른 기기로 동기화된다(필요 없으면 직접 정리).
   - 파일 해시를 새로 계산해 전체를 색인한다(Resilio 인덱스·청크는 재사용하지 않음). 파일이 많으면 첫 동기화에 시간이 걸린다.
3. 확인: `tide status`, `tide folder files <folder>`로 `.sync/`가 빠졌고 `*.Conflict`·`.tideignore`가 보이는지 확인한다.
4. 되돌리려면 `tide folder rm <folder>` 또는 `tide` 중지 후 Resilio를 다시 시작하면 된다(로컬 파일은 그대로 남는다).

---

## 7. 검증 순서 (확정)

**1순위: 시놀로지 DS920+ → 2순위: 모바일은 tailnet 웹/CLI 임시 → native 모바일 클라이언트는 2차.**

이 저장소 작업에서는 실제 NAS 접속·설치·측정을 하지 않았다. 아래는 절차와 전제만 적는다.

### 7.1 시놀로지 DS920+ (우선 검증 대상)

전제:
- DS920+ (x86_64), DSM 7.x, Container Manager(Docker) 또는 SSH·작업 스케줄러 사용 가능
- NAS에 Tailscale 패키지 설치·로그인되어 tailnet에 있고, 데스크톱과 같은 tailnet
- 공유 폴더 하나를 tide 폴더로 사용(예: `/volume1/homes/<user>/Docs`), 데이터 디렉터리용 영속 볼륨(예: `/volume1/docker/tide-data`)
- 방화벽에서 tailnet 대역(`100.64.0.0/10`)의 7654(피어)·8787(관리 API)만 허용. 공인 포트 개방 금지
- 같은 폴더를 Resilio가 쓰고 있지 않을 것(§6)

방법 A — Docker (저장소의 `Dockerfile` 사용):
```sh
# 빌드는 리눅스 x86_64 + Docker가 있는 곳에서 (NAS에서 바로 빌드해도 됨)
docker build -t tide:0.1.0 .
# NAS(Container Manager 터미널)에서 — tailnet 주소는 `tailscale ip -4`로 확인
docker run -d --name tide --restart unless-stopped --network host \
  -e TIDE_DATA_DIR=/data \
  -v /volume1/docker/tide-data:/data \
  -v /volume1/homes/<user>/Docs:/folders/Docs \
  tide:0.1.0 serve --data-dir /data --device-name ds920 \
    --listen 100.x.y.z:7654 --advertise-addr 100.x.y.z:7654 \
    --api-listen 100.x.y.z:8787 --api-token '<긴 랜덤 토큰>'
```
- `--network host`가 필요하다(tailnet IP 바인드). API를 `100.x`로 여는 경우 `--api-token`이 필수다.
- 폴더 추가·초대는 데스크톱에서 API/CLI로: `tide --api http://100.x.y.z:8787 --api-token … folder add /folders/Docs --name Docs`
- 대시보드: `http://100.x.y.z:8787/?token=<토큰>`

방법 B — 정적 바이너리(musl 권장):
```sh
rustup target add x86_64-unknown-linux-musl
# 링커는 musl-gcc 또는 zig cc 등으로 지정 (예: 링커 래퍼를 .cargo/config.toml 또는 CARGO_TARGET_…_LINKER로)
cargo build --release --target x86_64-unknown-linux-musl -p tide-cli
# target/x86_64-unknown-linux-musl/release/tide 를 NAS의 /volume1/docker/tide/bin/tide 로 복사 후 실행권한 부여
```
- 실행: `tide serve --data-dir /volume1/docker/tide-data --listen 100.x.y.z:7654 --advertise-addr 100.x.y.z:7654 --api-listen 100.x.y.z:8787 --api-token '<토큰>'`
- 부팅 시 자동 시작은 DSM 작업 스케줄러(부팅 트리거) 또는 `nohup`/systemd 대체 스크립트로. DSM 7 glibc 차이를 피하려면 musl 정적 빌드를 권장한다.

확인 체크리스트(아직 실측 전 — 이 순서로 진행):
1. `tide status`에 리스너 주소·폴더가 보이고, 웹 대시보드가 tailnet 안에서 열린다.
2. 데스크톱에서 초대 링크로 합류 → NAS→데스크톱, 데스크톱→NAS 양방향 생성/수정/삭제가 반영된다.
3. 같은 파일 동시 수정 → 양쪽에 `(충돌 - 기기명)` 사본이 생긴다.
4. 히스토리 복원·휴지통 복원 동작.
5. 읽기전용 초대 → 쓰기 승인 흐름.
6. NAS 서비스 재시작 후 이어서 동기화.
7. 기존 Resilio 폴더 채택(§6)은 위 검증이 끝난 뒤 백업해 두고 진행.

### 7.2 모바일 (임시)

- tailnet 안에서 **웹 대시보드**(브라우저로 `http://<노드 tailnet IP>:8787/?token=…`) 또는 CLI(Termux/SSH)로 임시 사용한다.
- Android/iOS native 클라이언트는 아직 없다(2차). 파일 단위 placeholder 선택 동기화도 아직 없어, 휴대폰에는 `selected_subpaths`(하위 경로 선택)와 기기별 제외 패턴으로 필요한 범위만 동기화하는 것을 권한다.

---

## 8. 테스트

```sh
cargo test --workspace
```

- 단위 테스트: `tide-core`(32), `tide-net`(8), `tide-node`(7), `tide-api`(1)
- 통합 테스트(`crates/tide-node/tests/sync_integration.rs`) — 실제 TCP + TLS 세션을 루프백에서 맺는 두 노드:
  1. 생성→전파, 양방향 생성, 수정 전파, 삭제 전파(휴지통 경유)와 휴지통 복원, **재시작 후 재개·따라잡기**
  2. **충돌**: 연결이 끊긴 동안 양쪽 동시 수정 → 결정적 승자 + 양쪽에 `(충돌 - 기기명)` 사본 + 양쪽 이력에 `conflict` 기록
  3. **초대 링크**: 만료 거부, 1회용(두 번째 사용 거부), 폐기 거부, **읽기전용 + 쓰기 승인/거부**
  4. **히스토리 복원**(수정 2회 뒤 이전 버전 복원이 다시 전파), **선택 동기화**(`.tideignore`, 기기별 제외, 하위 경로 선택)
  5. **청크 이어받기**: 일부 청크를 미리 채워 둔 상태에서 나머지만 요청해 파일이 완성됨(서버가 내보낸 청크 수로 확인)
  6. **Resilio 폴더 채택 + 마스킹**: `.sync/` 제외와 `IgnoreList`→`.tideignore` 1회 가져오기, `*.Conflict` 보존·동기화, 이벤트·상태·초대 목록에 링크·토큰·폴더 키 비노출
- API 통합 테스트(`crates/tide-api/tests/api_smoke.rs`): 인증(401/200), 폴더·초대·합류·동기화·이벤트·폐기·404 오류를 REST만으로 수행
- CI: `.github/workflows/ci.yml` — `cargo fmt --check`, `cargo clippy -- -D warnings`, `cargo test --workspace --locked` (ubuntu-latest)

---

## 9. 알려진 한계 (MVP)

- 청크 암호화 nonce가 평문 해시 유래(§5) — 같은 폴더 키에서 동일 청크=동일 암호문.
- 패스프레이즈 파생 키(기밀 폴더) 없음 — 2차.
- 파일·경로 메타데이터(파일명·크기)는 로컬 DB에 평문, 전송 구간만 TLS로 보호.
- 동기화는 피어 세션마다 tick(기본 500ms)마다 폴더의 **전체 Entry 목록**을 교환하는 방식(델타 아님). 큰 폴더에서는 트래픽이 커질 수 있다.
- 청크 요청은 순차 처리, 세션당 동시 전송은 제한적(multiple peer 대역폭 분산 없음).
- 오래된 버전·휴지통이 참조하지 않는 청크의 가비지 컬렉션이 없다(디스크 사용량 증가).
- 초대를 받았는데 초대한 피어가 오프라인이면 폴더 행은 만들고 재시도하지만, 그 사이 프로세스가 재시작되면 대기 중인 claim은 메모리에만 있어 다시 `join`해야 할 수 있다.
- 웹 대시보드는 폴링 기반(2초)이고 파일 선택 동기화 UI(placeholder)는 없다.
- 심볼릭 링크·특수 파일은 동기화하지 않는다.
- 실제 NAS·모바일에서의 동작과 속도·부하는 아직 검증·측정하지 않았다.
