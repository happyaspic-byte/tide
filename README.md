# tide

**tide**는 Tailscale 위에서 동작하는 자체 구현 파일 동기화 도구(MVP)다. Resilio Sync 대체를 목표로 2026년에 클린룸으로 새로 작성했으며, 폴더 단위 양방향 동기화·토렌트 방식 청크 전송(분할·해시 검증·이어받기)·기기 ed25519 신원 기반 TLS(mTLS)·초대 링크·충돌 사본·히스토리/휴지통·선택 동기화·읽기전용 공유(쓰기 승인제)·초기 합류 보호·대량 삭제 가드·기본 제외 목록·여러 피어에서의 병렬 청크 수신을 제공한다. 관리 평면은 CLI(`tide`/`tidectl`), REST API, 내장 웹 대시보드다.

> Linux에서 두 프로세스 간 파일 10만 개 전송, 강제 종료 후 1 GiB 이어받기, 두 Docker 컨테이너 간 양방향 동기화를 확인했다. [검증 방법과 결과](docs/VALIDATION.md)에 환경과 측정 범위를 정리했다. 실제 DS920+·모바일·Tailscale 경로의 속도와 장기 안정성은 아직 검증하지 않았다.

---

## 1. 아키텍처

```
관리 평면   tide-cli (tide/tidectl) · tide-api (REST, axum) · 정적 웹 대시보드
             ── 폴더·피어·설정·이벤트·진행률·히스토리·휴지통·쓰기 승인
동기화 계층  폴더 스캔 · 변경 경로 감시와 전체 재검사 · 변경 저널 · 파일 인덱스(SQLite WAL)
             · 버전/충돌/휴지통 · 선택 동기화(.tideignore, 기기별 제외, 하위 경로)
세션 계층    피어 세션 · 증분 인덱스 전송 · 기기 ed25519 신원 · rustls mTLS(자체 서명 ed25519 인증서)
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

Windows 10·11 x64에서는 [Windows 시작 안내](docs/WINDOWS.md)에 따라 실행 파일과 시작 스크립트를 같은 폴더에 두고 사용한다.

Rust stable 1.89 이상과 C 컴파일러가 필요하다. TLS 클라이언트와 서버는 모두 `ring`을 사용하며 CMake가 필요 없다. 데이터 디렉터리 잠금에 표준 라이브러리의 `File::try_lock`을 쓰고, `rusqlite`는 SQLite를 함께 빌드한다.

```sh
cargo build --workspace --release --locked
cargo test --workspace --locked
export PATH="$PWD/target/release:$PATH"
```

빌드 결과는 `target/release/tide`와 `target/release/tidectl`이다. Docker BuildKit 또는 정적 바이너리를 사용한 설치는 §7.1을 참고한다.

---

### Linux 설치와 업데이트

Linux x86_64·aarch64에서는 배포 압축 파일과 `SHA256SUMS`가 있는 **신뢰할 수 있는 로컬 디렉터리**를 지정한다. 기본 설치 위치는 `~/.local`이다. 체크섬은 파일 손상을 감지하지만 배포자 신원을 보증하지 않는다. 다른 사용자가 쓸 수 있는 경로를 업데이트 채널로 지정하지 않는다.

```sh
python3 scripts/install.py ./dist
python3 scripts/install.py ./dist --auto-update  # 다음 실행부터 시작할 때 업데이트 확인
python3 scripts/install.py --disable-auto-update
python3 scripts/install.py --rollback
```

업데이트할 때 현재 설치본이 손상됐으면 롤백 대상으로 지정하지 않는다. 이전 정상 버전이 있는 경우에만 해당 버전으로 복귀할 수 있다.

## 3. 빠른 시작 (2대)

두 기기가 같은 Tailscale tailnet에 있고, 서로의 tailnet IP로 7654 포트에 닿는다고 가정한다. 데이터 디렉터리 기본값은 `~/.tide`(환경변수 `TIDE_DATA_DIR`).

`serve --config`와 함께 지정할 때 데이터 디렉터리 우선순위는 `--data-dir`, `TIDE_DATA_DIR`, JSON의 `data_dir`, 기본값 순이다. 기존 기기의 ID와 이력을 유지하려면 같은 데이터 디렉터리를 사용한다.

```sh
# 기기 A의 첫 번째 터미널에서 데몬 실행. 관리 API는 기본 루프백 주소를 유지한다.
tide serve --data-dir ~/.tide --device-name nas \
  --listen 100.64.0.2:7654 --advertise-addr 100.64.0.2:7654

# 기기 A의 두 번째 터미널에서 폴더 등록과 초대 링크 발급
tide folder add ~/Docs --name Docs
tide invite Docs
# 읽기 전용 공유가 필요하면 tide invite Docs --read-only

# 기기 B의 첫 번째 터미널
tide serve --data-dir ~/.tide \
  --listen 100.64.0.3:7654 --advertise-addr 100.64.0.3:7654

# 기기 B의 두 번째 터미널에서 위 링크와 비어 있는 폴더 사용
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
tide folder list | add <path> [--name N] | rm <id>
tide folder rescan <id> [--allow-mass-delete]
tide folder confirm-deletes <id> [--revision <revision>]
tide folder files <id> [--tombstones] [--limit N [--after <path>]]
tide folder gc <id> [--apply]
tide folder exclude <id> p1,p2 | subpaths <id> a,b
tide invite <folder> [--read-only] [--expires SEC] [--multi-use]
tide join <tide://invite/...> <local path> [--name N] [--preserve-existing]
tide peer list|add <host:port>|rm <device_id>
tide events [--limit N] [--since ID]
tide history <folder> <path>             파일 버전 히스토리
tide restore <folder> <path> <version_id>
tide trash list|restore <id>             휴지통(30일 보관)
tide requests list|approve <folder> <req>|reject <folder> <req>
tide discovery                           Tailscale/수동 피어 발견 상태
```

조회·관리 명령에 `--json`을 붙이면 구조화된 JSON을 출력한다. 폴더는 전체 ID, 유일한 ID 앞부분 또는 유일한 이름으로 지정한다. 이름이 겹치면 `tide folder list`에서 ID를 확인한다.

### REST API 요약

CLI와 대시보드는 같은 API를 사용한다. `api_token`을 설정했다면 요청에 `Authorization: Bearer <token>`을 넣는다.

```
GET  /api/status                 기기·폴더·피어·전송·발견·최근 이벤트·통계
GET  /api/identity
GET  /api/folders                POST /api/folders {path,name}
GET  /api/folders/:id            DELETE /api/folders/:id
GET  /api/folders/:id/files?limit=50&after=...&deleted=false
POST /api/folders/:id/rescan {allow_mass_delete?}
POST /api/folders/:id/confirm-deletes {revision?}
POST /api/folders/:id/gc {apply?}
POST /api/folders/:id/integrity
PUT  /api/folders/:id/options    {selected_subpaths?, excludes?}
GET  /api/folders/:id/history?path=…     POST /api/folders/:id/restore {path,version_id}
POST /api/folders/:id/invite {read_only?,expires_in_secs?,one_time?}   ← 전체 링크는 이 응답에서 1회만
GET  /api/folders/:id/invites    DELETE /api/invites/:id (폐기)
POST /api/invites/accept {link,path,name?,preserve_existing?}
GET  /api/folders/:id/requests   POST /api/folders/:id/requests/:req/approve|reject
GET  /api/peers                  POST /api/peers {address}   DELETE /api/peers/:device_id
GET  /api/events?since=&limit=   GET /api/trash   POST /api/trash/:id/restore
GET  /api/discovery              GET /api/partials/:id
```

파일 목록을 나눠 읽으려면 `limit`에 1~1000을 지정하고 응답의 `next_after` 경로를 URL 인코딩해 다음 요청의 `after`로 넘긴다. `deleted=false`는 활성 파일, `true`는 삭제 기록만 반환한다. 필터를 생략하면 `files`와 `tombstones`를 함께 조회하고, `limit`을 생략하면 기존처럼 전체를 반환한다. 대시보드는 50개씩 조회하며 파일별 이력과 복원을 제공한다.

---

## 4. 기능 목록

| # | 기능 | 구현 내용 |
|---|---|---|
| F1 | 폴더 동기화 | 양방향, 재시작 후 SQLite 인덱스·청크 저장소·manifest로 이어서 동기화 |
| F2 | 변경 저널 | `notify` 이벤트를 200ms 동안 모아 변경 경로를 검사하고, 시작·삭제·디렉터리 변경 시 전체를 재검사한다. 변경은 `journal`에 기록한다. |
| F3 | 파일 인덱스 | SQLite WAL: 경로·파일 해시·크기·mtime·버전·기기 id·동기화 기준 해시 |
| F4 | 초대 링크 | `tide://invite/<base64url(json)>`에 폴더 id·폴더 키·주소·읽기전용 여부·invite id·토큰·만료·1회용 포함, ed25519 서명. 기본 1회용·24h, 폐기(revoke) API |
| F5 | 세션 암호화 | 기기 ed25519 키(`identity.key`, 0600), 자체 서명 ed25519 X.509 인증서로 rustls mTLS, Hello/HelloAck 논스 서명으로 TLS 키=기기 id 바인딩, 청크는 ChaCha20-Poly1305 폴더 키로 암호화 |
| F6 | Tailscale 발견 | `tailscale status --json`의 `Peer`/`TailscaleIPs`(online·IPv4 우선) + 수동 피어 주소 + 초대 링크의 초대자 주소 |
| F7 | 웹·CLI 관리 | REST API 전 기능 + 내장 대시보드(폴더/피어/전송 진행률/요청/휴지통/이벤트/히스토리) + CLI |
| F8 | 충돌 처리 | 동시 수정 시 양쪽 버전을 `(version, device_id, file_hash)`로 결정적 우선순위 결정, 패배 쪽이 `파일명 (충돌 - 기기명).확장자`로 보존(양 기기에 전파), `conflict` 이력·이벤트 기록 |
| F9 | 히스토리 | 파일 변경마다 이전 버전 기록(경로당 기본 10개), 청크 저장소에서 복원. 원격 삭제는 30일 휴지통 경유 후 복원 |
| F10 | 선택 동기화 | `.tideignore`(gitignore 문법), 기기별 제외 패턴, 하위 경로 선택(`selected_subpaths`) — 제외 경로는 내려받지도 올리지도 않음 |
| F11 | 읽기 전용 공유 | 오프라인 쓰기 요청과 승인·거절 결과를 저장하고 재연결 때 전송한다. 승인하면 해당 기기의 폴더 전체가 쓰기 가능해지며 다른 대기 요청도 승인 처리된다. |
| F12 | 초기 합류 보호 | 비어 있지 않은 로컬 폴더로 합류하면 기본 **거부**(`join_refused` 이벤트·오류). `--preserve-existing`(API `preserve_existing: true`)이면 기존 로컬 파일을 `(충돌 - 기기명)` 사본으로 남기고 합류(`join_preserved_existing` 이벤트) — 양쪽 파일 모두 보존 |
| F13 | 대량 삭제 가드 | 한 스캔에서 삭제로 판정된 파일이 절대 개수(기본 20) 초과 **또는** 색인 활성 파일 대비 비율(기본 25%, 삭제 2개 이상부터) 초과면 삭제 전파를 보류. 폴더 상태(`pending_mass_delete`)·이벤트(`mass_delete_held`)로 노출하고, `tide folder rescan <id> --allow-mass-delete` / `tide folder confirm-deletes <id>` / `POST /api/folders/:id/confirm-deletes`로 확인해야 반영. 이동·이름변경(같은 해시가 새 경로로 추가된 경우)은 해시 기반으로 정상 처리되고 가드에 계산되지 않음 |
| F14 | 기본 제외 목록 | NAS 시스템 메타데이터·OS 불필요 파일·오피스 임시 파일을 내장 기본으로 제외. `.tideignore`의 `!` 규칙(예: `!@eaDir/`)으로 해제 가능 |
| F15 | 병렬 청크 수신 | 한 파일의 빠진 청크를 연결된 여러 피어에서 동시에 당겨온다. 청크별 해시 검증·청크 단위 이어받기 유지. 응답 실패·중단·느린 피어는 이 다운로드에서 제외하고 남은 피어로 계속한다. 동시 피어는 `transfers[].parallel_peers`로 노출 |
| F16 | 증분 전송 | 연결별로 폴더마다 마지막으로 보낸 변경 순번을 기억하고 이후 변경된 경로만 전송한다. |
| F17 | 청크 정리 | 현재 파일과 이력·휴지통·미완료 전송을 보호하며 정리할 수 있는 용량을 먼저 보여 준다. |

속도 제한과 시간대별 동기화, 웹훅, 파일 잠금, 모바일 전용 앱, 자동 업데이트는 아직 제공하지 않는다.

### 4.1 기본 제외 목록 (F14)

`IgnoreMatcher`가 `.tideignore`보다 먼저 내장 패턴을 불러온다(뒤에 오는 패턴이 이기므로 사용자 `.tideignore`가 우선). 기본 목록:

```
@eaDir            #recycle          #snapshot         @SynoResource
@tmp              .@__thumb         .DS_Store         Thumbs.db
desktop.ini       ~$*               .Spotlight-V100   .fseventsd
```

- NAS(시놀로지) 공유 폴더의 `@eaDir`·`#recycle`·`#snapshot`·`@SynoResource` 썸네일/휴지통/스냅샷 메타데이터, OS 불필요 파일(`.DS_Store`·`Thumbs.db`·`desktop.ini`·`.Spotlight-V100`·`.fseventsd`), 오피스 잠금/임시 파일(`~$*`)이 색인·동기화되지 않는다.
- **해제**: `.tideignore`에 `!@eaDir/`처럼 `!` 규칙을 쓰면 해당 기본 패턴보다 우선한다(디렉터리는 먼저 디렉터리를 해제해야 안의 파일이 포함됨 — gitignore와 같은 규칙). 예: `!@eaDir/`. 다른 기본 패턴은 그대로 유지된다.
- 이 목록에 해당하던 파일이 이전 버전에서 이미 색인돼 있었다면 다음 스캔에서 선택 해제(`local_unselect`)로 로컬 행만 지우고 삭제를 피어로 전파하지 않는다.

### 4.2 초기 합류 보호 — A1 (F12)

- `join_folder()`는 합류 대상 로컬 폴더에 (기본 제외를 뺀) 파일이 하나라도 있으면 기본적으로 **거부**한다. 폴더 행·ACL을 만들지 않고, `join_refused` 이벤트를 남기며 오류를 반환한다(CLI·API에 안내 문구 포함).
- `tide join <link> <path> --preserve-existing`(API `POST /api/invites/accept {link, path, preserve_existing: true}`): 합류 전에 기존 로컬 파일을 각각 `파일명 (충돌 - 기기명).확장자` 유일 사본으로 rename해 둔 뒤 합류를 진행한다. 따라서 소유자 파일은 원래 경로로 도착하고, 기존 로컬 파일은 충돌 사본으로 남아 양쪽에 모두 보존된다. `join_preserved_existing` 이벤트가 남는다.
- `.tideignore`는 데이터가 아닌 설정 파일로 보고 보존 대상에서 제외한다(그대로 둠). 기본 제외 목록에 해당하는 파일(예: `.DS_Store`)은 애초에 합류 거부 조건에 세지 않고 건드리지 않는다.
- 보존 합류가 초대 거부(사용됨·폐기 등)로 실패하면 rename을 원래대로 되돌린다(`join_preserve_rolled_back` 이벤트).

- 초대한 기기가 오프라인이면 `tide status`에 합류 대기가 표시된다. 초대 정보는 기기 키로 암호화해 보관하고 데몬 재시작 뒤에도 만료 전까지 연결을 재시도한다. 취소할 때는 `tide folder rm <id>`로 등록을 해제한다. 로컬 파일은 유지된다.

### 4.3 대량 삭제 가드 — A2 (F13)

마운트 해제·권한 상실로 폴더가 비어 보일 때 대량 삭제가 피어로 퍼지는 것을 막는다.

- 한 번의 스캔에서 삭제로 판정된 파일 수 `D`(이동·이름변경 제외)가
  - (a) `mass_delete_max_files`(기본 **20**) **초과**, 또는
  - (b) `mass_delete_max_ratio_percent`(기본 **25%**) **초과** — `D ≥ mass_delete_ratio_min_files`(기본 **2**)일 때만 비율 규칙 적용
  이면 삭제(톰스톤)를 만들지 않고 **보류**한다.
- 보류 상태는 `GET /api/status`·`GET /api/folders/:id`의 폴더 항목 `pending_mass_delete`(`count`, `indexed_files`, `ratio_percent`, `reason`, `sample_paths`…)와 이벤트 `mass_delete_held`로 노출된다. CLI `tide status`·`tide folder rescan`에도 표시된다.
- 대시보드 또는 `tide status --json`에서 보류 경로와 `revision`을 확인한 뒤 `tide folder confirm-deletes <id> --revision <revision>`으로 승인한다. API는 `POST /api/folders/:id/confirm-deletes`에 `{"revision":"…"}`을 보낸다. 경로·버전·해시 중 하나라도 달라지면 새 목록을 다시 확인해야 한다. 구형 클라이언트가 값을 생략해도 서버에 저장된 보류 목록과 현재 목록이 일치해야 전파된다.
- 파일이 일부만 돌아와 임계치 아래로 내려가도 보류를 유지한다. 후보가 전부 사라지면 자동 해제한다. 디렉터리를 끝까지 읽지 못한 스캔은 색인을 갱신하지 않는다.
- `tide folder rescan <id> --allow-mass-delete`와 API의 `{"allow_mass_delete":true}`는 **해당 스캔에서 발견된 모든 삭제**를 곧바로 전파한다. 이전 목록을 확인하는 용도로는 `confirm-deletes`를 쓴다.
- 이동·이름 변경은 같은 스캔에서 추가된 파일과 해시가 일치하는 경로를 일대일로 짝지어 보류 대상에서 뺀다.
- 임계치 설정은 `config.json`의 `mass_delete_max_files`, `mass_delete_max_ratio_percent`, `mass_delete_ratio_min_files`(0이면 해당 규칙 비활성).

### 4.4 병렬 청크 수신 — P1 (F15)

- 한 파일의 청크를 연결된 여러 피어 세션에서 동시에 당겨온다. 각 피어 세션의 writer·reader로 직접 요청·응답을 주고받아(세션 메인 루프가 다른 작업으로 바쁘더라도 응답) 서로 다른 피어의 청크를 병렬로 받는다.
- 설정(`config.json`, 기본값): `swarm_max_peers` **4** (동시 피어 수), `swarm_chunks_per_peer` **4** (피어당 동시 청크), `swarm_max_inflight` **16** (전체 동시 요청 상한), `swarm_chunk_timeout_ms` **5000** (한 청크 요청 타임아웃 — 넘으면 느린 피어로 보고 이 다운로드에서 제외).
- **셋 중 하나라도 0 또는 1이면 기존 순차 다운로드 경로**를 그대로 쓴다(회귀 없음).
- 청크마다 기존과 똑같이 ChaCha20-Poly1305 복호화 + BLAKE3 해시 검증을 통과해야 저장한다. 저장된 청크도 복호화와 해시 검증을 통과한 경우에만 재사용한다. 손상된 청크는 다시 받는다.
- 응답 실패·타임아웃·연결 끊김·검증 실패(손상 청크)를 낸 피어는 그 파일 다운로드에서 제외하고, 할당됐던 청크는 다른 피어로 다시 요청한다. 피어가 해당 청크를 갖고 있지 않다고 답하면 그 청크만 다른 피어로 재시도한다. 남은 피어가 하나도 없을 때만 다운로드가 실패한다.
- 서로 다른 작은 파일(256 KiB 이하)은 피어당 동시 요청 한도 안에서 함께 요청한다. 수신 측은 최대 32개 항목을 적용할 때마다 폴더 잠금을 반납한다. 큰 파일 하나가 전송되는 동안에는 같은 폴더의 스캔이 기다릴 수 있다.
- 진행 중인 다운로드의 현재 병렬 피어 수는 `GET /api/status`의 `transfers[].parallel_peers`와 대시보드 전송 카드에 표시된다. 피어 제외는 이벤트 `swarm_peer_dropped`로 남는다.
- [검증 기록](docs/VALIDATION.md)에 루프백 실측과 지연을 추가한 비교 결과가 있다.

### 시간대별 대역폭과 선택 다운로드

```sh
tide serve --upload-limit-bps 1000000 --download-limit-bps 4000000 \
  --bandwidth-schedule 22:00-06:00=500000:2000000
```

기기 전체 청크 전송에 적용한다. 단위는 바이트/초이며 0은 무제한이다. UTC 기준 `시작-종료=업로드:다운로드` 구간을 반복 지정한다. 저장된 구간은 `--clear-bandwidth-schedule`로 해제한다. 업로드 제한이 지나치게 낮으면 상대 기기의 청크 요청이 시간 초과될 수 있다.

대시보드에서 상대 경로로 파일 다운로드를 요청하거나 개별 파일을 제외·재포함한다. 무결성 검사 결과에서 복구한 청크 수와 확인할 경로를 확인한다.
### 4.5 변경 전송과 디스크 관리

CLI는 폴더 등록과 무결성 검사에서 초기 검색이 끝날 때까지 120초 제한 없이 기다린다. 대규모 폴더에서 명령을 중단했다면 다시 등록하기 전에 `tide status`로 등록 여부를 확인한다.

대용량 파일의 매니페스트는 여러 페이지로 나눠 전송한다. 기존 프레임 한도를 넘는 파일은 양쪽 기기를 모두 업데이트해야 한다. 연결이 끊기면 매니페스트는 처음부터 요청하고 검증된 파일 청크는 재사용한다.

`.tideignore`를 읽을 수 없거나 제외 규칙이 잘못되면 규칙을 무시하는 대신 동기화를 보류한다. 권한이나 문법을 수정한 뒤 다시 검색한다.

최초 연결 때는 512개씩 나눠 색인을 보낸다. 재연결 시 양쪽의 수신 확인 기록이 일치하면 변경분만 보낸다. 하위 경로 선택이나 제외 규칙을 바꾼 경우 해당 폴더 색인을 다시 요청한다. `GET /api/status`의 `stats`에서 전송한 경로 수와 묶음 수(`index_entries_sent`, `index_batches_sent`), 검사한 파일 수(`files_examined`), 전체·증분 스캔 횟수(`full_scans`, `incremental_scans`) 누계를 확인할 수 있다.

```sh
tide folder gc Docs             # 정리할 수 있는 청크 수와 바이트 확인
tide folder gc Docs --apply     # 현재 참조 관계를 다시 검사한 뒤 정리
```

대시보드의 청크 정리도 미리보기 후 확인을 거친다. 현재 파일·이력·휴지통·미완료 전송이 참조하지 않고 마지막으로 기록한 지 24시간 이상 된 청크만 정리한다. 참조 정보를 읽을 수 없으면 삭제를 시작하지 않는다. `config.json`에서 `gc_interval_hours`는 기본값이 0이다. 양의 정수로 설정하고 데몬을 재시작하면 시작 직후 한 번 실행하고 지정한 시간 간격으로 반복한다.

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
- **비밀 키**: `identity.key`, `tide.db`, 토큰을 포함한 `config.json`은 저장소에 커밋하지 않는다. 테스트는 임시 디렉터리와 랜덤 키만 쓴다.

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

아래 절차는 실제 NAS를 연결해 검증할 때 사용한다. Linux에서 완료한 시험과 한계는 [검증 기록](docs/VALIDATION.md)에 있다.

### 7.1 시놀로지 DS920+ (우선 검증 대상)

전제:
- DS920+ (x86_64), DSM 7.x, Container Manager(Docker) 또는 SSH·작업 스케줄러 사용 가능
- NAS에 Tailscale 패키지 설치·로그인되어 tailnet에 있고, 데스크톱과 같은 tailnet
- 공유 폴더 하나를 tide 폴더로 사용(예: `/volume1/homes/<user>/Docs`), 데이터 디렉터리용 영속 볼륨(예: `/volume1/docker/tide-data`)
- 방화벽에서 tailnet 대역(`100.64.0.0/10`)의 7654(피어)·8787(관리 API)만 허용. 공인 포트 개방 금지
- 같은 폴더를 Resilio가 쓰고 있지 않을 것(§6)

#### 방법 A · Docker

BuildKit을 지원하는 Docker로 빌드한다. 컨테이너는 일반 사용자 `tide`로 실행된다. 호스트에서 마운트할 두 디렉터리에 이 UID/GID가 읽고 쓸 권한이 있는지 확인한다. `docker run --rm --entrypoint id tide:0.1.0`으로 확인할 수 있다. 이번에 빌드한 이미지의 UID와 GID는 모두 999다.

```sh
# 빌드는 리눅스 x86_64 + Docker가 있는 곳에서 (NAS에서 바로 빌드해도 됨)
docker build -t tide:0.1.0 .
# 이미지를 전달받았다면 위 빌드 대신 docker load -i tide-0.1.0-docker-linux-amd64.tar.gz

# NAS에서 실행하기 전에 DSM_USER와 TIDE_API_TOKEN을 환경 변수로 설정한다.
NAS_IP="$(tailscale ip -4)"
docker run -d --name tide --restart unless-stopped --network host \
  -e TIDE_DATA_DIR=/data -e TIDE_API_TOKEN \
  -v /volume1/docker/tide-data:/data \
  -v "/volume1/homes/${DSM_USER:?}/Docs:/folders/Docs" \
  tide:0.1.0 serve --data-dir /data --device-name ds920 \
    --listen "$NAS_IP:7654" --advertise-addr "$NAS_IP:7654" \
    --api-listen "$NAS_IP:8787"
```
- 사내 프록시의 CA가 필요한 빌드 환경은 `docker build --secret id=cargo_ca,src=/etc/ssl/certs/ca-certificates.crt -t tide:0.1.0 .`처럼 신뢰하는 CA 묶음을 빌드에만 전달할 수 있다.
- 예시는 `--network host`를 사용해 NAS의 tailnet IP에 바인드한다. `NAS_IP`가 실제로 할당된 주소인지 확인한다. 루프백 외부에 API를 열려면 `TIDE_API_TOKEN`이나 `--api-token`이 필요하다. 컨테이너 안에서는 호스트의 Tailscale CLI를 사용할 수 없으므로 광고 주소를 명시했다.
- 폴더 추가·초대는 데스크톱에서 API/CLI로: `tide --api http://100.x.y.z:8787 --api-token … folder add /folders/Docs --name Docs`
- 대시보드: `http://100.x.y.z:8787/?token=<토큰>`

#### 방법 B · Linux x86_64 정적 바이너리

```sh
rustup target add x86_64-unknown-linux-musl
# musl-gcc가 설치된 빌드 환경
export CC_x86_64_unknown_linux_musl=musl-gcc
cargo build --locked --release --target x86_64-unknown-linux-musl -p tide-cli
# target/x86_64-unknown-linux-musl/release/tide 를 NAS의 /volume1/docker/tide/bin/tide 로 복사 후 실행권한 부여
```
- `musl-gcc`가 없는 환경에서 Zig를 사용한 빌드와 시험 절차는 [검증 기록](docs/VALIDATION.md)에 있다. 미리 빌드한 압축 파일을 받았다면 압축을 풀고 `./tide --version`으로 실행을 확인한다.
- NAS 셸에서 `tide serve --data-dir /volume1/docker/tide-data --listen 100.x.y.z:7654 --advertise-addr 100.x.y.z:7654`처럼 실행한다. 예시 IP를 실제 NAS의 tailnet 주소로 바꾼다.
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

## 8. 테스트와 성능 검증

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --workspace --release --locked
python3 scripts/bench_sync.py --files 1000 --edits 5
python3 scripts/check_recovery.py --mib 256
```

실제 TCP·TLS 세션을 쓰는 [동기화 테스트](crates/tide-node/tests/sync_integration.rs)는 동시 수정, 재연결, 초대·승인, 손상 청크, 전송 중단과 재개를 검증한다. [파일 시스템 테스트](crates/tide-node/tests/indexing.rs)는 마운트 복구, 삭제 보류, DB 오류, 복원과 청크 정리를 다룬다. [API 테스트](crates/tide-api/tests/api_smoke.rs)와 [CLI 테스트](crates/tide-cli/tests/cli.rs)는 관리 경로를 검증한다. 큰 폴더와 강제 종료 시험의 준비 사항 및 결과는 [검증 기록](docs/VALIDATION.md)에 있다.

---

### 배포 전 검증

`python3 scripts/soak.py --short --binary target/release/tide`로 로컬 세 기기의 오프라인 수정·재시작·삭제 결과를 확인한다. `--short`를 빼면 기본 24시간 시험이다. 이 시험은 실제 NAS·Windows·Tailscale 경로의 안정성 검증을 대체하지 않는다.

GitHub Actions의 release 워크플로를 수동 실행하면 Linux와 Windows 패키지 및 체크섬만 만든다. 버전 태그 푸시는 공개 배포를 유발할 수 있다.
### 무결성 검사

`tidectl --json folder integrity Docs`에서 `Docs`를 검사할 폴더 이름으로 바꾼다. 현재 파일, 이력, 휴지통에서 참조하는 청크를 검사하며, 로컬 원본에서 검증한 데이터로 누락·손상된 청크를 자동 복구한다. 편집 중인 사용자 파일은 덮어쓰지 않는다. `repaired_chunks`는 복구한 수, `unrecoverable_chunks`는 복구하지 못한 수다.
### 중단된 작업 복구

미완료 복구 기록이 남은 폴더는 등록을 해제할 수 없다. Tide를 다시 시작해 복구한 뒤 해제한다. 이미 반영된 삭제는 되돌리지 않는다. 정리 전에 이전 파일에 추가 저장한 변경이 감지되면 `tide-recovered-<ID>`로 보존한다.

기존 파일 교체나 원격 삭제 도중 프로세스가 종료되면 다음 시작 시 폴더 검색보다 먼저 복구한다. 원래 경로가 비어 있으면 이전 파일을 돌려놓고, 다른 내용이 있으면 현재 파일을 유지하고 이전 내용을 같은 디렉터리의 `tide-recovered-<ID>`에 보관한다. 복구 결과는 `file_recovered` 이벤트에서 확인한다. 복구 파일도 일반 파일처럼 동기화될 수 있다.

청크 저장 중 공간이 부족하거나 쓰기가 실패하면 불완전한 청크를 게시하지 않는다. 저장장치 오류는 단순한 청크 누락과 구분한다. 복구에 필요한 저장소에 접근할 수 없으면 시작을 중단하므로 마운트와 권한을 확인하고 다시 시작한다. 전원 장애나 물리적 매체 손상까지 보장하지는 않는다.
## 9. 알려진 한계

- 충돌 사본과 원격 삭제 시 휴지통에 보관하는 파일은 원본과 독립적으로 저장한다. 사본을 만들 공간이 부족하면 원본을 교체하거나 삭제하지 않는다. 보관 중 원본 변경을 감지하면 작업을 중단한다.

- 구형 피어이거나 수신 확인 기록을 검증할 수 없으면 전체 색인을 다시 보낸다.
- 전송·복원·정리 도중 같은 폴더의 다른 작업이 기다릴 수 있다. 청크 정리는 DB의 매니페스트·이벤트·저널이나 등록 해제한 폴더의 저장 디렉터리를 삭제하지 않는다.
- 대량 삭제 가드는 기본적으로 파일 하나의 삭제를 보류하지 않는다. 정상적으로 전파된 삭제나 충돌에 대비해 별도 백업을 유지한다. 프로세스 강제 종료 시험은 전원 장애나 디스크 손상 시험과 구분한다.
- 폴더 키와 파일 메타데이터는 로컬 DB에 저장된다. 청크 암호화의 중복 노출 특성과 키 관리에 대해서는 §5를 참고한다.
- 심볼릭 링크·특수 파일, 파일별 자리 표시자, 네이티브 모바일 앱은 지원하지 않는다. 대시보드는 폴링 방식이다.
- 실제 DS920+, 모바일 기기, Tailscale 네트워크의 장기 동작과 성능은 아직 검증하지 않았다.
