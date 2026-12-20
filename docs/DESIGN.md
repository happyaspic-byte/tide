# tide 설계 문서

tide 0.1.0 · 2026-12-20 갱신
클린룸 방식으로 설계했다. 다른 동기화 제품의 바이너리·문자열·코드는 참고하지 않았고, 공개된 개념(토렌트식 청크 전송, gitignore 문법, Tailscale 등)만 설계에 사용했다.

---

## 1. 목표와 비목표

### 목표
- 폴더 단위 **양방향 동기화**를 자체 구현으로 돌린다. 단일 버전 폴더 키, 표준 TLS, 단순한 프로토콜.
- 피어 발견·주소·NAT 통과는 **Tailscale**에 맡긴다. 공개 트래커·DHT·릴레이·LAN 브로드캐스트·UPnP를 쓰지 않는다.
- 전송 밑단은 **토렌트 방식(청크 분할·해시 검증·이어받기)** 을 자체 청커로 구현한다.
- 관리 평면(CLI·REST·웹 대시보드)을 1급으로 둔다. 모든 동작이 API로도 가능하다.

### 성공 기준 (1차)
두 기기에서 같은 폴더를 잡고, 한쪽에서 파일을 만들면 다른 쪽에 수 초 안에 도착하며, `tide status`에 피어·진행률·충돌 여부가 보인다. 재시작 후에도 이어진다.

### 비목표 (의도적으로 뺀 것)
- 공개 트래커·DHT·릴레이 서버·모바일 푸시·UPnP 포트 매핑
- 클라우드 스토리지(S3/GCS/Azure) 연동
- 레거시 키 버전(v1~v4 같은 다중 키 체계), 레거시 API 토큰, Resilio Sync 프로토콜·DB 호환
- 라이선스 체계·내장 언어 파일·마케팅/통계/피드백 전송
- 인증서 검증을 끄는 완화 옵션

---

## 2. 아키텍처

```
관리 평면   tide-cli (tide / tidectl) · tide-api (REST, axum) · 정적 웹 대시보드
             ── 폴더·피어·설정·이벤트·진행률·히스토리·휴지통·쓰기 승인

동기화 계층  증분 스캔 · 변경 저널 · 파일 인덱스(SQLite WAL) · 충돌/병합
             · 버전/휴지통 · 선택 동기화
             ── 파일 이력과 휴지통 복원 · 미참조 청크 정리

세션 계층    피어별 증분 색인 전송 · ed25519 기기 신원 · rustls mTLS(자체 서명 ed25519 인증서)
             · Signed Hello/HelloAck · 폴더별 ACL

전송 계층    자체 청커(BLAKE3) · manifest(피스맵) · 해시 검증 · 이어받기
             · ChaCha20-Poly1305 폴더 키 암호화

발견 계층    Tailscale CLI(`status --json`) 피어 목록 (+ 수동 피어 주소)
```

### 크레이트와 의존 방향

```
tide-core ◄── tide-net ◄── tide-node ◄── tide-api ◄── tide-cli
   │            │             │
   │            └ 프로토콜/TLS/발견
   └ DB·청커·암호·신원·초대·제외규칙·설정
```

| 크레이트 | 내용 |
|---|---|
| `tide-core` | `db`(SQLite WAL 스키마·쿼리), `chunker`(manifest), `store`(청크 저장소), `crypto`(폴더 키, 청크 암호화), `identity`(ed25519), `invite`(링크), `ignore`(`.tideignore`·Resilio 채택), `conflict`(충돌 파일명), `paths`(경로 검증), `mask`(비밀 마스킹), `config` |
| `tide-net` | `protocol`(Wire·Hello·EntryWire·프레임), `tls`(자체 서명 ed25519 인증서 검증, rustls 설정), `discovery`(Tailscale 파싱) |
| `tide-node` | `node`로 상태와 API를 관리한다. 연결은 `runtime`·`session`, 파일 전송은 `sync`·`swarm`, 색인은 `scan`·`watcher`, 복원과 정리는 `restore`·`gc`가 맡는다. |
| `tide-api` | axum REST 라우터, 인증 미들웨어, `web/index.html` 내장 |
| `tide-cli` | `tide serve`(노드+API 데몬), REST 클라이언트 명령, 바이너리 `tide`·`tidectl` |

### 기술 선택
- Rust 2021 에디션이며 최소 컴파일러 버전은 1.89다.
- 비동기: tokio. 웹: axum 0.7. CLI: clap 4.
- 저장: SQLite (`rusqlite`, bundled, WAL). 데이터 디렉터리 기본 `~/.tide`.
- 암호: `rustls` 0.23(ring provider) + `ed25519-dalek` 2 + `x509-parser` + `rcgen` 0.13 + `chacha20poly1305` + `blake3`.
- 전송: **자체 청커**. `librqbit` 같은 BitTorrent 크레이트를 밑단으로 쓰지 않았다. 이유: (1) BitTorrent 프로토콜의 트래커·DHT·피스 협상 표면이 필요 없고, (2) 폴더 단위 API·암호화(폴더 키)와 TLS 세션 위 직렬화를 그대로 제어하기 위해서다. 청크 분할·매니페스트(피스맵)·해시 검증·이어받기라는 목표는 동일하게 달성한다.
- 전문 검색·언어 파일·번들 OpenSSL 없음.

---

## 3. 기능 목록

### 구현된 기능

| # | 기능 | 설계 |
|---|---|---|
| F1 | 폴더 동기화 | 폴더 추가/제거, 양방향, 상태는 DB+청크 저장소+manifest에 영속되어 재시작 후 이어짐 |
| F2 | 변경 저널 | 시작할 때 전체를 검사하고, 파일 변경은 `notify` 이벤트를 200ms 동안 모아 경로별로 검사한다. 색인과 `journal`을 함께 갱신한다. |
| F3 | 파일 인덱스 | `files` 테이블: 경로·파일 해시·크기·mtime(ms)·버전·기기 id·삭제 여부·`synced_hash`(마지막 동기화 기준 해시) |
| F4 | 초대 링크 | §5.5. 기본 1회용·24시간, 폐기·발급 이력 |
| F5 | 세션 암호화 | §5.1~5.3. ed25519 기기 신원 + rustls mTLS + 폴더 키 청크 암호화 |
| F6 | Tailscale 발견 | `tailscale status --json`의 `Peer[*].{HostName,TailscaleIPs,Online}` + 수동 피어 + 초대자 주소 |
| F7 | 웹·CLI 관리 | REST 전 기능, 대시보드(폴더/피어/전송/요청/휴지통/이벤트/히스토리), CLI |
| F8 | 충돌 처리 | §5.6. `파일명 (충돌 - 기기명).확장자`, 결정적 승자, 이력·이벤트 |
| F9 | 히스토리 | `versions` 테이블(경로당 기본 10개), `trash` 휴지통(기본 30일)과 복원 |
| F10 | 선택 동기화 | `.tideignore`(gitignore 문법) + 기기별 `excludes` + `selected_subpaths` |
| F11 | 읽기전용 공유 | `read_only` 폴더 + `write_requests` 승인/거부 + ACL 전환 |
| F12 | 초기 합류 보호 | 비어 있지 않은 로컬 폴더로의 합류는 기본 거부(`join_refused`). `preserve_existing` 옵션 시 기존 파일을 `(충돌 - 기기명)` 사본으로 rename 후 합류(`join_preserved_existing`) |
| F13 | 대량 삭제 가드 | 한 스캔의 삭제가 절대 개수(기본 20) 초과 또는 색인 대비 비율(기본 25%, 삭제 2개 이상) 초과면 보류·상태 API(`pending_mass_delete`)·이벤트, 확인 시 전파 |
| F14 | 기본 제외 목록 | NAS 메타데이터·OS/오피스 잔여 파일을 내장 기본 제외, `.tideignore` `!` 규칙으로 해제 |
| F15 | 병렬 청크 수신 | 여러 피어 세션에서 청크를 동시에 당겨오기, 해시 검증·이어받기 유지, 느린/끊긴/손상 피어 제외 후 나머지로 계속 |
| F16 | 증분 인덱스 전송 | `file_state.seq`와 연결별 커서로 전송할 경로를 고른다. §5.4 |
| F17 | 청크 정리 | 보존할 매니페스트를 모두 검증한 뒤 오래된 미참조 청크를 정리한다. §5.11 |

### 이후 과제

- 전송 속도·시간대 설정, 파일 잠금, 모바일 전용 앱, 웹훅, 패키지 배포와 자동 업데이트
- 패스프레이즈 기반 폴더 키, 청크 암호화 형식 변경 검토(§8)
- 파일 단위 자리 표시자와 장치별 영속 전송 커서

---

## 4. 데이터 디렉터리와 SQLite 스키마

```
~/.tide/
  config.json            노드 설정(JSON). api_token 이 있으면 0600 으로 저장
  identity.key           ed25519 시드(hex, 0600). 공개키 hex = device_id
  tide.lock              데이터 디렉터리의 프로세스 간 배타 잠금
  tide.db                SQLite(WAL): 아래 테이블
  folders/<folder_id>/chunks/<ha[:2]>/<hash>   암호화된 청크(내용 주소)
  trash/<random>.blob    원격 삭제로 옮겨진 파일(30일 보관)
```

테이블 요약:

| 테이블 | 용도 |
|---|---|
| `meta` | 폴더별 가져오기 기록, `mass_delete_hold:<id>` 삭제 보류 정보, `pending_join:<id>` 암호화된 초대 대기 정보 |
| `folders` | id, name, path, folder_key(BLOB), read_only, role(owner/member), selected_subpaths, excludes, created_at, chunk_size |
| `files` | PK(folder_id, path): file_hash, size, mtime_ms, version, device_id, deleted, synced_hash |
| `file_state` | seq INTEGER PRIMARY KEY AUTOINCREMENT, folder_id, path, stamp. (folder_id, path)는 유일하며 (folder_id, seq) 순으로 조회한다. |
| `journal` | seq, ts, folder_id, path, op(`local_add`/`local_put`/`local_delete`/`remote_put`/`remote_delete`/`conflict`/`restore`/…), file_hash |
| `versions` | 파일 이전 버전 기록(folder_id, path, file_hash, size, mtime_ms, version, device_id, created_at, reason). reason: `local_change`/`remote_update`/`remote_delete`/`conflict`/`local_delete`/`before_restore` |
| `trash` | folder_id, orig_path, blob_name, size, file_hash, deleted_at, deleted_by |
| `invites` | id, folder_id, token_hash, read_only, expires_at, one_time, used_at, created_at, issued_by, revoked |
| `peers` | device_id, device_name, address, last_seen, added_at |
| `folder_peers` | ACL: PK(folder_id, device_id), device_name, read_only, added_at |
| `events` | id, ts, folder_id, kind, message (이벤트 스트림) |
| `write_requests` | id, folder_id, device_id, device_name, path, state(pending/approved/rejected), created_at, decided_at |
| `manifests` | file_hash → manifest JSON |
| `partials` | 미완료 전송의 folder_id, path, manifest_json, updated_at. 조립 중에는 JSON에 `staging_id`가 포함된다. |

기존 DB를 열면 `files`에만 있던 경로를 `file_state`에 채운다. SQLite 트리거가 새 파일과 내용 해시·삭제 상태·버전·작성 기기가 바뀐 경로에 새 순번을 부여하고, 경로가 사라지면 대응 행을 지운다. `synced_hash` 확인이나 로컬 파일 상태(`stamp`)만 바뀔 때는 순번을 유지한다. 파일이 한 페이지를 보내는 도중 다시 바뀌면 다음 페이지에서 새 순번으로 읽힌다.

시작할 때 `tide.lock`의 OS 잠금을 획득한다. 마지막 작업이 끝날 때까지 잠금을 유지하며 같은 데이터 디렉터리를 쓰는 두 번째 데몬은 시작을 거부한다. 파일 자체가 남아 있어도 OS 잠금은 프로세스가 종료되면 풀린다.

---

## 5. 프로토콜

### 5.1 전송·프레이밍
- TCP 위 **rustls TLS 1.2/1.3**(mTLS). 모든 메시지는 `u32 big-endian 길이 | bincode(Wire)` 프레임(최대 16 MiB).
- 연결 후 양쪽이 `Hello`/`HelloAck`를 교환한다.

### 5.2 TLS 신원
- 각 기기는 ed25519 키 하나(`identity.key`)로 자체 서명 X.509 인증서를 만든다(SPKI·서명 알고리즘 모두 ed25519 OID 1.3.101.112).
- 커스텀 verifier가 상대 인증서를 파싱해 (1) ed25519 SPKI/서명 알고리즘, (2) 자체 서명 검증, (3) 유효기간을 확인한다. 하나라도 실패하면 TLS 단계에서 거부한다. 완화 옵션 없음.
- 세션 계층에서 인증서 공개키 hex = `Hello.device_id` 임을 확인해 TLS 키와 기기 id를 묶는다.

### 5.3 핸드셰이크
```
Hello { version=1, device_id, device_name, nonce[u8;32], listen_addr?, folders[], invite?{invite_id, token}, signature }
  signature = ed25519("tide-v1-hello|" || nonce || "|" || device_id || "|" || device_name)

HelloAck { version, device_id, device_name, nonce, echo_nonce, shared_folders[], signature }
  signature = ed25519("tide-v1-helloack|" || echo_nonce || "|" || device_id || "|" || device_name)

HelloReject { reason }
```
- 수신 측은 Hello 서명·인증서 일치를 확인한 뒤, `invite`가 있으면 초대를 검증(존재·토큰 해시·폐기·만료·1회용 사용 여부)하고 `folder_peers`에 피어를 추가한다. 없으면 기존 ACL(`folder_peers`)로 허용 폴더를 찾는다. 허용 폴더가 없으면 거부.
- `shared_folders` = Hello의 `folders` ∩ 허용 폴더. 양쪽 모두 교집합만 동기화한다.
- 발신 측은 `echo_nonce == 보낸 nonce`, `HelloAck` 서명, 인증서 공개키=ack.device_id, (초대 합류라면) 초대자 id 일치를 확인한다.
- 추가 초대를 수락해 더 많은 폴더를 공유하는 연결을 우선한다. 같은 범위의 중복 연결은 `dialer_id < responder_id` 순서로 정리한다. 세션이 교체되면 이전 연결의 읽기·쓰기와 진행 중인 요청을 취소한다. 피어나 폴더를 제거하면 해당 연결을 닫고 새 연결을 등록할 때 현재 공유 목록을 다시 확인한다.
- 알려진 피어 주소(DB `peers.address`, 수동 피어, Tailscale online 피어, 초대자 주소)로 dial 루프가 주기적으로 연결을 시도한다(연결 중·접속 중·쿨다운 주소는 건너뜀).

### 5.4 동기화 메시지
```
Entries { folder_id, entries: Vec<EntryWire> }     활성 파일과 삭제 기록의 한 페이지
EntryWire { path, file_hash, size, mtime_ms, version, device_id, deleted, synced_hash }
ChangeNotify { folder_id? }                        선택 범위 변경 후 색인 재요청
NeedManifest { req_id, folder_id, file_hash }  →  Manifest { req_id, manifest: Option<Manifest> }
NeedChunk { req_id, folder_id, chunk_hash }    →  Chunk { req_id, data: Option<Vec<u8>> }   (암호문 blob)
WriteRequest { id, folder_id, path, device_id, device_name, ts }   (읽기전용 피어 → 소유자)
WriteDecision { id, folder_id, approved }                           (소유자 → 피어)
Ping / Pong
```
- 세션마다 공유 폴더별 파일 커서와 쓰기 요청 커서를 0으로 시작한다. 전송 가능한 폴더를 순환하며 한 번에 파일 변경 최대 512개와 승인 관련 메시지 최대 64개를 보낸다. 최초 연결과 재연결은 전체를 순서대로 재생한다. 이후에는 현재 커서보다 순번이 큰 행만 읽는다.
- 한 묶음을 보낸 뒤 `Ping`을 보내고 `Pong`까지 다음 묶음을 기다린다. 수신자는 앞선 항목을 처리한 다음 응답한다. 기존 v1의 메시지 형식을 유지한다. 구형 송신자는 주기적으로 전체 색인을 보낼 수 있다.
- 로컬 변경 시 `epoch`가 증가한다. 세션은 이벤트 수신 시와 기본 500ms 간격으로 이를 확인하고 주기적으로 커서를 재확인한다. 변경이 없으면 색인을 전송하지 않는다. 선택 경로나 제외 규칙을 변경하면 `ChangeNotify`로 해당 폴더의 파일 커서를 초기화한다.
- 수신 측은 페이지를 최대 32개 단위로 나눠 적용한다. 각 단위 사이에 폴더 잠금을 반납한다. 재시도 대상은 폴더별로 최대 512개 경로를 기억하고 새 버전이 오면 대체한다. 실패 시 대기 시간을 늘리고 한도를 넘으면 재연결한다.
- `NeedManifest`와 `NeedChunk`는 읽기 작업에서 바로 처리한다. 각 연결의 `SessionIo`가 요청 번호와 응답 채널을 관리하며 병렬 요청도 같은 맵을 쓴다. 일반 요청의 제한 시간은 30초, 병렬 청크 요청은 기본 5초다. 연결이 닫히거나 교체되면 대기 중인 다운로드가 폴더 잠금을 놓고 임시 상태를 정리한다.

### 5.5 초대 링크
```
tide://invite/<base64url_nopad(json)>
json = InvitePayload {
  v:1, folder_id, folder_name, key_b64(폴더 키 32B base64url), read_only,
  address(초대자 host:port), inviter_id(ed25519 공개키 hex), inviter_name,
  invite_id, token(랜덤 24B hex), expires_at?: unix초, one_time: bool, sig
}
서명 대상: "tide-invite-v1|<v>|<folder_id>|<folder_name>|<key_b64>|<read_only>|<address>|<inviter_id>|<inviter_name>|<invite_id>|<token>|<expires_at>|<one_time>"
```
- 발급: `invites` 테이블에 `id, token_hash=blake3(token), read_only, expires_at, one_time, revoked`를 저장. 기본 `one_time=true`, TTL 24시간.
- 합류할 때 서명과 만료를 검사하고 폴더·초대자·암호화된 대기 정보를 같은 트랜잭션에 기록한다. TLS 인증서의 기기 ID와 초대자가 일치하면 초대 정보를 보낸다. 발급자는 일회용 사용 기록과 폴더 공유 권한을 한 번에 확정한다.
- 대기 정보는 기기 키에서 용도를 구분해 파생한 키, 임의 nonce, 폴더 ID를 추가 인증 데이터로 쓰는 XChaCha20-Poly1305로 보관한다. 이 처리는 로컬 재시도 정보에 적용한다. 동기화에 쓰이는 폴더 키 자체는 `folders` 테이블에 있다.
- 오프라인이면 데몬을 다시 시작해도 재시도한다. 같은 주소의 여러 초대는 차례로 처리한다. 수락·거절·만료·등록 해제 시 대기 정보를 지운다. 백그라운드에서 거절되거나 만료되면 `join_failed` 이벤트를 남긴다. 기존 파일은 보존하며 새 초대로 합류하려면 실패한 등록을 먼저 해제한다.
- 기밀 취급: 링크에는 폴더 키가 있으므로 비밀번호급이다. 전체 링크는 생성 응답에서 1회만 반환하고, 로그·이벤트·상태·목록에는 링크·토큰·토큰 해시·폴더 키를 남기지 않거나 마스킹한다(`tide_core::mask`).

### 5.6 청크·매니페스트·충돌 해소
- 청크 크기: 기본 256 KiB 고정(설정 1 KiB~4 MiB). 청크 id = BLAKE3(평문) hex.
- 파일 해시 = `BLAKE3("tide-file-v1" || size_le || chunk_count_le || [len||chunk_hash]*)`. manifest는 `{file_hash, size, chunk_size, chunks[]}`. 구조 검증(`validate_manifest`)으로 크기·개수·해시 일치를 확인한다.
- 청크 저장소: `folders/<fid>/chunks/<ha[:2]>/<hash>`에 `nonce(12) || ciphertext || tag(16)` (ChaCha20-Poly1305, 폴더 키). 원자적 쓰기(임시 파일+rename). 수신 청크는 복호화 후 BLAKE3 검증을 통과해야 저장한다.
- 매니페스트에서 빠진 청크를 요청한다. 캐시의 청크도 복호화·해시 검증에 통과해야 재사용한다. 다른 기기의 청크 크기가 달라도 내용이 그대로인 파일을 재검사할 때는 기존 매니페스트의 경계를 사용한다.
- 기본적으로 최대 4개 피어, 피어당 4개 청크, 전송당 16개 동시 요청을 허용한다. 세 한도 중 하나가 0 또는 1이면 순차 수신한다. 응답이 없거나 손상된 청크를 준 피어는 해당 다운로드에서 제외한다. 청크가 없다고 답하면 그 청크만 다른 피어에 요청한다. 진행 상황은 `transfers[].parallel_peers`와 `swarm_peer_dropped`에 남는다.
- 서로 다른 경로·해시의 256 KiB 이하 파일은 피어당 한도와 전체 요청 한도 중 작은 값 안에서 최대 16개까지 함께 요청한다. 청크가 여러 개인 파일은 묶음의 요청 슬롯을 모두 확보한 후 청크 스케줄러에 맡긴다. 중복 경로와 삭제, 큰 파일은 순서를 유지한다.
- 파일은 청크별로 검증해 임시 경로에 조립한다. `partials`에는 조립 식별자를 함께 적는다. 비정상 종료 뒤 해당 경로와 식별자가 일치하는 임시 파일만 지우고 검증된 청크부터 다시 쓴다. 파일이 도착하기 전에 더 최신 삭제가 전파되면 미완료 기록만 지우고 삭제 버전을 기억한다. 같은 경로의 미색인 파일은 유지한다.
- 내용과 삭제 상태가 같은 항목은 버전·기기를 합치고 `synced_hash`를 갱신한다. 내용이 다르면 `(version, device_id, file_hash)` 사전순 최대를 원래 경로에 적용한다. 동일 버전의 다른 내용이나 서로 갈라진 수정은 충돌 사본을 만든다. 다른 기기와 이미 동기화했다는 사실만으로 새 버전을 되돌리지 않는다.
- 교체 직전에는 실제 디스크의 파일을 다시 확인한다. 감시 이벤트가 처리되기 전의 로컬 수정도 충돌 사본으로 보존한다. 다운로드·복원·삭제 시 기존 파일을 링크 또는 복사로 보관하고, 색인·버전·저널·미완료 상태를 한 트랜잭션에서 변경한다. DB 오류가 발생하면 기존 파일을 복구한다. 이 절차와 전원 손실 시의 원자성은 구분해야 한다.
- 원격 삭제는 기본 30일 동안 휴지통에 둔다. 이력 복원은 매니페스트와 청크를, 휴지통 복원은 크기와 파일 해시를 확인한다. 복원한 파일은 새 로컬 버전으로 전파한다. 원래 경로에 다른 파일이 있으면 휴지통 복원을 중단하고 기존 파일을 먼저 옮기도록 안내한다.
- **초기 합류 보호(A1)**: `join_folder_with_options`는 합류 전에 로컬 폴더를 (기본 제외·기존 `.tideignore` 적용) 순회해 파일이 있으면 기본 거부한다(폴더 행 없음, `join_refused` 이벤트). `preserve_existing=true`이면 각 기존 파일을 `conflict_path_unique`로 `(충돌 - 기기명)` 사본으로 rename한 뒤 합류해 양쪽 파일을 모두 보존한다(`join_preserved_existing` 이벤트). `.tideignore`는 설정 파일로 보고 건드리지 않는다. 초대 거부로 합류가 실패하면 rename을 원래대로 되돌린다(`join_preserve_rolled_back`).

### 5.7 읽기 전용 공유와 쓰기 승인

읽기 전용 폴더의 로컬 스캔과 복원은 변경과 승인 요청을 한 트랜잭션으로 저장한다. 같은 경로에 아직 대기 중인 요청이 있으면 재사용한다. 읽기 전용 기기는 파일 색인 전송을 보류하며, 소유자도 읽기 전용 기기에서 들어오는 파일 변경을 적용하지 않는다.

세션은 공유 폴더별로 대기 요청과 승인·거절 결과를 `write_requests.rowid` 순서로 전송한다. 이전 요청이 늦게 결정돼도 커서가 지나치지 않도록 결정된 행을 마지막 순번으로 옮긴다. 재연결 때 동일 요청이 다시 와도 ID와 상태를 확인해 중복으로 처리하지 않는다. 승인은 **해당 기기와 폴더 전체**에 적용한다. 이때 같은 폴더와 기기의 나머지 대기 요청도 승인 처리하고 보류하던 색인을 보낸다. 거절은 해당 요청에만 적용한다.

### 5.8 선택 동기화와 Resilio 폴더 채택
- 제외 규칙: `.tideignore`(gitignore 문법 — `*`, `**`, `?`, `!`, 끝 `/`), 기기별 `excludes`(설정/API), `selected_subpaths`(하위 경로만). 스캔과 원격 적용 모두에서 제외 경로를 건너뛴다. `.tide`·`.sync`·`.tide.tmp.*`/`.tide-tmp*`/`*.tidepart`는 항상 제외.
- **기본 제외 목록(A3)**: `ignore.rs`의 `DEFAULT_IGNORE_PATTERNS`(`@eaDir`, `\#recycle`, `\#snapshot`, `@SynoResource`, `@tmp`, `.@__thumb`, `.DS_Store`, `Thumbs.db`, `desktop.ini`, `~$*`, `.Spotlight-V100`, `.fseventsd`)을 폴더 matcher에 `.tideignore`보다 먼저 추가한다. gitignore 우선순위(나중 패턴 우선)로 사용자 `.tideignore`의 `!` 규칙(예: `!@eaDir/`)이 기본 목록을 덮어쓴다.
- **Resilio 채택(확정)**: Resilio 폴더를 tide 폴더로 열면 `.sync/` 디렉터리는 기본 제외(색인·전파·수정 없음)하고 폴더 내용을 새로 전체 색인한다. `.sync/IgnoreList`(구 `/.SyncIgnore`)가 있으면 **1회만** `.tideignore`로 변환한다(기존 `.tideignore`는 덮어쓰지 않고 없는 패턴만 병합). 기존 `*.Conflict` 파일과 `.sync/Archive`는 건드리지 않으며 `*.Conflict`는 일반 파일로 동기화된다. Resilio와 tide를 같은 폴더에 동시에 물리지 않는다. `meta`에 `resilio_import_done:<folder>`로 1회를 보장한다.

### 5.9 발견
- `tailscale status --json`을 8초 타임아웃으로 실행해 `Peer` 맵에서 online 피어의 `TailscaleIPs`(IPv4 우선)를 뽑아 `<ip>:<tailscale_port>`(기본 7654)로 후보에 넣는다. `Self`의 tailnet IP는 초대 링크의 기본 advertise 주소로 쓴다. CLI가 없거나 실패하면 미사용으로 표시하고 수동 피어 주소만 쓴다.
- 광고 주소 우선순위: `advertise_addr` 설정 → Tailscale self 주소 → 실제 바인드 주소(미지정 0.0.0.0이면 127.0.0.1).

### 5.10 스캔과 대량 삭제 보류

파일 감시기는 중복 알림을 모아 최대 2,048개의 변경 경로를 기억한다. 일반 파일은 경로별로 검사한다. 디렉터리·삭제·설정 파일 변경, 감시 오류, 경로 한도 초과, 삭제 보류가 있으면 전체 스캔으로 전환한다. 마운트 경로가 사라지거나 감시 등록이 실패하면 최대 60초 간격으로 다시 시도한다.

폴더 잠금 아래에서 디스크와 색인을 대조한다. Unix의 `stamp`에는 장치·inode·크기와 나노초 단위의 mtime·ctime을 반영한다. 해시 계산 중에는 노드 DB의 잠금을 놓는다. 탐색 오류나 검사 중 변경을 감지하면 불완전한 결과로 삭제를 전파하지 않는다. 완료한 스캔은 색인과 이력·저널·보류 정보를 한 번에 기록한다.

같은 스캔에서 빠진 파일은 해시가 같은 새 파일과 일대일로 대응시킨다. 남은 삭제가 20개를 넘거나, 2개 이상이면서 활성 파일의 25%를 넘으면 기본적으로 전파를 보류한다. 경로·버전·해시 전체로 만든 `revision`과 예시 경로를 저장한다. 일부만 돌아온 상태에서는 계속 보류한다. 전부 돌아오면 해제하며 `confirm-deletes`는 다시 검사한 집합이 일치할 때만 전파한다. `rescan --allow-mass-delete`는 이 검사를 명시적으로 건너뛴다.

### 5.11 청크 정리

`gc`는 스캔·복원·다운로드와 같은 폴더 잠금을 사용한다. 현재 활성 파일, 이력, 휴지통, 미완료 전송의 매니페스트를 모두 검증하고 보존할 청크 집합을 만든다. 매니페스트를 찾거나 검증할 수 없으면 삭제 단계로 넘어가지 않는다. 이후 해당 폴더의 청크 저장소에서 정규 이름을 가진 일반 파일 중 어느 곳에서도 참조하지 않고 마지막 수정 후 24시간 이상 지난 것만 센다. 심볼릭 링크와 알 수 없는 파일은 건드리지 않는다.

`POST /api/folders/:id/gc`의 기본 요청 본문은 `{}`다. 미리보기는 `eligible_chunks`와 `eligible_bytes`를 돌려준다. `{"apply":true}`를 보내면 참조를 다시 확인하고 실제 제거량을 `removed_chunks`와 `removed_bytes`로 돌려준다. 자동 실행은 기본적으로 꺼져 있다.

---

## 6. 경계와 보안 기본값

- 기본 바인드는 `127.0.0.1`(피어 7654, API 8787). 운영에서는 tailnet IP를 명시한다. 공인 포트를 여는 기능은 없다.
- 루프백이 아닌 API 주소에 `api_token`이 없으면 설정 검증(`NodeConfig::validate`)에서 거부한다. API 인증은 `Authorization: Bearer <token>`(또는 `?token=`).
- 인증서 검증 실패 = 연결 거부. 완화 옵션을 만들지 않는다.
- 삭제는 기본이 휴지통 경유(30일). 원격 경로는 상대 경로만 허용(경로 탈출·예약 이름 거부), 심볼릭 링크 통과·덮어쓰기 거부.
- 링크에는 만료와 1회용이 기본값이며 발급 이력·폐기가 있다. 링크·토큰·폴더 키는 로그/이벤트/목록에서 마스킹·제외한다.
- 비밀키(`identity.key`)는 0600, 저장소에 커밋하지 않는다. 테스트는 임시 디렉터리·랜덤 키만 사용.
- 이벤트/로그에 키를 찍지 않는지 단위·통합 테스트로 확인한다(`mask` 테스트, 통합 테스트의 마스킹 검증).

---

## 7. 단계 기록 (M0~M5)

| 단계 | 내용 | 상태 |
|---|---|---|
| M0 | 저장소·워크스페이스·CI 세팅 | 완료(CI: fmt/clippy/test) |
| M1 | 인덱스+저널+청크 전송(2노드) | 완료(통합 테스트) |
| M2 | 피어 세션·mTLS·초대 링크 | 완료 |
| M3 | Tailscale 발견·CLI·웹 API | 완료(Tailscale 파싱은 단위 테스트, 실제 tailnet 실행은 미검증) |
| M4 | 충돌·히스토리·선택 동기화·읽기전용 승인·Resilio 채택 | 완료 |
| M5 | 실기기(시놀로지 DS920+·데스크톱) 2대 검증 | **미완** — 절차만 README §7에 문서화, 실제 실행·측정은 하지 않음 |

---

## 8. 알려진 한계와 TODO

1. **결정적 청크 nonce(기록만, 지금 고치지 않음)**: nonce를 평문 청크 해시에서 파생(`blake3("tide-chunk-nonce-v1:" + chunk_hash)` 12B)하므로 같은 폴더 키 아래에서는 같은 평문 청크가 항상 같은 암호문이 된다 → 청크 저장소를 읽을 수 있는 사람에게 동일 블록 중복 여부가 드러나고, 평문 후보를 아는 공격자는 존재 여부를 시험할 수 있다. 폴더 키가 다르면 비교 불가. TODO(2차): 청크별 랜덤 nonce(암호문과 함께 저장) 또는 keyed PRF 기반 dedup으로 전환.
2. 패스프레이즈 파생 키(기밀 폴더) 미구현 — 2차.
3. 메타데이터(파일명·경로·크기)는 로컬 DB에 평문, 전송 구간만 TLS.
4. 재연결 시 색인 전체를 재생한다. 전체 스캔과 청크 정리의 메모리 사용량은 각각 경로 수와 고유 청크 수에 따라 증가한다.
5. 큰 파일 하나를 다운로드하는 동안 같은 폴더의 스캔과 복원이 기다릴 수 있다. v1은 매니페스트 한 개가 16 MiB 프레임에 들어가야 한다.
6. 청크 정리는 매니페스트 테이블·이벤트·저널의 오래된 행을 삭제하지 않는다.
7. 프로세스 강제 종료 후 이어받기와 DB 쓰기 실패 시 롤백을 시험했다. 저장 장치 고장과 전원 차단 시의 동작은 별도 검증이 필요하다.
8. 심볼릭 링크와 특수 파일, 파일별 자리 표시자는 지원하지 않는다. 대시보드는 2초 간격으로 상태를 조회한다.
9. [Linux 검증 결과](VALIDATION.md)는 로컬 네트워크 기준이다. 실제 NAS·모바일과 Tailscale 경로는 아직 검증하지 않았다.

---

## 9. 주요 설정 (`NodeConfig`, `config.json`)

| 키 | 기본값 | 설명 |
|---|---|---|
| `data_dir` | `~/.tide` | identity·DB·청크·휴지통 위치 (`TIDE_DATA_DIR`) |
| `listen` | `127.0.0.1:7654` | 피어 리스너 |
| `api_listen` | `127.0.0.1:8787` | REST+웹 대시보드. `none`으로 비활성. 비루프백이면 `api_token` 필수 |
| `advertise_addr` | 없음 | 초대 링크·피어에게 알릴 주소(예: tailnet IP:7654) |
| `device_name` | 호스트명/`tide-<shortid>` | 충돌 파일명에 쓰임 |
| `manual_peers` | 없음 | 수동 피어 주소 목록 |
| `chunk_size` | 262144 | 청크 크기(1 KiB~4 MiB) |
| `history_limit` | 10 | 경로당 보관 버전 수 |
| `trash_retention_days` | 30 | 휴지통 보관 일수 |
| `gc_interval_hours` | 0 | 0이면 수동 정리만 가능하다. 양수이면 시작 직후와 이후 지정한 시간 간격으로 정리한다. |
| `sync_tick_ms` | 500 | 세션에서 변경 여부를 확인하는 주기(ms) |
| `dial_interval_ms` | 1000 | 피어 dial 주기 |
| `tailscale_discovery` / `tailscale_port` | true / 7654 | Tailscale 발견 사용 여부·포트 |
| `api_token` | 없음 | API 베어러 토큰 |
| `watch` | true | 파일시스템 감시 사용 |
| `connect_timeout_ms` | 3000 | 연결 타임아웃 |
| `mass_delete_max_files` | 20 | 대량 삭제 가드: 이 개수를 초과하면 삭제 전파 보류(0=규칙 비활성) |
| `mass_delete_max_ratio_percent` | 25 | 대량 삭제 가드: 활성 색인 대비 이 비율(%)을 초과하면 보류(0=규칙 비활성) |
| `mass_delete_ratio_min_files` | 2 | 비율 규칙을 적용할 최소 삭제 개수(단일 삭제는 보류하지 않음) |
| `swarm_max_peers` | 4 | 병렬 수신: 동시에 쓰는 피어 세션 수(0/1=순차 경로) |
| `swarm_chunks_per_peer` | 4 | 병렬 수신: 피어당 동시 청크 요청 수(0/1=순차 경로) |
| `swarm_max_inflight` | 16 | 병렬 수신: 전체 동시 청크 요청 상한(0/1=순차 경로) |
| `swarm_chunk_timeout_ms` | 5000 | 병렬 수신: 청크 요청 타임아웃 — 초과 시 느린 피어로 보고 제외 |

---

## 10. 검증 순서 (확정)

1. **시놀로지 DS920+** (Docker 또는 정적 바이너리) — 1순위. 절차·전제는 README §7.1. 이 저장소 작업에서는 실제 NAS 접속·설치를 하지 않았다.
2. **모바일은 임시로 tailnet 안에서** 웹 대시보드/CLI 사용 — native Android/iOS 클라이언트는 2차(README §7.2).
3. 실제 장치에서 [재현 절차](VALIDATION.md)를 반복하고, 처리 시간과 CPU·메모리·디스크 및 Tailscale 직접 연결 여부를 함께 기록한다.
