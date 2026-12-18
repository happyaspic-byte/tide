# tide 설계 문서

작성: 2026-12-19 · 대상: tide 0.1.0 (MVP)
성격: 클린룸 설계. 다른 동기화 제품의 바이너리·문자열·코드는 참고하지 않았고, 공개된 개념(토렌트식 청크 전송, gitignore 문법, Tailscale 등)만 설계에 사용했다.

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

동기화 계층  폴더 상태기계 · 변경 저널 · 파일 인덱스(SQLite WAL) · 충돌/병합
             · 버전/휴지통 · 선택 동기화
             ── "무엇을 어떤 순서로 보낼가"만 결정

세션 계층    피어 세션 · ed25519 기기 신원 · rustls mTLS(자체 서명 ed25519 인증서)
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
| `tide-node` | `node`(Node 상태·공개 API), `runtime`(accept/dial/discovery 루프, 핸드셰이크), `session`(세션 루프·요청/응답), `sync`(원격 엔트리 적용·충돌·다운로드·삭제), `scan`(폴더 스캔), `watcher`(notify) |
| `tide-api` | axum REST 라우터, 인증 미들웨어, `web/index.html` 내장 |
| `tide-cli` | `tide serve`(노드+API 데몬), REST 클라이언트 명령, 바이너리 `tide`·`tidectl` |

### 기술 선택
- 언어: Rust 2021.
- 비동기: tokio. 웹: axum 0.7. CLI: clap 4.
- 저장: SQLite (`rusqlite`, bundled, WAL). 데이터 디렉터리 기본 `~/.tide`.
- 암호: `rustls` 0.23(ring provider) + `ed25519-dalek` 2 + `x509-parser` + `rcgen` 0.13 + `chacha20poly1305` + `blake3`.
- 전송: **자체 청커**. `librqbit` 같은 BitTorrent 크레이트를 밑단으로 쓰지 않았다. 이유: (1) BitTorrent 프로토콜의 트래커·DHT·피스 협상 표면이 필요 없고, (2) 폴더 단위 API·암호화(폴더 키)와 TLS 세션 위 직렬화를 그대로 제어하기 위해서다. 청크 분할·매니페스트(피스맵)·해시 검증·이어받기라는 목표는 동일하게 달성한다.
- 전문 검색·언어 파일·번들 OpenSSL 없음.

---

## 3. 기능 목록

### 1차 (MVP) — 이번 구현

| # | 기능 | 설계 |
|---|---|---|
| F1 | 폴더 동기화 | 폴더 추가/제거, 양방향, 상태는 DB+청크 저장소+manifest에 영속되어 재시작 후 이어짐 |
| F2 | 변경 저널 | `notify` 재귀 감시(200ms 디바운스) → `rescan_folder`, 시작 시 전체 재스캔, `journal` 테이블에 op 기록 |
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

### 2차 (로드맵 — 구현하지 않음)
- 속도 제한·시간대 스케줄 · 웹훅/알림 · 파일 잠금 · 모바일 사진 백업(native 클라이언트) · 다중 피어 대역폭 분산 · 휴지통 보관 기간 설정 · 감시 폴더 통계 · CLI 패키지 배포·자동 업데이트
- **패스프레이즈 파생 키(기밀 폴더)**: 링크에 키를 싣지 않고 argon2 등으로 폴더 키를 파생하는 옵션. 이번 범위에서 만들지 않는다.
- **청크 nonce 재설계**: 아래 §8 알려진 한계.
- 파일 단위 placeholder 선택 동기화, 델타 인덱스 교환, 청크 GC, 초대 미수락 상태 영속화, 심볼릭 링크 정책.

---

## 4. 데이터 디렉터리와 SQLite 스키마

```
~/.tide/
  config.json            노드 설정(JSON). api_token 이 있으면 0600 으로 저장
  identity.key           ed25519 시드(hex, 0600). 공개키 hex = device_id
  tide.db                SQLite(WAL): 아래 테이블
  folders/<folder_id>/chunks/<ha[:2]>/<hash>   암호화된 청크(내용 주소)
  trash/<random>.blob    원격 삭제로 옮겨진 파일(30일 보관)
```

테이블 요약:

| 테이블 | 용도 |
|---|---|
| `meta` | 키-값(예: `resilio_import_done:<folder>`) |
| `folders` | id, name, path, folder_key(BLOB), read_only, role(owner/member), selected_subpaths, excludes, created_at, chunk_size |
| `files` | PK(folder_id, path): file_hash, size, mtime_ms, version, device_id, deleted, synced_hash |
| `journal` | seq, ts, folder_id, path, op(`local_add`/`local_put`/`local_delete`/`remote_put`/`remote_delete`/`conflict`/`restore`/…), file_hash |
| `versions` | 파일 이전 버전 기록(folder_id, path, file_hash, size, mtime_ms, version, device_id, created_at, reason). reason: `local_change`/`remote_update`/`remote_delete`/`conflict`/`local_delete`/`before_restore` |
| `trash` | folder_id, orig_path, blob_name, size, file_hash, deleted_at, deleted_by |
| `invites` | id, folder_id, token_hash, read_only, expires_at, one_time, used_at, created_at, issued_by, revoked |
| `peers` | device_id, device_name, address, last_seen, added_at |
| `folder_peers` | ACL: PK(folder_id, device_id), device_name, read_only, added_at |
| `events` | id, ts, folder_id, kind, message (이벤트 스트림) |
| `write_requests` | id, folder_id, device_id, device_name, path, state(pending/approved/rejected), created_at, decided_at |
| `manifests` | file_hash → manifest JSON |
| `partials` | 진행 중 다운로드의 manifest(folder_id, path, manifest_json, updated_at) |
| `journal`·`events` 외에 청크 저장소가 실내용을 보관 |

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
- 중복 연결: 같은 피어에 연결이 겹치면 `dialer_id < responder_id` 인 연결을 정본(canonical)으로 남기고 다른 쪽에 `Shutdown`을 보낸다. 양쪽이 같은 기준을 쓰므로 수렴한다.
- 알려진 피어 주소(DB `peers.address`, 수동 피어, Tailscale online 피어, 초대자 주소)로 dial 루프가 주기적으로 연결을 시도한다(연결 중·접속 중·쿨다운 주소는 건너뜀).

### 5.4 동기화 메시지
```
Entries { folder_id, entries: Vec<EntryWire> }     폴더의 전체 인덱스(활성+삭제 기록)
EntryWire { path, file_hash, size, mtime_ms, version, device_id, deleted, synced_hash }
ChangeNotify { folder_id? }                        (예약: 즉시 재전송 트리거)
NeedManifest { req_id, folder_id, file_hash }  →  Manifest { req_id, manifest: Option<Manifest> }
NeedChunk { req_id, folder_id, chunk_hash }    →  Chunk { req_id, data: Option<Vec<u8>> }   (암호문 blob)
WriteRequest { id, folder_id, path, device_id, device_name, ts }   (읽기전용 피어 → 소유자)
WriteDecision { id, folder_id, approved }                           (소유자 → 피어)
Ping / Pong
```
- 동기화 루프: 세션마다 tick(기본 500ms) 또는 로컬 epoch 변경 시 `shared_folders`의 `Entries`를 보낸다. `Entries`를 받으면 즉시 로컬 인덱스와 대조해 필요한 다운로드/삭제/병합을 수행한다(당겨오기 방식 — 받는 쪽이 manifest·청크를 요청).
- `NeedManifest`/`NeedChunk`는 세션의 reader 태스크가 즉시 처리한다(동시 요청/응답 교착 방지). `folder_id`가 `shared_folders`에 없거나 해시 형식이 아니면 `None`으로 응답한다.
- 요청/응답은 `req_id`와 oneshot 채널로 짝지으며 30초 타임아웃이 있다.
- 병렬 청크 수신: 한 세션의 요청은 그 세션의 pending 맵(작은 req_id)을 쓰고, 다른 피어 세션에 보내는 swarm 청크 요청은 노드 전역 pending 맵(`pending_requests`, req_id ≥ 2^32)을 쓴다. 요청은 대상 세션의 writer 채널로 직접 보내고 응답은 그 세션의 reader가 전역 맵으로 돌려줘, 세션 메인 루프가 바쁘더라도(예: 상대편 Entries 적용 중) 교착 없이 응답한다. 요청 타임아웃(`swarm_chunk_timeout_ms`, 기본 5초)이나 세션 종료(대기 중 요청을 즉시 실패시킴)로 느린/끊긴 피어를 감지한다.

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
- 합류: 수신자는 링크의 서명·만료를 확인하고 로컬 폴더를 만든 뒤(폴더 키는 링크에서) 즉시 연결해 Hello의 `invite`로 claim을 보낸다. 초대자는 claim을 검증하고 1회용이면 `used_at`을 기록한 뒤 ACL(`folder_peers.read_only`)을 추가한다. 거부(사용됨/만료/폐기/토큰 불일치)는 `HelloReject`로 돌아와 합류가 실패한다. 초대자가 오프라인이면 폴더를 유지하고 dial 루프가 claim으로 재시도한다(대기 claim은 메모리에만 있음 — 한계).
- 기밀 취급: 링크에는 폴더 키가 있으므로 비밀번호급이다. 전체 링크는 생성 응답에서 1회만 반환하고, 로그·이벤트·상태·목록에는 링크·토큰·토큰 해시·폴더 키를 남기지 않거나 마스킹한다(`tide_core::mask`).

### 5.6 청크·매니페스트·충돌 해소
- 청크 크기: 기본 256 KiB 고정(설정 1 KiB~4 MiB). 청크 id = BLAKE3(평문) hex.
- 파일 해시 = `BLAKE3("tide-file-v1" || size_le || chunk_count_le || [len||chunk_hash]*)`. manifest는 `{file_hash, size, chunk_size, chunks[]}`. 구조 검증(`validate_manifest`)으로 크기·개수·해시 일치를 확인한다.
- 청크 저장소: `folders/<fid>/chunks/<ha[:2]>/<hash>`에 `nonce(12) || ciphertext || tag(16)` (ChaCha20-Poly1305, 폴더 키). 원자적 쓰기(임시 파일+rename). 수신 청크는 복호화 후 BLAKE3 검증을 통과해야 저장한다.
- 다운로드: manifest 요청 → 청크별로 저장소에 없으면 `NeedChunk` → 임시 파일 `.tide.tmp.<rand>`에 순서대로 조립(청크마다 해시 검증) → mtime 설정 → rename. 청크 저장소가 영속이므로 중단 후 다시 받을 때 이미 있는 청크는 건너뛴다(청크 단위 이어받기). 진행률은 `transfers`로 노출하고 manifest를 `partials`에 남긴다.
- **병렬 청크 수신(P1)**: `swarm_max_peers`(기본 4)·`swarm_chunks_per_peer`(기본 4)·`swarm_max_inflight`(기본 16)이 모두 2 이상이면, 폴더를 공유하는 연결된 피어 세션들(initiator 포함, 최대 `max_peers`)을 골라 빠진 고유 청크를 메타데이터의 라운드로빈(최소 in-flight 피어 선택)으로 배분한다. 각 응답 blob은 `put_encrypted_verified`(복호화+BLAKE3)를 통과해야 저장한다. 실패·타임아웃·연결 끊김·검증 실패한 피어는 이 다운로드에서 제외하고 할당했던 청크를 재대기열에 넣으며, 청크를 갖지 않다고 답(`data: None`)한 피어는 그 청크에 대해서만 제외한다. 남은 피어가 없을 때만 오류로 끝난다(다음 tick/Entries에 재시도). 셋 중 하나라도 0/1이면 기존 순차 루프를 그대로 쓴다. 진행 중 피어 수는 `transfers[].parallel_peers`, 제외는 이벤트 `swarm_peer_dropped`로 노출한다. 성능·대역폭·CPU는 미측정이다.
- **엔트리 비교 규칙**(로컬 L, 원격 R, 같은 경로):
  - 내용·삭제 상태가 같으면 → 버전/기기 메타를 합치고 `synced_hash`를 맞춘다(converge).
  - 로컬이 마지막 동기화 이후 변하지 않음(`L.synced_hash == L.file_hash`) → 원격을 적용(다운로드 또는 삭제).
  - 원격이 변하지 않음(`R.synced_hash == R.file_hash`) → 로컬 유지(상대가 당겨감).
  - 둘 다 변했고 내용이 다름 → **충돌**. 승자 = `(version, device_id)` 사전순 최대(결정적). 승자 내용이 원본 경로에 오고, 패배 쪽 기기가 자기 로컬 파일을 `파일명 (충돌 - 기기명).확장자`로 rename해 새 엔트리로 올린다(승자 기기도 그 사본을 받음). 양쪽 `versions`에 `reason=conflict` 기록, 이벤트 `conflict`.
- 삭제: 원격 삭제를 적용할 때 로컬 파일은 `trash`로 이동(30일 보관). 경로가 제외 규칙으로 빠지면 삭제를 전파하지 않고 로컬 인덱스 행만 지운다(선택 동기화).
- **대량 삭제 가드(A2)**: `scan.rs`에서 한 스캔의 삭제 후보를 (a) 같은 스캔에서 새 경로로 추가된 파일과 해시가 같은 것(이동·이름변경)과 (b) 진짜 삭제로 나눈다. (a)는 정상적으로 톰스톤을 만들고, (b)의 개수가 `mass_delete_max_files`(기본 20) 초과 또는 삭제 2개 이상이면서 활성 색인 대비 `mass_delete_max_ratio_percent`(기본 25%) 초과면 톰스톤을 만들지 않고 보류한다. 보류 정보는 `meta` 키 `mass_delete_hold:<folder_id>`에 `PendingMassDelete` JSON으로 저장되어 상태 API의 `folders[].pending_mass_delete`로 보이고, 이벤트 `mass_delete_held`를 남긴다. `allow_mass_delete`(CLI/API 확인)로 다시 스캔하면 톰스톤이 만들어지고 `mass_delete_confirmed` 이벤트와 함께 보류가 지워진다. 파일이 돌아오거나 후보가 임계치 이하가 되면 `mass_delete_cleared`. 삭제 후보 0개인 스캔이 반복되어도 이벤트가 중복되지 않는다(같은 후보 집합이면 이벤트 생략).
- **초기 합류 보호(A1)**: `join_folder_with_options`는 합류 전에 로컬 폴더를 (기본 제외·기존 `.tideignore` 적용) 순회해 파일이 있으면 기본 거부한다(폴더 행 없음, `join_refused` 이벤트). `preserve_existing=true`이면 각 기존 파일을 `conflict_path_unique`로 `(충돌 - 기기명)` 사본으로 rename한 뒤 합류해 양쪽 파일을 모두 보존한다(`join_preserved_existing` 이벤트). `.tideignore`는 설정 파일로 보고 건드리지 않는다. 초대 거부로 합류가 실패하면 rename을 원래대로 되돌린다(`join_preserve_rolled_back`).

### 5.7 읽기전용 공유와 쓰기 승인
- `folder_peers.read_only=true`인 피어가 보낸 `Entries`는 소유자가 통째로 무시한다(읽기전용 피어는 쓰기를 밀어 넣을 수 없다). 읽기(manifest·청크)는 허용한다.
- 읽기전용 폴더에서 로컬 변경이 감지되면 피어는 `write_requests`(pending)를 만들고 연결된 세션으로 `WriteRequest`를 보낸다. 소유자는 pending 요청을 기록해 API/CLI/대시보드에 노출한다.
- 소유자가 승인하면 `folder_peers.read_only=false`로 바꾸고 `WriteDecision{approved:true}`를 보낸다(재연결 시 승인 결정을 다시 보내줌). 피어는 폴더의 `read_only`를 끄고 다음 tick부터 변경이 전파된다. 거부하면 상태만 기록한다.

### 5.8 선택 동기화와 Resilio 폴더 채택
- 제외 규칙: `.tideignore`(gitignore 문법 — `*`, `**`, `?`, `!`, 끝 `/`), 기기별 `excludes`(설정/API), `selected_subpaths`(하위 경로만). 스캔과 원격 적용 모두에서 제외 경로를 건너뛴다. `.tide`·`.sync`·`.tide.tmp.*`/`.tide-tmp*`/`*.tidepart`는 항상 제외.
- **기본 제외 목록(A3)**: `ignore.rs`의 `DEFAULT_IGNORE_PATTERNS`(`@eaDir`, `\#recycle`, `\#snapshot`, `@SynoResource`, `@tmp`, `.@__thumb`, `.DS_Store`, `Thumbs.db`, `desktop.ini`, `~$*`, `.Spotlight-V100`, `.fseventsd`)을 폴더 matcher에 `.tideignore`보다 먼저 추가한다. gitignore 우선순위(나중 패턴 우선)로 사용자 `.tideignore`의 `!` 규칙(예: `!@eaDir/`)이 기본 목록을 덮어쓴다.
- **Resilio 채택(확정)**: Resilio 폴더를 tide 폴더로 열면 `.sync/` 디렉터리는 기본 제외(색인·전파·수정 없음)하고 폴더 내용을 새로 전체 색인한다. `.sync/IgnoreList`(구 `/.SyncIgnore`)가 있으면 **1회만** `.tideignore`로 변환한다(기존 `.tideignore`는 덮어쓰지 않고 없는 패턴만 병합). 기존 `*.Conflict` 파일과 `.sync/Archive`는 건드리지 않으며 `*.Conflict`는 일반 파일로 동기화된다. Resilio와 tide를 같은 폴더에 동시에 물리지 않는다. `meta`에 `resilio_import_done:<folder>`로 1회를 보장한다.

### 5.9 발견
- `tailscale status --json`을 5초 타임아웃으로 실행해 `Peer` 맵에서 online 피어의 `TailscaleIPs`(IPv4 우선)를 뽑아 `<ip>:<tailscale_port>`(기본 7654)로 후보에 넣는다. `Self`의 tailnet IP는 초대 링크의 기본 advertise 주소로 쓴다. CLI가 없거나 실패하면 미사용으로 표시하고 수동 피어 주소만 쓴다.
- 광고 주소 우선순위: `advertise_addr` 설정 → Tailscale self 주소 → 실제 바인드 주소(미지정 0.0.0.0이면 127.0.0.1).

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
4. 인덱스 교환은 tick마다 폴더 전체 `Entries`(델타 아님). 큰 폴더 최적화 필요.
5. 청크 수신은 여러 피어에서 병렬로 받는다(§5.6). 다운로드 동안 폴더 스캔 잠금을 계속 잡는 구조는 그대로이며, 대역폭·CPU·속도 수치는 측정하지 않았다.
6. 청크 GC 없음(오래된 버전·휴지통 정리 후 고아 청크 잔존).
7. 초대 미수락 상태에서 초대자가 오프라인이면 대기 claim이 메모리에만 있어 프로세스 재시작 시 다시 `join`해야 할 수 있다.
8. 심볼릭 링크·특수 파일 미동기화. placeholder 선택 동기화 없음. 웹 대시보드는 2초 폴링.
9. 실제 NAS·모바일 동작, 속도·대역폭·CPU/메모리 부하는 측정·검증되지 않았다(측정하지 않았음을 문서에 명시).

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
| `sync_tick_ms` | 500 | 세션 동기화 tick |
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
3. 속도·부하 측정은 요청이 있을 때만 한다.
