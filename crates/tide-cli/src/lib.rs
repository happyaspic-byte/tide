//! tide CLI (`tide` / `tidectl`).
//!
//! `tide serve` runs the daemon (peer listener + REST API + web dashboard).
//! Every other command is a thin client of the REST API.

mod http;

use std::path::PathBuf;

use anyhow::{anyhow, bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use serde_json::{json, Value};
use tide_core::config::{default_data_dir, NodeConfig};

#[derive(Parser, Debug)]
#[command(
    name = "tide",
    version,
    about = "tide — Tailscale 기반 파일 동기화 (Resilio Sync 대체, 클린룸 MVP)"
)]
struct Cli {
    /// REST API 주소
    #[arg(
        long,
        global = true,
        default_value = "http://127.0.0.1:8787",
        env = "TIDE_API"
    )]
    api: String,
    /// REST API 토큰 (api_token 설정 시)
    #[arg(long, global = true, env = "TIDE_API_TOKEN")]
    api_token: Option<String>,
    /// 결과를 JSON 원문으로 출력
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// 데몬 실행 (피어 리스너 + REST API + 웹 대시보드)
    Serve(Box<ServeArgs>),
    /// 전체 상태 (기기·폴더·피어·전송·발견)
    Status,
    /// 기기 신원
    Identity,
    /// 폴더 관리
    Folder {
        #[command(subcommand)]
        cmd: FolderCmd,
    },
    /// 초대 링크 발급 (기본: 1회용·24시간 만료)
    Invite {
        /// 폴더 id(앞부분 가능) 또는 이름
        folder: String,
        /// 읽기전용 키로 공유 (쓰기는 승인제)
        #[arg(long)]
        read_only: bool,
        /// 만료 시간(초). 기본 86400
        #[arg(long)]
        expires: Option<i64>,
        /// 여러 번 사용 가능 (기본은 1회용)
        #[arg(long)]
        multi_use: bool,
    },
    /// 초대 링크로 폴더 합류
    Join {
        link: String,
        path: String,
        #[arg(long)]
        name: Option<String>,
        /// 로컬 폴더에 기존 파일이 있어도 합류 (기존 파일은 충돌 사본으로 보존)
        #[arg(long)]
        preserve_existing: bool,
    },
    /// 피어 관리
    Peer {
        #[command(subcommand)]
        cmd: PeerCmd,
    },
    /// 최근 이벤트
    Events {
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        since: i64,
    },
    /// 파일 버전 히스토리
    History { folder: String, path: String },
    /// 히스토리 버전으로 복원
    Restore {
        folder: String,
        path: String,
        version_id: i64,
    },
    /// 휴지통 (삭제 파일 30일 보관)
    Trash {
        #[command(subcommand)]
        cmd: TrashCmd,
    },
    /// 읽기전용 공유의 쓰기 승인 요청
    Requests {
        #[command(subcommand)]
        cmd: RequestsCmd,
    },
    /// Tailscale 발견 상태
    Discovery,
}

#[derive(Args, Debug)]
struct ServeArgs {
    /// config.json 경로 (기본: <data_dir>/config.json)
    #[arg(long)]
    config: Option<PathBuf>,
    /// 데이터 디렉터리 (기본: ~/.tide)
    #[arg(long, env = "TIDE_DATA_DIR")]
    data_dir: Option<PathBuf>,
    /// 피어 리스너 주소 (운영 예: 100.x.y.z:7654)
    #[arg(long)]
    listen: Option<String>,
    /// REST API 주소. "none"이면 API 비활성
    #[arg(long)]
    api_listen: Option<String>,
    /// 초대 링크에 넣을 공개 주소 (예: 100.x.y.z:7654)
    #[arg(long)]
    advertise_addr: Option<String>,
    /// 충돌 파일에 표시할 기기 이름
    #[arg(long)]
    device_name: Option<String>,
    /// 수동 피어 주소 (여러 번 지정 가능)
    #[arg(long = "manual-peer")]
    manual_peers: Vec<String>,
    /// REST API 베어러 토큰 (루프백이 아닌 주소로 열 때 필수)
    #[arg(long, env = "TIDE_API_TOKEN")]
    api_token: Option<String>,
    /// 파일시스템 감시 비활성 (재스캔은 수동/API로)
    #[arg(long)]
    no_watch: bool,
    /// Tailscale 피어 발견 비활성
    #[arg(long)]
    no_tailscale: bool,
    /// 동기화 tick (ms)
    #[arg(long)]
    sync_tick_ms: Option<u64>,
    /// 청크 크기 (bytes)
    #[arg(long)]
    chunk_size: Option<usize>,
    /// 노드 전체 업로드 한도 (bytes/s, 0 = 무제한)
    #[arg(long)]
    upload_limit_bps: Option<u64>,
    /// 노드 전체 다운로드 한도 (bytes/s, 0 = 무제한)
    #[arg(long)]
    download_limit_bps: Option<u64>,
    /// 매일 UTC 시간대별 한도 교체 (여러 번 지정 가능, 예: 22:00-06:00=100000:200000)
    #[arg(long, value_name = "HH:MM-HH:MM=UP:DOWN")]
    bandwidth_schedule: Vec<tide_core::config::BandwidthWindow>,
    /// 저장된 시간대별 한도 삭제
    #[arg(long, conflicts_with = "bandwidth_schedule")]
    clear_bandwidth_schedule: bool,
}

impl ServeArgs {
    fn apply_limits(&self, cfg: &mut NodeConfig) {
        if let Some(rate) = self.upload_limit_bps {
            cfg.upload_limit_bps = rate;
        }
        if let Some(rate) = self.download_limit_bps {
            cfg.download_limit_bps = rate;
        }
        if self.clear_bandwidth_schedule || !self.bandwidth_schedule.is_empty() {
            cfg.bandwidth_schedule.clone_from(&self.bandwidth_schedule);
        }
    }
}

#[derive(Subcommand, Debug)]
enum FolderCmd {
    /// 폴더 목록
    List,
    /// 로컬 폴더 추가
    Add {
        path: String,
        #[arg(long)]
        name: Option<String>,
    },
    /// 폴더 제거 (로컬 파일은 유지)
    Rm { id: String },
    /// 미참조 청크 정리 예상량 조회 (기본은 미리보기)
    Gc {
        id: String,
        /// 24시간 이상 지난 미참조 청크를 실제 삭제
        #[arg(long)]
        apply: bool,
    },
    /// 전체 무결성 검사 및 검증된 원본으로 청크 자동 복구 (로컬 파일은 유지)
    Integrity { id: String },
    /// 다시 스캔
    Rescan {
        id: String,
        /// 현재 스캔에서 발견한 모든 삭제를 미리보기 없이 전파
        #[arg(long)]
        allow_mass_delete: bool,
    },
    /// 보류 중인 대량 삭제를 다시 검사한 뒤 전파
    ConfirmDeletes {
        id: String,
        /// status에 표시된 삭제 목록의 revision과 일치할 때만 승인
        #[arg(long)]
        revision: Option<String>,
    },
    /// 색인된 파일 목록
    Files {
        id: String,
        #[arg(long)]
        tombstones: bool,
        /// 한 번에 조회할 개수 (1~1000)
        #[arg(long)]
        limit: Option<usize>,
        /// 이전 페이지의 마지막 경로부터 이어서 조회
        #[arg(long, requires = "limit")]
        after: Option<String>,
    },
    /// 이 기기 제외 패턴 설정 (쉼표로 구분, 없으면 제거)
    Exclude { id: String, patterns: String },
    /// 하위 경로 선택 동기화 (쉼표로 구분, 없으면 전체)
    Subpaths { id: String, subpaths: String },
}

#[derive(Subcommand, Debug)]
enum PeerCmd {
    List,
    Add { address: String },
    Rm { device_id: String },
}

#[derive(Subcommand, Debug)]
enum TrashCmd {
    List,
    Restore { id: i64 },
}

#[derive(Subcommand, Debug)]
enum RequestsCmd {
    List {
        #[arg(long)]
        folder: Option<String>,
        #[arg(long)]
        state: Option<String>,
    },
    Approve {
        folder: String,
        req: String,
    },
    Reject {
        folder: String,
        req: String,
    },
}

pub async fn run() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Serve(args) => serve(*args).await,
        other => {
            let token = cli.api_token.as_deref();
            let out = client_command(&cli.api, token, other, cli.json).await?;
            print_output(cli.json, out)
        }
    }
}

fn print_output(json_mode: bool, v: Value) -> Result<()> {
    if json_mode {
        println!("{}", serde_json::to_string_pretty(&v)?);
    } else if let Some(s) = v.as_str() {
        println!("{s}");
    } else {
        println!("{}", serde_json::to_string_pretty(&v)?);
    }
    Ok(())
}

#[test]
fn serve_limits_replace_persist_and_clear_windows() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = NodeConfig::load(dir.path()).unwrap();
    let Cmd::Serve(args) = Cli::try_parse_from([
        "tide",
        "serve",
        "--download-limit-bps",
        "123",
        "--bandwidth-schedule",
        "22:00-02:00=100:200",
        "--bandwidth-schedule",
        "08:00-09:00=10:20",
    ])
    .unwrap()
    .cmd
    else {
        unreachable!()
    };
    args.apply_limits(&mut cfg);
    cfg.save().unwrap();
    let mut cfg = NodeConfig::load(dir.path()).unwrap();
    assert_eq!(cfg.bandwidth_at(0), (100, 200));
    assert_eq!(cfg.bandwidth_at(480), (10, 20));
    let Cmd::Serve(args) = Cli::try_parse_from(["tide", "serve", "--clear-bandwidth-schedule"])
        .unwrap()
        .cmd
    else {
        unreachable!()
    };
    args.apply_limits(&mut cfg);
    assert_eq!(cfg.bandwidth_at(0), (0, 123));
}

#[test]
fn serve_data_dir_overrides_explicit_config() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = tmp.path().join("custom.json");
    let selected = tmp.path().join("chosen");
    let Cmd::Serve(mut args) = Cli::try_parse_from([
        "tide",
        "serve",
        "--config",
        cfg.to_str().unwrap(),
        "--data-dir",
        selected.to_str().unwrap(),
    ])
    .unwrap()
    .cmd
    else {
        unreachable!()
    };
    for text in ["{}", r#"{"data_dir":"from-json"}"#] {
        std::fs::write(&cfg, text).unwrap();
        assert_eq!(args.load_config().unwrap().data_dir, selected);
    }
    args.data_dir = None;
    assert_eq!(
        args.load_config().unwrap().data_dir,
        PathBuf::from("from-json")
    );
}

impl ServeArgs {
    fn load_config(&self) -> Result<NodeConfig> {
        let mut config = if let Some(path) = &self.config {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("설정 파일을 읽을 수 없습니다: {}", path.display()))?;
            serde_json::from_str::<NodeConfig>(&text).context("설정 파일 파싱 실패")?
        } else {
            let dir = self.data_dir.clone().unwrap_or_else(default_data_dir);
            let mut cfg = NodeConfig::load(&dir)?;
            cfg.data_dir = dir;
            return Ok(cfg);
        };
        if let Some(dir) = &self.data_dir {
            config.data_dir.clone_from(dir);
        }
        Ok(config)
    }
}

async fn serve(args: ServeArgs) -> Result<()> {
    // Logging
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
        .try_init();

    let mut config = args.load_config()?;
    args.apply_limits(&mut config);
    if let Some(l) = args.listen {
        config.listen = l;
    }
    if let Some(a) = args.api_listen {
        config.api_listen = if a.eq_ignore_ascii_case("none") || a.is_empty() {
            None
        } else {
            Some(a)
        };
    }
    if let Some(a) = args.advertise_addr {
        config.advertise_addr = Some(a);
    }
    if let Some(n) = args.device_name {
        config.device_name = Some(n);
    }
    for p in args.manual_peers {
        if !config.manual_peers.contains(&p) {
            config.manual_peers.push(p);
        }
    }
    if args.api_token.is_some() {
        config.api_token = args.api_token;
    }
    if args.no_watch {
        config.watch = false;
    }
    if args.no_tailscale {
        config.tailscale_discovery = false;
    }
    if let Some(t) = args.sync_tick_ms {
        config.sync_tick_ms = t;
    }
    if let Some(c) = args.chunk_size {
        config.chunk_size = c;
    }
    config.validate().map_err(|e| anyhow!("{e}"))?;

    // The container runtime can send SIGTERM as soon as the daemon is ready.
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    // Persist only after obtaining the exclusive data lock and binding the listeners.
    let cfg_exists = NodeConfig::config_path(&config.data_dir).exists();

    let api_listen = config.api_listen.clone();
    let api_token = config.api_token.clone();
    let listen = config.listen.clone();
    let data_dir_display = config.data_dir.display().to_string();
    let handle = tide_node::Node::start(config)
        .await
        .map_err(|e| anyhow!("{e}"))?;

    let mut api_addr: Option<String> = None;
    if let Some(addr) = api_listen {
        let server = tide_api::serve(handle.node.clone(), &addr, api_token)
            .await
            .with_context(|| format!("API 서버를 열 수 없습니다: {addr}"))?;
        api_addr = Some(server.addr.to_string());
        *handle.api_task.lock().unwrap() = Some(server.task);
    }

    handle
        .node
        .config()
        .save()
        .context("config.json 저장 실패")?;
    println!("tide v{}", tide_core::VERSION);
    println!(
        "  기기      : {} ({})",
        handle.node.device_name(),
        &handle.node.device_id()[..16]
    );
    println!(
        "  피어 리스너: {}",
        handle
            .node
            .listen_addr()
            .map(|a| a.to_string())
            .unwrap_or(listen)
    );
    if let Some(a) = &api_addr {
        println!("  관리 API  : http://{a}  (웹 대시보드: http://{a}/)");
    }
    println!("  데이터    : {data_dir_display}");
    if !cfg_exists {
        println!("  (새 config.json 생성됨)");
    }
    println!("Ctrl+C로 종료합니다.");

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = wait_for_shutdown(&handle.node) => {},
        _ = async {
            #[cfg(unix)]
            term.recv().await;
            #[cfg(not(unix))]
            std::future::pending::<()>().await;
        } => {},
    }
    handle.stop().await;
    println!("tide 종료됨");
    Ok(())
}

async fn wait_for_shutdown(node: &tide_node::Node) {
    let mut rx = node.shutdown_receiver();
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            break;
        }
    }
}

fn resolve_folder(api: &str, token: Option<&str>, arg: &str) -> Result<String> {
    let st = http::request(api, token, "GET", "/status", None)?;
    let folders = st["folders"]
        .as_array()
        .context("폴더 목록을 읽을 수 없습니다")?;
    if arg.is_empty() {
        bail!("폴더 이름이나 ID를 입력하세요");
    }
    if folders.iter().any(|f| f["id"] == arg) {
        return Ok(arg.to_owned());
    }
    // Never send an ambiguous prefix or name to a state-changing endpoint.
    let matched_name = folders.iter().any(|f| f["name"] == arg);
    let mut ids = folders.iter().filter_map(|f| {
        let id = f["id"].as_str()?;
        let matches = if matched_name {
            f["name"] == arg
        } else {
            id.starts_with(arg)
        };
        matches.then_some(id)
    });
    match (ids.next(), ids.next()) {
        (Some(id), None) => Ok(id.to_owned()),
        (Some(_), Some(_)) => bail!("여러 폴더가 일치합니다. 전체 폴더 ID를 지정하세요: {arg}"),
        _ => bail!("폴더를 찾을 수 없습니다: {arg} (tide folder list 로 확인)"),
    }
}

fn encode_query(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn split_csv(s: &str) -> Vec<String> {
    s.split(',')
        .map(|x| x.trim().to_string())
        .filter(|x| !x.is_empty())
        .collect()
}

async fn client_command(
    api: &str,
    token: Option<&str>,
    cmd: Cmd,
    json_mode: bool,
) -> Result<Value> {
    // One final API response per command. Helpers such as resolve_folder
    // still perform their own lookups before this call.
    macro_rules! response {
        ($method:expr, $path:expr, $body:expr $(,)?) => {{
            let value = http::request(api, token, $method, $path, $body)?;
            if json_mode {
                return Ok(value);
            }
            value
        }};
    }
    match cmd {
        Cmd::Serve(_) => unreachable!("serve handled separately"),
        Cmd::Status => {
            let st = response!("GET", "/status", None);
            let mut lines = Vec::new();
            lines.push(format!(
                "기기: {} ({}) · v{}",
                st["device_name"].as_str().unwrap_or(""),
                st["device_id"]
                    .as_str()
                    .unwrap_or("")
                    .chars()
                    .take(16)
                    .collect::<String>(),
                st["version"].as_str().unwrap_or("")
            ));
            lines.push(format!(
                "리스너: {} · API: {} · 광고 주소: {}",
                st["listen_addr"].as_str().unwrap_or("-"),
                st["api_addr"].as_str().unwrap_or("-"),
                st["advertise_addr"].as_str().unwrap_or("-")
            ));
            lines.push(String::new());
            lines.push("폴더:".into());
            if let Some(fs) = st["folders"].as_array() {
                if fs.is_empty() {
                    lines.push("  (없음)  — tide folder add <경로>".into());
                }
                for f in fs {
                    lines.push(format!(
                        "  {} [{}] {}{}{}  파일 {}개 · path {}{}",
                        &f["id"].as_str().unwrap_or("")[..f["id"].as_str().map(|s| s.len().min(12)).unwrap_or(0)],
                        if f["role"] == "owner" {
                            "내 폴더"
                        } else {
                            "공유받음"
                        },
                        f["name"].as_str().unwrap_or(""),
                        if f["read_only"] == true {
                            " (읽기전용)"
                        } else {
                            ""
                        },
                        if f["pending_join"] == true { " [합류 대기 중]" } else { "" },
                        f["files"].as_u64().unwrap_or(0),
                        f["path"].as_str().unwrap_or(""),
                        match f.get("pending_mass_delete").and_then(|p| p.as_object()) {
                            Some(p) => format!(
                                "  [⚠ 삭제 {}개 보류]\n    대상 예시 {}\n    승인 명령  tide folder confirm-deletes {} --revision {}",
                                p.get("count").and_then(|c| c.as_u64()).unwrap_or(0),
                                p.get("sample_paths").and_then(Value::as_array).map(|paths| paths.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")).unwrap_or_default(),
                                f["id"].as_str().unwrap_or(""),
                                p.get("revision").and_then(Value::as_str).unwrap_or("")
                            ),
                            None => String::new(),
                        }
                    ));
                }
            }
            lines.push(String::new());
            lines.push("피어:".into());
            if let Some(ps) = st["peers"].as_array() {
                if ps.is_empty() {
                    lines.push("  (없음)".into());
                }
                for p in ps {
                    lines.push(format!(
                        "  {} {} {} {}",
                        if p["connected"] == true { "●" } else { "○" },
                        p["device_name"].as_str().unwrap_or(""),
                        p["address"].as_str().unwrap_or("-"),
                        &p["device_id"].as_str().unwrap_or("")
                            [..12.min(p["device_id"].as_str().map(|s| s.len()).unwrap_or(0))]
                    ));
                }
            }
            let trs = st["transfers"].as_array().cloned().unwrap_or_default();
            lines.push(String::new());
            lines.push(format!("진행 중인 전송: {}건", trs.len()));
            for t in &trs {
                lines.push(format!(
                    "  {} {} {}/{} 청크 ({} / {} 바이트) · 병렬 {}피어",
                    t["direction"].as_str().unwrap_or(""),
                    t["path"].as_str().unwrap_or(""),
                    t["done_chunks"],
                    t["total_chunks"],
                    t["done_bytes"],
                    t["total_bytes"],
                    t["parallel_peers"].as_u64().unwrap_or(1)
                ));
            }
            let d = &st["discovery"];
            lines.push(format!(
                "발견: tailscale {} · 수동 피어 {} · 대기 중 쓰기 승인 {}건",
                if d["tailscale_available"] == true {
                    format!(
                        "사용 가능 (피어 {}대)",
                        d["peers"].as_array().map(|a| a.len()).unwrap_or(0)
                    )
                } else {
                    format!("미사용 ({})", d["tailscale_error"].as_str().unwrap_or("-"))
                },
                d["manual_peers"].as_array().map(|a| a.len()).unwrap_or(0),
                st["pending_write_requests"].as_u64().unwrap_or(0)
            ));
            let s = &st["stats"];
            lines.push(format!(
                "통계: 보낸 청크 {} ({} B) · 받은 청크 {} ({} B) · 세션 {}회",
                s["chunks_served"],
                s["bytes_served"],
                s["chunks_received"],
                s["bytes_received"],
                s["sessions_total"]
            ));
            lines.push(format!(
                "색인 전송 {}건 ({}묶음) · 전체 스캔 {}회 · 증분 스캔 {}회 · 파일 확인 {}건",
                s["index_entries_sent"],
                s["index_batches_sent"],
                s["full_scans"],
                s["incremental_scans"],
                s["files_examined"]
            ));
            let evs = st["recent_events"].as_array().cloned().unwrap_or_default();
            if !evs.is_empty() {
                lines.push(String::new());
                lines.push("최근 이벤트:".into());
                for e in evs.iter().rev().take(8) {
                    lines.push(format!(
                        "  [{}] {} — {}",
                        e["kind"].as_str().unwrap_or(""),
                        e["message"].as_str().unwrap_or(""),
                        e["ts"].as_i64().unwrap_or(0) / 1000
                    ));
                }
            }
            Ok(Value::String(lines.join("\n")))
        }
        Cmd::Identity => http::request(api, token, "GET", "/identity", None),
        Cmd::Folder { cmd } => match cmd {
            FolderCmd::List => {
                let st = response!("GET", "/folders", None);
                let fs = st["folders"].as_array().cloned().unwrap_or_default();
                let mut lines = vec![format!(
                    "{:<18} {:<6} {:<10} {:>6}  {}",
                    "ID", "역할", "권한", "파일", "이름 / 경로"
                )];
                for f in fs {
                    lines.push(format!(
                        "{:<18} {:<6} {:<10} {:>6}  {}  {}{}",
                        f["id"].as_str().unwrap_or(""),
                        if f["role"] == "owner" {
                            "owner"
                        } else {
                            "member"
                        },
                        if f["read_only"] == true {
                            "읽기전용"
                        } else {
                            "읽기/쓰기"
                        },
                        f["files"].as_u64().unwrap_or(0),
                        f["name"].as_str().unwrap_or(""),
                        f["path"].as_str().unwrap_or(""),
                        if f["pending_join"] == true {
                            " [합류 대기 중]"
                        } else {
                            ""
                        }
                    ));
                }
                Ok(Value::String(lines.join("\n")))
            }
            FolderCmd::Add { path, name } => {
                let r = response!(
                    "POST",
                    "/folders",
                    Some(&json!({"path": path, "name": name})),
                );
                Ok(Value::String(format!(
                    "폴더 추가됨: {} ({})  id={}",
                    r["name"].as_str().unwrap_or(""),
                    r["path"].as_str().unwrap_or(""),
                    r["id"].as_str().unwrap_or("")
                )))
            }
            FolderCmd::Rm { id } => {
                let fid = resolve_folder(api, token, &id)?;
                response!("DELETE", &format!("/folders/{fid}"), None);
                Ok(Value::String(format!("폴더 제거됨: {fid}")))
            }
            FolderCmd::Integrity { id } => {
                let fid = resolve_folder(api, token, &id)?;
                let report = response!("POST", &format!("/folders/{fid}/integrity"), None);
                let mut lines = vec![format!(
                    "파일 {}개 · 청크 {}개 검사 · 누락 {}개 · 손상 {}개 · 읽기 실패 {}개 · 복구 {}개 · 미복구 {}개",
                    report["checked_files"],
                    report["checked_chunks"],
                    report["missing_chunks"],
                    report["corrupt_chunks"],
                    report["unreadable_chunks"],
                    report["repaired_chunks"],
                    report["unrecoverable_chunks"]
                )];
                for (key, label) in [
                    ("changed_files", "원본 변경"),
                    ("unavailable_files", "원본 확인 불가"),
                    ("invalid_manifests", "매니페스트 오류"),
                    ("damaged_files", "검사 시 손상"),
                    ("unrecoverable_files", "복구 불가"),
                ] {
                    if let Some(paths) = report[key].as_array() {
                        for path in paths {
                            lines.push(format!("  {label}: {path}"));
                        }
                    }
                }
                Ok(Value::String(lines.join("\n")))
            }
            FolderCmd::Gc { id, apply } => {
                let fid = resolve_folder(api, token, &id)?;
                let report = response!(
                    "POST",
                    &format!("/folders/{fid}/gc"),
                    Some(&json!({"apply":apply})),
                );
                Ok(Value::String(if apply {
                    format!(
                        "청크 {}개 정리 ({}바이트)",
                        report["removed_chunks"], report["removed_bytes"]
                    )
                } else {
                    format!(
                        "정리 가능 청크 {}개 ({}바이트) · 실제 정리하려면 --apply 사용",
                        report["eligible_chunks"], report["eligible_bytes"]
                    )
                }))
            }
            FolderCmd::Rescan {
                id,
                allow_mass_delete,
            } => {
                let fid = resolve_folder(api, token, &id)?;
                let r = response!(
                    "POST",
                    &format!("/folders/{fid}/rescan"),
                    Some(&json!({"allow_mass_delete": allow_mass_delete})),
                );
                let held = r["held_deletions"].as_u64().unwrap_or(0);
                Ok(Value::String(format!(
                    "다시 스캔: 추가 {} · 변경 {} · 삭제 {} · 그대로 {} · 건너뜀 {}{}",
                    r["added"],
                    r["changed"],
                    r["removed"],
                    r["unchanged"],
                    r["skipped"],
                    if held > 0 {
                        format!("\n⚠ 대량 삭제 보류: {held}개 파일 삭제를 전파하지 않았습니다 — tide status에서 대상과 승인 명령을 확인하세요")
                    } else {
                        String::new()
                    }
                )))
            }
            FolderCmd::ConfirmDeletes { id, revision } => {
                let fid = resolve_folder(api, token, &id)?;
                let r = response!(
                    "POST",
                    &format!("/folders/{fid}/confirm-deletes"),
                    Some(&json!({"revision":revision})),
                );
                Ok(Value::String(format!(
                    "대량 삭제 확인됨: {}개 파일 삭제를 전파했습니다",
                    r["removed"].as_u64().unwrap_or(0)
                )))
            }
            FolderCmd::Files {
                id,
                tombstones,
                limit,
                after,
            } => {
                let fid = resolve_folder(api, token, &id)?;
                let mut path = format!("/folders/{fid}/files");
                if let Some(limit) = limit {
                    let cursor = encode_query(after.as_deref().unwrap_or_default());
                    path.push_str(&format!(
                        "?limit={limit}&after={cursor}&deleted={tombstones}"
                    ));
                }
                let r = response!("GET", &path, None);
                let arr = r[if tombstones { "tombstones" } else { "files" }]
                    .as_array()
                    .context("파일 목록을 읽을 수 없습니다")?;
                if arr.is_empty() {
                    return Ok(Value::String("파일 없음".into()));
                }
                let mut lines = vec![format!(
                    "{:<8} {:>8} {:<24} {}",
                    "버전", "크기", "해시", "경로"
                )];
                for f in arr {
                    lines.push(format!(
                        "v{:<7} {:>8} {:<24} {}",
                        f["version"],
                        f["size"],
                        &f["file_hash"].as_str().unwrap_or("")
                            [..12.min(f["file_hash"].as_str().map(|s| s.len()).unwrap_or(0))],
                        f["path"].as_str().unwrap_or("")
                    ));
                }
                if let Some(cursor) = r["next_after"].as_str() {
                    lines.push(format!("다음 페이지의 --after 값  {cursor}"));
                }
                Ok(Value::String(lines.join("\n")))
            }
            FolderCmd::Exclude { id, patterns } => {
                let fid = resolve_folder(api, token, &id)?;
                let ex = split_csv(&patterns);
                let r = response!(
                    "PUT",
                    &format!("/folders/{fid}/options"),
                    Some(&json!({"excludes": ex})),
                );
                Ok(Value::String(format!(
                    "제외 패턴 설정됨: {:?}",
                    r["excludes"]
                )))
            }
            FolderCmd::Subpaths { id, subpaths } => {
                let fid = resolve_folder(api, token, &id)?;
                let subs = split_csv(&subpaths);
                let r = response!(
                    "PUT",
                    &format!("/folders/{fid}/options"),
                    Some(&json!({"selected_subpaths": subs})),
                );
                Ok(Value::String(format!(
                    "선택 동기화 하위 경로: {:?}",
                    r["selected_subpaths"]
                )))
            }
        },
        Cmd::Invite {
            folder,
            read_only,
            expires,
            multi_use,
        } => {
            let fid = resolve_folder(api, token, &folder)?;
            let r = response!(
                "POST",
                &format!("/folders/{fid}/invite"),
                Some(&json!({
                    "read_only": read_only,
                    "expires_in_secs": expires,
                    "one_time": !multi_use,
                })),
            );
            Ok(Value::String(format!(
                    "{}\n({}) · {} · 주소 {} · 만료 {}\n※ 이 링크에는 폴더 키가 들어 있어 비밀번호급입니다 — 지금 한 번만 표시됩니다. 로그·채팅에 남기지 말고, 필요하면 즉시 폐기(revoke)하세요.",
                    r["link"].as_str().unwrap_or(""),
                    if read_only {
                        "읽기전용"
                    } else {
                        "읽기/쓰기"
                    },
                    if r["one_time"] == true {
                        "1회용"
                    } else {
                        "다회용"
                    },
                    r["address"].as_str().unwrap_or(""),
                    r["expires_at"]
                        .as_i64()
                        .map(|e| format!("unix {e}"))
                        .unwrap_or_else(|| "없음".into())
            )))
        }
        Cmd::Join {
            link,
            path,
            name,
            preserve_existing,
        } => {
            let r = response!(
                "POST",
                "/invites/accept",
                Some(&json!({
                    "link": link,
                    "path": path,
                    "name": name,
                    "preserve_existing": preserve_existing
                })),
            );
            Ok(Value::String(format!(
                "{}  {} ({}) id={}{}",
                if r["pending_join"] == true {
                    "폴더 합류 대기 중"
                } else {
                    "폴더 합류 완료"
                },
                r["name"].as_str().unwrap_or(""),
                r["path"].as_str().unwrap_or(""),
                r["id"].as_str().unwrap_or(""),
                if r["read_only"] == true {
                    " [읽기전용]"
                } else {
                    ""
                }
            )))
        }
        Cmd::Peer { cmd } => match cmd {
            PeerCmd::List => {
                let r = response!("GET", "/peers", None);
                let ps = r["peers"].as_array().cloned().unwrap_or_default();
                if ps.is_empty() {
                    return Ok(Value::String("피어 없음".into()));
                }
                let mut lines = Vec::new();
                for p in ps {
                    lines.push(format!(
                        "{} {}  {}  {}  last_seen={}",
                        if p["connected"] == true {
                            "● 연결"
                        } else {
                            "○ 오프라인"
                        },
                        p["device_name"].as_str().unwrap_or(""),
                        p["device_id"].as_str().unwrap_or(""),
                        p["address"].as_str().unwrap_or("주소 없음"),
                        p["last_seen"].as_i64().unwrap_or(0) / 1000
                    ));
                }
                Ok(Value::String(lines.join("\n")))
            }
            PeerCmd::Add { address } => {
                response!("POST", "/peers", Some(&json!({"address": address})),);
                Ok(Value::String(format!("수동 피어 주소 추가: {address}")))
            }
            PeerCmd::Rm { device_id } => {
                response!("DELETE", &format!("/peers/{device_id}"), None);
                Ok(Value::String(format!("피어 제거됨: {device_id}")))
            }
        },
        Cmd::Events { limit, since } => {
            let r = response!("GET", &format!("/events?since={since}&limit={limit}"), None,);
            let evs = r["events"].as_array().cloned().unwrap_or_default();
            if evs.is_empty() {
                return Ok(Value::String("이벤트 없음".into()));
            }
            let mut lines = Vec::new();
            for e in evs {
                lines.push(format!(
                    "#{} [{}] {} — {}",
                    e["id"],
                    e["kind"].as_str().unwrap_or(""),
                    e["message"].as_str().unwrap_or(""),
                    e["ts"].as_i64().unwrap_or(0) / 1000
                ));
            }
            Ok(Value::String(lines.join("\n")))
        }
        Cmd::History { folder, path } => {
            let fid = resolve_folder(api, token, &folder)?;
            let enc = encode_query(&path);
            let r = response!("GET", &format!("/folders/{fid}/history?path={enc}"), None,);
            let vs = r["versions"].as_array().cloned().unwrap_or_default();
            if vs.is_empty() {
                return Ok(Value::String("히스토리 없음".into()));
            }
            let mut lines = vec![format!(
                "{:<6} {:<6} {:<14} {:>10}  {}",
                "id", "버전", "사유", "크기", "해시"
            )];
            for v in vs {
                lines.push(format!(
                    "{:<6} v{:<5} {:<14} {:>10}  {}",
                    v["id"],
                    v["version"],
                    v["reason"].as_str().unwrap_or(""),
                    v["size"],
                    v["file_hash"].as_str().unwrap_or("")
                ));
            }
            Ok(Value::String(lines.join("\n")))
        }
        Cmd::Restore {
            folder,
            path,
            version_id,
        } => {
            let fid = resolve_folder(api, token, &folder)?;
            response!(
                "POST",
                &format!("/folders/{fid}/restore"),
                Some(&json!({"path": path, "version_id": version_id})),
            );
            Ok(Value::String(format!("복원됨: {path} ← 버전 {version_id}")))
        }
        Cmd::Trash { cmd } => match cmd {
            TrashCmd::List => {
                let r = response!("GET", "/trash", None);
                let tr = r["trash"].as_array().cloned().unwrap_or_default();
                if tr.is_empty() {
                    return Ok(Value::String("휴지통 비어 있음".into()));
                }
                let mut lines = vec![format!(
                    "{:<5} {:>10} {:<14} {}",
                    "id", "크기", "삭제일", "원래 경로"
                )];
                for t in tr {
                    lines.push(format!(
                        "{:<5} {:>10} {:<14} {}",
                        t["id"],
                        t["size"],
                        t["deleted_at"].as_i64().unwrap_or(0) / 1000,
                        t["orig_path"].as_str().unwrap_or("")
                    ));
                }
                Ok(Value::String(lines.join("\n")))
            }
            TrashCmd::Restore { id } => {
                response!("POST", &format!("/trash/{id}/restore"), Some(&json!({})),);
                Ok(Value::String(format!("휴지통에서 복원됨: id={id}")))
            }
        },
        Cmd::Requests { cmd } => match cmd {
            RequestsCmd::List { folder, state } => {
                let mut q = Vec::new();
                if let Some(f) = folder {
                    q.push(format!("folder={}", resolve_folder(api, token, &f)?));
                }
                if let Some(s) = state {
                    q.push(format!("state={s}"));
                }
                let path = if q.is_empty() {
                    "/requests".to_string()
                } else {
                    format!("/requests?{}", q.join("&"))
                };
                let r = response!("GET", &path, None);
                let reqs = r["requests"].as_array().cloned().unwrap_or_default();
                if reqs.is_empty() {
                    return Ok(Value::String("요청 없음".into()));
                }
                let mut lines = vec![format!(
                    "{:<10} {:<10} {:<14} {}",
                    "req id", "상태", "피어", "경로 (폴더)"
                )];
                for w in reqs {
                    lines.push(format!(
                        "{:<10} {:<10} {:<14} {}  [{}]",
                        w["id"].as_str().unwrap_or(""),
                        w["state"].as_str().unwrap_or(""),
                        w["device_name"].as_str().unwrap_or(""),
                        w["path"].as_str().unwrap_or(""),
                        &w["folder_id"].as_str().unwrap_or("")
                            [..8.min(w["folder_id"].as_str().map(|s| s.len()).unwrap_or(0))]
                    ));
                }
                Ok(Value::String(lines.join("\n")))
            }
            RequestsCmd::Approve { folder, req } => {
                let fid = resolve_folder(api, token, &folder)?;
                response!(
                    "POST",
                    &format!("/folders/{fid}/requests/{req}/approve"),
                    Some(&json!({})),
                );
                Ok(Value::String(format!(
                    "쓰기 요청 승인됨: {req} — 피어가 읽기/쓰기로 전환됩니다"
                )))
            }
            RequestsCmd::Reject { folder, req } => {
                let fid = resolve_folder(api, token, &folder)?;
                response!(
                    "POST",
                    &format!("/folders/{fid}/requests/{req}/reject"),
                    Some(&json!({})),
                );
                Ok(Value::String(format!("쓰기 요청 거부됨: {req}")))
            }
        },
        Cmd::Discovery => {
            let r = response!("GET", "/discovery", None);
            let d = &r["discovery"];
            let mut lines = vec![format!(
                "Tailscale: {} ({}) · 자체 주소: {}",
                if d["tailscale_available"] == true {
                    "사용 가능"
                } else {
                    "미사용"
                },
                d["tailscale_error"].as_str().unwrap_or("-"),
                d["self_address"].as_str().unwrap_or("-")
            )];
            if let Some(ps) = d["peers"].as_array() {
                for p in ps {
                    lines.push(format!(
                        "  {} {} {} ({})",
                        if p["online"] == true { "●" } else { "○" },
                        p["name"].as_str().unwrap_or(""),
                        p["address"].as_str().unwrap_or(""),
                        p["source"].as_str().unwrap_or("")
                    ));
                }
            }
            if let Some(mp) = d["manual_peers"].as_array() {
                for p in mp {
                    lines.push(format!("  (수동) {}", p.as_str().unwrap_or("")));
                }
            }
            Ok(Value::String(lines.join("\n")))
        }
    }
}
