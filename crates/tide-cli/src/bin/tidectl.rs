#[tokio::main]
async fn main() {
    if let Err(e) = tide_cli::run().await {
        eprintln!("오류: {e:#}");
        std::process::exit(1);
    }
}
