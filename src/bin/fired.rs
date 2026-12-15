//! `fired` daemon entry point.

#[tokio::main]
async fn main() -> std::process::ExitCode {
    fired::cli::daemon_main().await
}
