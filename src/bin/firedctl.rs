//! `firedctl` command-line entry point.

#[tokio::main]
async fn main() -> std::process::ExitCode {
    fired::cli::ctl_main().await
}
