//! `streamctl` binary entry point.

use std::ffi::OsString;

#[tokio::main]
async fn main() {
    let args: Vec<OsString> = std::env::args_os().collect();
    let code = streamctl::run_cli(args).await;
    if code != 0 {
        std::process::exit(code);
    }
}
