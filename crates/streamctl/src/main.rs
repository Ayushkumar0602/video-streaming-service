//! `streamctl` binary entry point.

use std::ffi::OsString;

#[tokio::main]
async fn main() {
    // CLI entrypoint forwards raw OS args to clap; no privilege/security decision uses argv[0].
    // nosemgrep: rust.lang.security.args-os.args-os
    let args: Vec<OsString> = std::env::args_os().collect();
    let code = streamctl::run_cli(args).await;
    if code != 0 {
        std::process::exit(code);
    }
}
