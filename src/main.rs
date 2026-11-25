#[cfg(not(unix))]
compile_error!("the walweave binary requires Unix domain sockets");

mod app;

use std::process::ExitCode;

fn main() -> ExitCode {
    match app::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("walweave: {}: {}", error.code(), error);
            ExitCode::FAILURE
        }
    }
}
