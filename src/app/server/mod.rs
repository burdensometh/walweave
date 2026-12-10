mod endpoint;
mod session;

use std::os::unix::net::UnixStream;
use std::sync::mpsc::{self, Receiver, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use walweave::recovery::Engine;
use walweave::{Error, Result};

use super::arguments::ServerSettings;
use super::protocol::write_line;
use endpoint::Endpoint;

pub(super) fn run(settings: ServerSettings) -> Result<()> {
    let engine = Arc::new(Engine::open(&settings.db, settings.options)?);
    if let Some(report) = engine.recovery_report() {
        eprintln!("walweave: catalog recovery: {}", report.detail);
        if let Some(quarantine) = &report.quarantined_catalog {
            eprintln!("walweave: damaged catalog preserved at {}", quarantine.display());
        }
    }
    let endpoint = Endpoint::bind(&settings.socket)?;
    let (send, receive) = mpsc::sync_channel(settings.workers * 2);
    let receive = Arc::new(Mutex::new(receive));
    for worker in 0..settings.workers {
        let receive = Arc::clone(&receive);
        let engine = Arc::clone(&engine);
        let idle = settings.idle;
        thread::Builder::new()
            .name(format!("walweave-ipc-{worker}"))
            .spawn(move || worker_loop(receive, engine, idle))?;
    }
    eprintln!("walweave: listening at {}", settings.socket.display());
    loop {
        let stream = endpoint.accept()?;
        stream.set_read_timeout(Some(settings.idle))?;
        stream.set_write_timeout(Some(settings.idle))?;
        match send.try_send(stream) {
            Ok(()) => {}
            Err(TrySendError::Full(mut stream)) => {
                let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
                let _ = write_line(&mut stream, "ERR busy connection queue full");
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err(Error::Unavailable("server worker pool disconnected".into()));
            }
        }
    }
}

fn worker_loop(queue: Arc<Mutex<Receiver<UnixStream>>>, engine: Arc<Engine>, idle: Duration) {
    loop {
        let stream = match queue.lock() {
            Ok(receiver) => receiver.recv(),
            Err(_) => return,
        };
        let Ok(stream) = stream else {
            return;
        };
        if let Err(error) = stream.set_read_timeout(Some(idle)) {
            eprintln!("walweave: session timeout: {error}");
            continue;
        }
        if let Err(error) = session::handle(&engine, stream) {
            if let Error::Io(io_error) = &error {
                use std::io::ErrorKind;
                if matches!(io_error.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                    continue;
                }
            }
            eprintln!("walweave: session: {}: {}", error.code(), error);
        }
    }
}
