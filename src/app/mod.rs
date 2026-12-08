mod arguments;
mod client;
mod offline;
mod protocol;
mod salvage;
mod server;
mod trace;

use walweave::recovery::Boundary;
use walweave::Result;

pub(crate) fn run() -> Result<()> {
    let action = arguments::parse(std::env::args_os().skip(1))?;
    match action {
        arguments::Action::Serve(settings) => server::run(settings),
        arguments::Action::Client(settings) => client::run(settings),
        arguments::Action::Offline(settings) => offline::run(settings),
        arguments::Action::Salvage(settings) => salvage::run(settings),
        arguments::Action::Trace { db, key, limit } => trace::run(&db, &key, limit),
        arguments::Action::Boundaries => {
            for phase in Boundary::ALL {
                println!("{phase}");
            }
            Ok(())
        }
        arguments::Action::Help => {
            print!("{}", arguments::HELP);
            Ok(())
        }
    }
}
