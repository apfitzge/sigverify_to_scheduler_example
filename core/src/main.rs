use clap::Parser;
use orchestrator::run_orchestration_loop;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

mod core_status_sender;
mod internal_workers;
mod orchestrator;
mod process;
mod shmem;
mod uds;

#[derive(Debug, Parser)]
#[command(name = "core")]
#[command(about = "Core orchestrator process")]
struct Args {
    #[arg(long)]
    config: PathBuf,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let shutdown_requested = Arc::new(AtomicBool::new(false));
    let restart_requested = Arc::new(AtomicBool::new(false));

    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;
    signal_hook::flag::register(signal_hook::consts::SIGUSR1, Arc::clone(&restart_requested))?;

    run_orchestration_loop(&args.config, shutdown_requested, restart_requested)
}
