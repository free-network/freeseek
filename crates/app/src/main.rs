fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())).init();
    // `freeseek --daemon [--config <file>]` runs headless, as freeseekd does.
    let mut args = std::env::args().skip(1).peekable();
    if args.peek().map(String::as_str) == Some("--daemon") {
        return freeseek_core::daemon::main(args.skip(1));
    }
    freeseek::run(freeseek::NodeSource::Spawn(Vec::new()), None)
}
