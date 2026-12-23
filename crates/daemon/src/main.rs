//! `freeseekd [--config <file.toml>]`: see `freeseek_core::daemon`.

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())).init();
    freeseek_core::daemon::main(std::env::args().skip(1))
}
