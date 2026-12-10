fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init();
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let mut args = std::env::args_os().skip(1);
    if let Some(arg) = args.next() {
        if arg != "--dedup" || args.next().is_some() {
            anyhow::bail!("unexpected Loader arguments");
        }
    }
    #[cfg(all(feature = "dedup-storage", unix))]
    {
        open_workshop_storage::loader::dedup::service::run(
            open_workshop_storage::loader::dedup::service::Settings::from_env()?,
        )
        .await
    }
    #[cfg(not(all(feature = "dedup-storage", unix)))]
    anyhow::bail!("Loader requires a Unix build with the dedup-storage feature")
}
