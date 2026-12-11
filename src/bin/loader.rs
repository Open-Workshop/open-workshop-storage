#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let telemetry = tokio::task::spawn_blocking(|| {
        open_workshop_storage::shared::telemetry::init("open-workshop-storage-loader")
    })
    .await??;
    open_workshop_storage::shared::telemetry::init_logging(
        telemetry.as_ref().and_then(|p| p.logs()),
    )?;
    let result = run().await;
    open_workshop_storage::shared::shutdown::finish_telemetry(telemetry, result).await
}

async fn run() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    if let Some(arg) = args.next() {
        if arg != "--dedup" || args.next().is_some() {
            anyhow::bail!("unexpected Loader arguments");
        }
    }
    #[cfg(all(feature = "dedup-storage", unix))]
    {
        use open_workshop_storage::shared::shutdown;
        use tokio_util::sync::CancellationToken;
        let grace = shutdown::grace_period(
            std::env::var("OW_STORAGE_SHUTDOWN_GRACE_SECONDS")
                .ok()
                .as_deref(),
        )?;
        let settings = open_workshop_storage::loader::dedup::service::Settings::from_env()?;
        let token = CancellationToken::new();
        shutdown::drive(
            open_workshop_storage::loader::dedup::service::run(settings, token.clone()),
            shutdown::termination_signal(),
            token,
            grace,
        )
        .await
    }
    #[cfg(not(all(feature = "dedup-storage", unix)))]
    anyhow::bail!("Loader requires a Unix build with the dedup-storage feature")
}
