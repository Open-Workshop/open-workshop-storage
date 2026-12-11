#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let telemetry = tokio::task::spawn_blocking(|| {
        open_workshop_storage::shared::telemetry::init("open-workshop-storage-loader")
    })
    .await??;
    open_workshop_storage::shared::telemetry::init_logging(
        telemetry.as_ref().and_then(|p| p.logs()),
    )?;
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
