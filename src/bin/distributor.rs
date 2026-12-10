fn init_tracing() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .map_err(|error| anyhow::anyhow!("RUST_LOG must be configured: {error}"))?;
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing()?;
    #[cfg(feature = "dedup-storage")]
    {
        use open_workshop_storage::distributor::dedup::reader::Reader;
        use open_workshop_storage::distributor::routes::build_dedup_distributor_router;
        use open_workshop_storage::shared::{config::AppConfig, runtime::AppState, telemetry};

        let _telemetry =
            tokio::task::spawn_blocking(|| telemetry::init("open-workshop-storage-distributor"))
                .await?;
        let config = AppConfig::load()?;
        config.blurhash_components()?;
        config.blurhash_image_dimension()?;
        let state = AppState::new(config)?;
        let reader = Reader::from_env().await?.ok_or_else(|| {
            anyhow::anyhow!(
                "new storage configuration must be enabled; legacy storage is not supported"
            )
        })?;
        let app = build_dedup_distributor_router(state, reader);
        let host = std::env::var("OPEN_WORKSHOP_HOST")?;
        let port: u16 = std::env::var("OPEN_WORKSHOP_PORT")?.parse()?;
        let addr: std::net::SocketAddr = format!("{host}:{port}").parse()?;
        let listener = tokio::net::TcpListener::bind(addr).await?;
        axum::serve(listener, app).await?;
        Ok(())
    }
    #[cfg(not(feature = "dedup-storage"))]
    anyhow::bail!("Distributor requires a build with the dedup-storage feature")
}
