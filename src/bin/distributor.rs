#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let telemetry = tokio::task::spawn_blocking(|| {
        open_workshop_storage::shared::telemetry::init("open-workshop-storage-distributor")
    })
    .await??;
    open_workshop_storage::shared::telemetry::init_logging(
        telemetry.as_ref().and_then(|p| p.logs()),
    )?;
    let result = run().await;
    open_workshop_storage::shared::shutdown::finish_telemetry(telemetry, result).await
}

async fn run() -> anyhow::Result<()> {
    #[cfg(feature = "dedup-storage")]
    {
        use open_workshop_storage::distributor::dedup::reader::Reader;
        use open_workshop_storage::distributor::routes::build_dedup_distributor_router;
        use open_workshop_storage::shared::{config::AppConfig, runtime::AppState, shutdown};
        use tokio_util::sync::CancellationToken;

        let grace = shutdown::grace_period(
            std::env::var("OW_STORAGE_SHUTDOWN_GRACE_SECONDS")
                .ok()
                .as_deref(),
        )?;
        let config = AppConfig::load()?;
        config.blurhash_components()?;
        config.blurhash_image_dimension()?;
        let state = AppState::new(config)?;
        let metrics_interval =
            open_workshop_storage::distributor::dedup::blurhash_metrics_snapshot_interval(
                std::env::var("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
                    .ok()
                    .as_deref(),
                std::env::var("OW_DISTRIBUTOR_METRICS_SNAPSHOT_SECONDS")
                    .ok()
                    .as_deref(),
            )?;
        let reader = Reader::from_env().await?.ok_or_else(|| {
            anyhow::anyhow!(
                "new storage configuration must be enabled; legacy storage is not supported"
            )
        })?;
        let host = std::env::var("OPEN_WORKSHOP_HOST")?;
        let port: u16 = std::env::var("OPEN_WORKSHOP_PORT")?.parse()?;
        let addr: std::net::SocketAddr = format!("{host}:{port}").parse()?;
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let metrics_task = metrics_interval.map(|interval| {
            open_workshop_storage::distributor::dedup::register_blurhash_cache_metrics(
                &state, interval,
            )
        });
        let archive_tasks = state.archive_tasks.clone();
        let app = build_dedup_distributor_router(state, reader);
        let token = CancellationToken::new();
        let server_token = token.clone();
        let result = shutdown::drive(
            shutdown::drain_tracked(
                async move {
                    axum::serve(listener, app)
                        .with_graceful_shutdown(server_token.cancelled_owned())
                        .await?;
                    Ok(())
                },
                archive_tasks,
            ),
            shutdown::termination_signal(),
            token,
            grace,
        )
        .await;
        if let Some(task) = metrics_task {
            task.abort();
            let _ = task.await;
        }
        result
    }
    #[cfg(not(feature = "dedup-storage"))]
    anyhow::bail!("Distributor requires a build with the dedup-storage feature")
}
