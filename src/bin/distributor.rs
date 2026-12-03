use std::net::SocketAddr;

use open_workshop_storage::distributor::routes::build_distributor_router;
use open_workshop_storage::shared::config::AppConfig;
use open_workshop_storage::shared::runtime::AppState;
use open_workshop_storage::shared::telemetry;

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
    let _telemetry =
        tokio::task::spawn_blocking(|| telemetry::init("open-workshop-storage-distributor"))
            .await
            .unwrap_or(None);
    let config = AppConfig::load();
    let state = AppState::new(config)?;
    #[cfg(feature = "dedup-storage")]
    let app = if let Some(reader) =
        open_workshop_storage::distributor::dedup::reader::Reader::from_env().await?
    {
        open_workshop_storage::distributor::routes::build_dedup_distributor_router(state, reader)
    } else {
        build_distributor_router(state)
    };
    #[cfg(not(feature = "dedup-storage"))]
    let app = {
        if std::env::var_os("OW_DISTRIBUTOR_DEDUP_ENABLED").is_some_and(|v| v != "0") {
            anyhow::bail!("dedup distributor mode requires the dedup-storage feature");
        }
        build_distributor_router(state)
    };
    let host = std::env::var("OPEN_WORKSHOP_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = std::env::var("OPEN_WORKSHOP_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(8000);
    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
