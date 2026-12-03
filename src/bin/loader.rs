use std::net::SocketAddr;

use open_workshop_storage::loader::routes::build_loader_router;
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
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--dedup")) {
        #[cfg(all(feature = "dedup-storage", unix))]
        return open_workshop_storage::loader::dedup::service::run(
            open_workshop_storage::loader::dedup::service::Settings::from_env()?,
        )
        .await;
        #[cfg(not(all(feature = "dedup-storage", unix)))]
        anyhow::bail!("dedup loader mode requires a Unix build with the dedup-storage feature");
    }
    if std::env::args_os().nth(1).is_some() || std::env::var_os("OW_DEDUP_SOCKET").is_some() {
        anyhow::bail!("unexpected Loader arguments or dedup configuration: use --dedup");
    }
    let _telemetry =
        tokio::task::spawn_blocking(|| telemetry::init("open-workshop-storage-loader"))
            .await
            .unwrap_or(None);
    let config = AppConfig::load();
    let state = AppState::new(config)?;
    let app = build_loader_router(state);
    let host = std::env::var("OPEN_WORKSHOP_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = std::env::var("OPEN_WORKSHOP_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(8001);
    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
