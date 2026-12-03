use std::sync::Arc;

use axum::middleware;
use axum::routing::{get, post};
use axum::Router;

use crate::distributor::handlers::files as distributor_files;
use crate::shared::runtime::AppState;
use crate::shared::web::{base_router, cors_middleware};
use crate::shared::{openapi_docs, telemetry};

pub fn build_distributor_router(state: Arc<AppState>) -> Router {
    base_router()
        .merge(openapi_docs::distributor_docs_router())
        .route("/blurhashes", post(distributor_files::blurhashes))
        .route(
            "/download/{storage_type}/{*path}",
            get(distributor_files::download).head(distributor_files::download),
        )
        .layer(axum::extract::Extension(state))
        .layer(middleware::from_fn(cors_middleware))
        .layer(middleware::from_fn(telemetry::trace_request))
}
