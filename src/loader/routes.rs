use std::sync::Arc;

use axum::middleware;
use axum::routing::{delete, get, post};
use axum::Router;

use crate::loader::handlers::{files as loader_files, transfers};
use crate::shared::runtime::AppState;
use crate::shared::web::{base_router, cors_middleware};
use crate::shared::{openapi_docs, telemetry};

pub fn build_loader_router(state: Arc<AppState>) -> Router {
    base_router()
        .merge(openapi_docs::loader_docs_router())
        .route("/upload", post(loader_files::upload))
        .route("/delete", delete(loader_files::delete))
        .route(
            "/transfer/start",
            get(transfers::transfer_start_get).post(transfers::transfer_start_post),
        )
        .route("/transfer/upload", post(transfers::transfer_upload))
        .route("/transfer/ws/{job_id}", get(transfers::transfer_ws))
        .route("/transfer/repack", post(transfers::transfer_repack))
        .route("/transfer/move", post(transfers::transfer_move))
        .layer(axum::extract::Extension(state))
        .layer(middleware::from_fn(cors_middleware))
        .layer(middleware::from_fn(telemetry::trace_request))
}
