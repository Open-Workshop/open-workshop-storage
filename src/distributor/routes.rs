use std::sync::Arc;

use axum::middleware;
use axum::routing::{get, post};
use axum::Router;

use crate::distributor::handlers::files as distributor_files;
use crate::shared::runtime::AppState;
use crate::shared::web::{base_router, cors_middleware};
use crate::shared::{openapi_docs, telemetry};

fn common() -> Router {
    base_router().merge(openapi_docs::distributor_docs_router())
}

fn middleware(router: Router) -> Router {
    router
        .layer(middleware::from_fn(cors_middleware))
        .layer(middleware::from_fn(telemetry::trace_request))
}

pub fn build_distributor_router(state: Arc<AppState>) -> Router {
    middleware(
        common()
            .route("/blurhashes", post(distributor_files::blurhashes))
            .route(
                "/download/{storage_type}/{*path}",
                get(distributor_files::download).head(distributor_files::download),
            )
            .layer(axum::extract::Extension(state)),
    )
}

#[cfg(feature = "dedup-storage")]
pub fn build_dedup_distributor_router(
    state: Arc<AppState>,
    reader: Arc<crate::distributor::dedup::reader::Reader>,
) -> Router {
    use crate::distributor::dedup::http;
    middleware(
        common()
            .route(
                "/blurhashes",
                post(crate::distributor::dedup::blurhash::blurhashes),
            )
            .route(
                "/download/{storage_type}/{*path}",
                get(http::download).head(http::download),
            )
            .layer(axum::extract::Extension(state))
            .layer(axum::extract::Extension(reader)),
    )
}
