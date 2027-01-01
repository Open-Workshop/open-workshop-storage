#[path = "../../common/mod.rs"]
mod common;

use axum::body::Body;
use axum::http::{header::LOCATION, Method, StatusCode};
use common::{call, response_bytes, response_text};
use open_workshop_storage::shared::openapi_docs::{distributor_docs_router, loader_docs_router};
use serde_json::Value;

async fn json_from_response(response: axum::response::Response) -> Value {
    serde_json::from_slice(&response_bytes(response).await).expect("parse openapi json")
}

#[tokio::test]
async fn distributor_swagger_ui_and_openapi_are_exposed() {
    let app = distributor_docs_router();

    let docs = call(&app, Method::GET, "/", Body::empty()).await;
    assert_eq!(docs.status(), StatusCode::OK);
    let docs_text = response_text(docs).await;
    assert!(docs_text.contains("swagger-ui"));

    let redoc_redirect = call(&app, Method::GET, "/redoc", Body::empty()).await;
    assert_eq!(redoc_redirect.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        redoc_redirect
            .headers()
            .get(LOCATION)
            .and_then(|value| value.to_str().ok()),
        Some("redoc/")
    );

    let redoc = call(&app, Method::GET, "/redoc/", Body::empty()).await;
    assert_eq!(redoc.status(), StatusCode::OK);
    let redoc_text = response_text(redoc).await;
    assert!(redoc_text.contains("redoc"));
    assert!(redoc_text.contains("../openapi.json"));

    let openapi =
        json_from_response(call(&app, Method::GET, "/openapi.json", Body::empty()).await).await;
    let paths = openapi["paths"].as_object().expect("paths object");
    assert!(paths.contains_key("/healthz"));
    assert!(paths.contains_key("/blurhashes"));
    assert!(paths.contains_key("/download/{storage_type}/{path}"));
    assert_eq!(openapi["servers"][0]["url"], "./");
}

#[tokio::test]
async fn loader_swagger_ui_and_openapi_are_exposed() {
    let app = loader_docs_router();

    let docs = call(&app, Method::GET, "/", Body::empty()).await;
    assert_eq!(docs.status(), StatusCode::OK);
    let docs_text = response_text(docs).await;
    assert!(docs_text.contains("swagger-ui"));

    let redoc_redirect = call(&app, Method::GET, "/redoc", Body::empty()).await;
    assert_eq!(redoc_redirect.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        redoc_redirect
            .headers()
            .get(LOCATION)
            .and_then(|value| value.to_str().ok()),
        Some("redoc/")
    );

    let redoc = call(&app, Method::GET, "/redoc/", Body::empty()).await;
    assert_eq!(redoc.status(), StatusCode::OK);
    let redoc_text = response_text(redoc).await;
    assert!(redoc_text.contains("redoc"));
    assert!(redoc_text.contains("../openapi.json"));

    let openapi =
        json_from_response(call(&app, Method::GET, "/openapi.json", Body::empty()).await).await;
    let paths = openapi["paths"].as_object().expect("paths object");
    assert!(paths.contains_key("/healthz"));
    assert!(!paths.contains_key("/upload"));
    assert!(!paths.contains_key("/delete"));
    assert!(!paths.contains_key("/transfer/start"));
    assert!(paths.contains_key("/transfer/prepare"));
    assert!(paths.contains_key("/transfer/upload"));
    assert!(paths.contains_key("/transfer/move"));
    assert!(paths.contains_key("/transfer/delete"));
    assert!(paths.contains_key("/transfer/abandon"));
    assert!(paths.contains_key("/transfer/cancel"));
    assert!(paths.contains_key("/transfer/progress"));
    assert!(paths.contains_key("/transfer/sizes"));
    assert!(paths.contains_key("/transfer/ws/{job_id}"));
    assert_eq!(openapi["servers"][0]["url"], "./");
}
