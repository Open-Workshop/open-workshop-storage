use super::*;

#[test]
fn outgoing_http_attributes_include_destination_and_remove_query() {
    let uri: Uri = "https://access.openworkshop.miskler.ru/mod/42?token=secret"
        .parse()
        .unwrap();
    let attrs = client_http_attributes(&uri);
    let get = |key: &str| {
        attrs
            .iter()
            .find(|v| v.key.as_str() == key)
            .unwrap()
            .value
            .to_string()
    };
    assert_eq!(get("server.address"), "access.openworkshop.miskler.ru");
    assert_eq!(get("server.port"), "443");
    assert_eq!(
        get("url.full"),
        "https://access.openworkshop.miskler.ru/mod/42"
    );

    let uri: Uri = "https://user:password@example.org/path?token=secret"
        .parse()
        .unwrap();
    let attrs = client_http_attributes(&uri);
    assert!(
        attrs
            .iter()
            .any(|v| v.key.as_str() == "url.full"
                && v.value.to_string() == "https://example.org/path")
    );

    let uri: Uri = "http://127.0.0.1:7776/internal/storage/transfer-completions"
        .parse()
        .unwrap();
    let attrs = client_http_attributes(&uri);
    assert!(attrs
        .iter()
        .any(|v| v.key.as_str() == "server.port" && v.value.to_string() == "7776"));
}
