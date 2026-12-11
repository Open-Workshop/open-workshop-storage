use super::*;

#[test]
fn telemetry_resource_requires_configured_host_and_environment() {
    let no_settings = Resource::builder_empty().build();
    assert!(resource("storage-test", no_settings)
        .unwrap_err()
        .to_string()
        .contains("host.name"));
    let no_environment = Resource::builder_empty()
        .with_attribute(KeyValue::new("host.name", "test-host"))
        .build();
    assert!(resource("storage-test", no_environment)
        .unwrap_err()
        .to_string()
        .contains("deployment.environment"));
    let blank_environment = Resource::builder_empty()
        .with_attributes([
            KeyValue::new("host.name", "test-host"),
            KeyValue::new("deployment.environment", "  "),
        ])
        .build();
    assert!(resource("storage-test", blank_environment).is_err());
}

#[test]
fn telemetry_resources_distinguish_instances_and_preserve_configured_metadata() {
    let base = Resource::builder_empty()
        .with_attributes([
            KeyValue::new("host.name", "host-a"),
            KeyValue::new("deployment.environment", "staging"),
            KeyValue::new(
                "service.instance.id",
                "shared-config-must-not-collapse-processes",
            ),
        ])
        .build();
    let first = resource("storage-test", base.clone()).unwrap();
    let second = resource("storage-test", base).unwrap();
    let value = |res: &Resource, name: &'static str| res.get(&Key::new(name)).unwrap().to_string();
    assert_eq!(value(&first, "host.name"), "host-a");
    assert_eq!(value(&first, "deployment.environment"), "staging");
    assert_eq!(value(&first, "service.name"), "storage-test");
    let first_id = value(&first, "service.instance.id");
    let second_id = value(&second, "service.instance.id");
    assert_ne!(first_id, second_id);
    assert!(uuid::Uuid::parse_str(&first_id).is_ok());
}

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

#[test]
fn archive_transfer_reports_actual_format_not_legacy_key_extension() {
    let attrs = file_attributes(
        "/download/archive/mods/42/main.zip",
        Some(10),
        Some("application/zstd"),
    );
    assert!(attrs
        .iter()
        .any(|a| a.key.as_str() == "file.extension" && a.value.to_string() == "zst"));
    assert!(attrs
        .iter()
        .any(|a| a.key.as_str() == "ow.transfer.format" && a.value.to_string() == "tar.zst"));
    assert!(!attrs
        .iter()
        .any(|a| a.key.as_str() == "file.extension" && a.value.to_string() == "zip"));
}

#[test]
fn logical_storage_identity_never_assumes_prepared_upload_is_a_mod() {
    assert!(logical_storage_attributes("prepared/archive/42").is_empty());
    let attrs = logical_storage_attributes("archive/mods/42/main.zip");
    assert!(attrs
        .iter()
        .any(|a| a.key.as_str() == "ow.owner.id" && a.value.to_string() == "42"));
    assert!(attrs
        .iter()
        .any(|a| a.key.as_str() == "ow.resource.id" && a.value.to_string() == "main"));
    assert!(!attrs.iter().any(|a| a.key.as_str() == "file.extension"));
}
