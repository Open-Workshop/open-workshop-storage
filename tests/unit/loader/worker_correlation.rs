use super::*;

fn test_job(operation: &str, id: &str, source: &str) -> Job {
    Job {
        id: id.into(),
        operation: operation.into(),
        object_key: "test".into(),
        source: source.into(),
        status: "running".into(),
        abandoned: false,
        attempts: 1,
        error: None,
        attributes: serde_json::json!({}),
    }
}

fn attribute(attributes: &[KeyValue], name: &str) -> String {
    attributes
        .iter()
        .find(|kv| kv.key.as_str() == name)
        .unwrap()
        .value
        .to_string()
}

#[test]
fn promotion_retains_upload_and_its_own_queue_id() {
    let upload = "ca220d44-64d0-4f7f-a674-9dc5cf6fe181";
    let promotion = "4cc90173-7451-4b7f-8fd6-ecdf738ee952";
    for (operation, prefix) in [("move_archive", "archive"), ("move_file", "file")] {
        let job = test_job(operation, promotion, &format!("prepared/{prefix}/{upload}"));
        let attributes = job_attributes(&job);
        assert_eq!(attribute(&attributes, "ow.storage.job.id"), upload);
        assert_eq!(attribute(&attributes, "ow.storage.queue_job.id"), promotion);
    }
    let original = job_attributes(&test_job("ingest", upload, ".ow-incoming/example"));
    assert_eq!(attribute(&original, "ow.storage.job.id"), upload);
    assert_eq!(attribute(&original, "ow.storage.queue_job.id"), upload);
    let malformed = job_attributes(&test_job(
        "move_file",
        promotion,
        "prepared/file/not-a-uuid",
    ));
    assert_eq!(attribute(&malformed, "ow.storage.job.id"), promotion);
}

#[test]
fn logical_owner_and_resource_are_attached_only_when_the_destination_identifies_them() {
    let mut job = test_job("move_archive", "job", "prepared/archive/upload");
    job.object_key = "archive/mods/42/main.zip".into();
    let attributes = job_attributes(&job);
    assert_eq!(attribute(&attributes, "ow.storage.type"), "archive");
    assert_eq!(attribute(&attributes, "ow.owner.type"), "mod");
    assert_eq!(attribute(&attributes, "ow.owner.id"), "42");
    assert_eq!(attribute(&attributes, "ow.resource.id"), "main");

    job.object_key = "resource/mods/42/9.webp".into();
    let attributes = job_attributes(&job);
    assert_eq!(attribute(&attributes, "ow.owner.id"), "42");
    assert_eq!(attribute(&attributes, "ow.resource.id"), "9");

    job.object_key = "prepared/archive/42".into();
    assert!(!job_attributes(&job)
        .iter()
        .any(|a| a.key.as_str() == "ow.owner.id"));
}

#[test]
fn prepared_upload_uses_only_its_matching_intended_target() {
    let id = uuid::Uuid::new_v4();
    let mut job = test_job("ingest", &id.to_string(), ".ow-incoming/upload");
    job.object_key = format!("prepared/archive/{id}");
    job.attributes = serde_json::json!({"upload":{"job_id":id.simple().to_string(),"mod_id":42,"target_path":format!("mods/42/builds/{}",id.simple())}});
    let attributes = job_attributes(&job);
    assert_eq!(attribute(&attributes, "ow.owner.id"), "42");
    assert_eq!(
        attribute(&attributes, "ow.resource.id"),
        id.simple().to_string()
    );
    assert_eq!(
        attribute(&attributes, "ow.storage.identity.source"),
        "upload_target"
    );

    job.operation = "put_file".into();
    job.object_key = format!("prepared/file/{id}");
    job.attributes = serde_json::json!({"upload":{
        "job_id":id.to_string(), "storage_type":"resource", "target_path":"mods/42/9.webp"
    }});
    let attributes = job_attributes(&job);
    assert_eq!(attribute(&attributes, "ow.owner.id"), "42");
    assert_eq!(attribute(&attributes, "ow.resource.id"), "9");
    job.attributes["upload"]["job_id"] = uuid::Uuid::new_v4().to_string().into();
    assert!(!job_attributes(&job)
        .iter()
        .any(|a| a.key.as_str() == "ow.owner.id"));
}
