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
