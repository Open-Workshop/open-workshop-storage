use super::disposition;

#[test]
fn build_name_uses_the_delivered_format_once() {
    for suffix in [
        "zip", "7z", "rar", "tar", "tar.gz", "tgz", "tar.xz", "txz", "tar.zst", "tzst", "TAR.ZST",
    ] {
        assert_eq!(
            disposition(&format!("mod.1.2.{suffix}"), false),
            "attachment; filename=\"mod.1.2.tar.zst\""
        );
    }
    assert_eq!(
        disposition("mod.1.2.JAR", true),
        "attachment; filename=\"mod.1.2.jar\""
    );
    assert!(disposition("Мой мод.zip", false).contains("filename*=UTF-8''%D0%9C%D0%BE%D0%B9%20"));
    assert!(disposition(&format!("{}.zip", "я".repeat(90)), false).contains("filename*="));
}

#[test]
fn invalid_metadata_cannot_inject_a_path_or_header() {
    for name in [
        "../bad.zip",
        "dir\\bad.zip",
        "header\r\nbad",
        "name\u{202e}exe.zip",
        "",
    ] {
        assert_eq!(
            disposition(name, false),
            "attachment; filename=\"download.tar.zst\""
        );
    }
}
