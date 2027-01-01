use super::*;
use crate::loader::dedup::zip_fixture as fixture;

fn check(bytes: &[u8], max_bytes: u64) -> Result<u64, ArchiveError> {
    use std::io::Write;
    let mut file = tempfile::tempfile()?;
    file.write_all(bytes)?;
    jar_size(
        &file,
        ArchiveLimits {
            max_entries: 8,
            max_file_bytes: max_bytes,
            max_unpacked_bytes: max_bytes,
            max_lzma_dictionary_bytes: 64 * 1024 * 1024,
        },
        |_, _| {},
    )
}

#[test]
fn jar_checks_uncompressed_limits_and_every_entry() {
    let jar = fixture::zip_files(&[
        ("META-INF/", b""),
        ("a.class", b"1234"),
        ("b.class", b"abc"),
    ]);
    assert_eq!(check(&jar, 7).ok(), Some(7));
    assert!(matches!(check(&jar, 6), Err(ArchiveError::Limit)));
    assert!(check(&jar[..jar.len() - 8], 7).is_err());
    assert!(check(b"invalid", 1024).is_err());
    assert!(check(&fixture::zip_files(&[("../wrong", b"1")]), 1024).is_err());
    assert!(check(&fixture::entries(&[("link", b"a", 0o120777)], false), 1024).is_err());
}
