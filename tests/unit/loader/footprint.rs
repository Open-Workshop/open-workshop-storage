use super::*;
use crate::shared::dedup_format::{
    encode_archive_manifest, ArchiveFile, ArchiveManifest, ChunkId, ChunkRef, FileManifest,
    MANIFEST_VERSION,
};

fn manifest(chunks: &[u8]) -> Result<Vec<u8>> {
    let file = ArchiveFile {
        content: FileManifest {
            path: "data".into(),
            plain_size: chunks.len() as u64,
            chunks: chunks
                .iter()
                .map(|n| ChunkRef {
                    id: ChunkId([*n; 32]),
                    plain_size: 1,
                })
                .collect(),
        },
        unix_mode: 0o100644,
        mtime: [2026, 1, 1, 0, 0, 0],
        source_metrics: None,
    };
    Ok(encode_archive_manifest(
        &ArchiveManifest {
            version: MANIFEST_VERSION,
            chunker: "fastcdc-2020".into(),
            parameters: [32768, 131072, 524288],
            compression: "zstd-independent-frames".into(),
            new_chunks_compression_level: Some(1),
            files: vec![file],
            directories: vec![],
            directory_metadata: vec![],
            symlinks: vec![],
        },
        MAX_MANIFEST_BYTES,
    )?)
}

#[test]
fn one_reference_per_manifest_and_no_partial_results() -> Result<()> {
    let blob = manifest(&[1, 2, 1])?;
    assert_eq!(manifest_ids(&blob, 2)?, vec![[1; 32], [2; 32]]);
    assert!(manifest_ids(&blob, 1).is_err());
    assert!(manifest_ids(b"truncated", 1).is_err());
    assert!(valid_key("archive/mods/1/main.zip"));
    assert!(valid_key("jar/mods/2/builds/abc"));
    for key in [
        "resource/mods/1/icon",
        "prepared/archive/1",
        "archive/mods/../secret",
        "jar/mods/",
    ] {
        assert!(!valid_key(key));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires OW_DEDUP_TEST_DATABASE_URL for an isolated MySQL database"]
async fn exact_union_both_directions_and_whole_files() -> Result<()> {
    use sqlx::Connection;
    for n in [2, 65] {
        let mut conn =
            MySqlConnection::connect(&std::env::var("OW_DEDUP_TEST_DATABASE_URL")?).await?;
        let db: String = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&mut conn)
            .await?;
        ensure!(db.starts_with("ow_dedup_") && db.ends_with("_test"));
        // Shadow the four input tables on this connection only.
        for schema in [
            "ow_dedup_archives(object_key VARBINARY(512) PRIMARY KEY,manifest BLOB,distinct_chunks BIGINT UNSIGNED)",
            "ow_dedup_chunks(digest BINARY(32) PRIMARY KEY,stored_bytes INT UNSIGNED,reference_count BIGINT UNSIGNED)",
            "ow_dedup_files(object_key VARBINARY(512) PRIMARY KEY,version_id INT)",
            "ow_dedup_file_versions(id INT,sha256 BINARY(32),size_bytes BIGINT UNSIGNED,state VARCHAR(16))",
        ] {
            sqlx::query(&format!("CREATE TEMPORARY TABLE {schema}")).execute(&mut conn).await?;
        }
        let mut keys = Vec::new();
        // 1 shared between mods and prepared file, 2 shared within a mod,
        // 3 only in the excluded archive, 4 pending collection.
        for i in 0..=n {
            let (key, chunks) = if i == n {
                ("prepared/archive/pending".to_string(), vec![1, 3, 3])
            } else {
                let key = format!("archive/mods/{}/builds/{i}", i % 2);
                keys.push(key.clone());
                (key, vec![1, 2, 2])
            };
            sqlx::query("INSERT INTO ow_dedup_archives VALUES(?,?,2)")
                .bind(key.as_bytes())
                .bind(manifest(&chunks)?)
                .execute(&mut conn)
                .await?;
        }
        for (id, bytes, refs) in [(1u8, 7, n + 1), (2, 7, n), (3, 30, 1), (4, 50, 0)] {
            sqlx::query("INSERT INTO ow_dedup_chunks VALUES(?,?,?)")
                .bind(vec![id; 32])
                .bind(bytes)
                .bind(refs)
                .execute(&mut conn)
                .await?;
        }
        for i in 1..=3 {
            let key = format!("jar/mods/2/builds/{i}");
            sqlx::query("INSERT INTO ow_dedup_files VALUES(?,?)")
                .bind(key.as_bytes())
                .bind(i)
                .execute(&mut conn)
                .await?;
            sqlx::query("INSERT INTO ow_dedup_file_versions VALUES(?,?,10,'live')")
                .bind(i)
                .bind(vec![if i == 3 { 2u8 } else { 1 }; 32])
                .execute(&mut conn)
                .await?;
            keys.push(key);
        }
        let selected = keys.iter().map(String::as_str).collect::<Vec<_>>();
        assert_eq!(measure_on(&mut conn, &selected).await?, 34);
    }
    Ok(())
}
