use super::*;

#[tokio::test]
async fn only_unreferenced_guarded_packs_are_counted() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: isolated MySQL not configured");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    let options: sqlx::mysql::MySqlConnectOptions = url.parse()?;
    anyhow::ensure!(
        name.ends_with("_test")
            && options.get_database() == Some(name.as_str())
            && matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1"),
        "dedicated local MySQL required"
    );
    let queue = super::super::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let baseline = guarded_orphans(&pool).await?;
    let mut ids = Vec::new();
    for (size, refs, guarded) in [(10u64, 0u64, true), (20, 1, true), (30, 0, false)] {
        let id = uuid::Uuid::new_v4();
        let digest = uuid::Uuid::new_v4();
        let mut bytes = vec![0u8; 32];
        bytes[..16].copy_from_slice(digest.as_bytes());
        sqlx::query("INSERT INTO ow_dedup_packs(id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'committed',?,1,?)")
            .bind(id.as_bytes().to_vec()).bind(format!("packs/{id}").into_bytes()).bind(size).bind(vec![0u8;32]).execute(&pool).await?;
        sqlx::query("INSERT INTO ow_dedup_chunks(digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) VALUES (?,1,?,0,1,?)")
            .bind(bytes).bind(id.as_bytes().to_vec()).bind(refs).execute(&pool).await?;
        if guarded {
            sqlx::query("INSERT INTO ow_dedup_late_put_guards(pack_id) VALUES (?)")
                .bind(id.as_bytes().to_vec())
                .execute(&pool)
                .await?;
        }
        ids.push(id);
    }
    assert_eq!(
        guarded_orphans(&pool).await?,
        (baseline.0 + 1, baseline.1 + 10)
    );
    sqlx::query("UPDATE ow_dedup_chunks SET reference_count=0 WHERE pack_id=?")
        .bind(ids[1].as_bytes().to_vec())
        .execute(&pool)
        .await?;
    assert_eq!(
        guarded_orphans(&pool).await?,
        (baseline.0 + 2, baseline.1 + 30)
    );
    for id in ids {
        sqlx::query("DELETE FROM ow_dedup_late_put_guards WHERE pack_id=?")
            .bind(id.as_bytes().to_vec())
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM ow_dedup_chunks WHERE pack_id=?")
            .bind(id.as_bytes().to_vec())
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM ow_dedup_packs WHERE id=?")
            .bind(id.as_bytes().to_vec())
            .execute(&pool)
            .await?;
    }
    Ok(())
}
