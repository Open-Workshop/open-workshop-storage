use super::*;
use crate::distributor::dedup::hot_pack::{Builder, SourceRange};
use object_store::path::Path;
use sqlx::mysql::MySqlPoolOptions;

#[tokio::test]
async fn one_bucket_cannot_have_separate_budget_ids_even_with_different_prefixes(
) -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.starts_with("ow_dedup_") && name.ends_with("_test"));
    let pool = MySqlPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await?;
    let scope = format!("bucket-{}", uuid::Uuid::new_v4());
    let id_a = uuid::Uuid::new_v4();
    let id_b = uuid::Uuid::new_v4();
    let (a, b) = tokio::join!(
        Ledger::open_scoped(pool.clone(), id_a, "prefix-a", &scope, 10),
        Ledger::open_scoped(pool.clone(), id_b, "prefix-b", &scope, 10)
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let winner = if a.is_ok() { id_a } else { id_b };
    let loser = if a.is_ok() { id_b } else { id_a };
    let leaked: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_hot_cache_control WHERE cache_id=?")
            .bind(loser.as_bytes().as_slice())
            .fetch_one(&pool)
            .await?;
    assert_eq!(leaked, 0, "failed claim must roll back its control row");
    assert!(matches!(
        Ledger::open_scoped(
            pool.clone(),
            winner,
            if a.is_ok() { "prefix-a" } else { "prefix-b" },
            "another-bucket",
            10
        )
        .await,
        Err(LedgerError::InvalidConfiguration)
    ));
    sqlx::query("DELETE FROM ow_hot_cache_control WHERE cache_id=?")
        .bind(winner.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn reservations_remain_bounded_across_concurrency_restarts_and_deletion() -> anyhow::Result<()>
{
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.starts_with("ow_dedup_") && name.ends_with("_test"));
    let pool = MySqlPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await?;
    let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(actual.as_deref() == Some(name.as_str()));
    let id = uuid::Uuid::new_v4();
    let a = Ledger::open(pool.clone(), id, "http://127.0.0.1:3900/bucket-a/cache", 10).await?;
    let b = Ledger::open(pool.clone(), id, "http://127.0.0.1:3900/bucket-a/cache", 10).await?;
    let mut lease = a.acquire_writer().await?;
    lease.assert_held().await?;
    assert!(matches!(b.acquire_writer().await, Err(LedgerError::Busy)));
    // Simulate losing the session lock while the old handle is still alive.
    let released: i64 = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
        .bind(&lease.lock_name)
        .fetch_one(&mut *lease.connection)
        .await?;
    assert_eq!(released, 1);
    let next = b.acquire_writer().await?;
    assert!(matches!(
        lease.assert_held().await,
        Err(LedgerError::LostLease)
    ));
    drop(lease);
    next.release().await?;
    assert!(matches!(
        Ledger::open(pool.clone(), id, "http://127.0.0.1:3900/bucket-b/cache", 10).await,
        Err(LedgerError::InvalidConfiguration)
    ));
    let prefix = Path::from("cache");
    let one = NewPackKey::allocate(&prefix);
    let two = NewPackKey::allocate(&prefix);
    let (first, second) = tokio::join!(a.reserve(&one, 6), b.reserve(&two, 6));
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let (winner, loser) = if first.is_ok() {
        (&one, &two)
    } else {
        (&two, &one)
    };
    a.reserve(winner, 6).await?;
    let pending = a.recovery_batch(1).await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, winner.id());
    assert_eq!(&pending[0].object_key, winner.path());
    assert_eq!(pending[0].bytes, 6);
    assert_eq!(pending[0].state, RecoveryState::Pending);
    assert_eq!(a.usage().await?, vec![("pending".to_owned(), 6, 1)]);
    assert!(a.recovery_ready(3600, 10).await?.is_empty());
    assert!(matches!(
        a.reserve(winner, 5).await,
        Err(LedgerError::Conflict)
    ));
    let mut builder = Builder::new(10, 1)?;
    builder.add(
        SourceRange {
            object_key: "cold/pack".into(),
            offset: 10,
            length: 6,
        },
        b"123456",
    )?;
    let pack = builder.seal()?;
    let mut corrupt = pack.clone();
    corrupt.entries[0].sha256 = [0; 32];
    assert!(matches!(
        a.publish(winner.id(), &corrupt).await,
        Err(LedgerError::CorruptMetadata)
    ));
    assert_eq!(a.recovery_batch(1).await?[0].state, RecoveryState::Pending);
    assert!(a.publish(winner.id(), &pack).await?);
    assert_eq!(a.usage().await?, vec![("live".to_owned(), 6, 1)]);
    assert!(a.publish(winner.id(), &pack).await?);
    let index = a.load_index(1, 1).await?;
    let restored = index.get(&pack.entries[0].source).unwrap();
    assert_eq!(restored.pack_key, *winner.path());
    assert_eq!(restored.entry.length, 6);
    let mut altered = pack.clone();
    altered.entries[0].source.object_key = "cold/another".into();
    assert!(matches!(
        a.publish(winner.id(), &altered).await,
        Err(LedgerError::Conflict)
    ));
    assert!(!a.release_after_delete(winner.id()).await?);
    assert!(a.mark_deleting(winner.id()).await?);
    assert_eq!(a.usage().await?, vec![("deleting".to_owned(), 6, 1)]);
    assert!(a.mark_deleting(winner.id()).await?);
    assert_eq!(a.recovery_ready(3600, 10).await?[0].id, winner.id());
    assert!(a.load_index(1, 1).await?.is_empty());
    assert!(matches!(
        b.reserve(loser, 6).await,
        Err(LedgerError::Capacity)
    ));
    let restarted =
        Ledger::open(pool.clone(), id, "http://127.0.0.1:3900/bucket-a/cache", 10).await?;
    assert_eq!(
        restarted.recovery_batch(1).await?[0].state,
        RecoveryState::Deleting
    );
    assert!(matches!(
        restarted.reserve(loser, 6).await,
        Err(LedgerError::Capacity)
    ));
    assert!(restarted.release_after_delete(winner.id()).await?);
    restarted.reserve(loser, 6).await?;
    let smaller = Ledger::open(pool.clone(), id, "http://127.0.0.1:3900/bucket-a/cache", 4).await?;
    assert!(matches!(
        a.reserve(&NewPackKey::allocate(&prefix), 1).await,
        Err(LedgerError::InvalidConfiguration)
    ));
    assert!(matches!(
        smaller.reserve(&NewPackKey::allocate(&prefix), 1).await,
        Err(LedgerError::Capacity)
    ));
    assert!(smaller.release_after_delete(loser.id()).await?);
    sqlx::query("DELETE FROM ow_hot_cache_control WHERE cache_id=?")
        .bind(id.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn eviction_withdraws_least_recently_used_pack_before_freeing_capacity() -> anyhow::Result<()>
{
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.starts_with("ow_dedup_") && name.ends_with("_test"));
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await?;
    let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(actual.as_deref() == Some(name.as_str()));
    let cache_id = uuid::Uuid::new_v4();
    let ledger = Ledger::open(pool.clone(), cache_id, &format!("local/{cache_id}"), 12).await?;
    let prefix = Path::from("hot");
    let first = NewPackKey::allocate(&prefix);
    let second = NewPackKey::allocate(&prefix);
    let mut a = Builder::new(4, 1)?;
    a.add(
        SourceRange {
            object_key: "cold/a".into(),
            offset: 0,
            length: 4,
        },
        b"aaaa",
    )?;
    let mut b = Builder::new(4, 1)?;
    b.add(
        SourceRange {
            object_key: "cold/b".into(),
            offset: 0,
            length: 4,
        },
        b"bbbb",
    )?;
    ledger.reserve(&first, 4).await?;
    ledger.reserve(&second, 4).await?;
    ledger.publish(first.id(), &a.seal()?).await?;
    ledger.publish(second.id(), &b.seal()?).await?;
    sqlx::query("UPDATE ow_hot_cache_packs SET accessed_at='2020-01-01 00:00:00' WHERE cache_id=?")
        .bind(cache_id.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    ledger.record_hits(&[(first.id(), 1)]).await?;
    let evicted = ledger.claim_lru().await?.unwrap();
    assert_eq!(evicted.id, second.id());
    assert_eq!(evicted.state, RecoveryState::Deleting);
    let index = ledger.load_index(1, 10).await?;
    assert!(index.range("cold/a", 0, 4).is_some());
    assert!(index.range("cold/b", 0, 4).is_none());
    let new = NewPackKey::allocate(&prefix);
    assert!(matches!(
        ledger.reserve(&new, 5).await,
        Err(LedgerError::Capacity)
    ));
    assert!(ledger.release_after_delete(second.id()).await?);
    ledger.reserve(&new, 5).await?;
    assert!(ledger.release_after_delete(new.id()).await?);
    assert!(ledger.mark_deleting(first.id()).await?);
    assert!(ledger.release_after_delete(first.id()).await?);
    sqlx::query("DELETE FROM ow_hot_cache_control WHERE cache_id=?")
        .bind(cache_id.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn republishing_a_chunk_survives_deletion_of_its_old_pack() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.starts_with("ow_dedup_") && name.ends_with("_test"));
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await?;
    let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(actual.as_deref() == Some(name.as_str()));
    let cache_id = uuid::Uuid::new_v4();
    let ledger = Ledger::open(pool.clone(), cache_id, &format!("local/{cache_id}"), 8).await?;
    let prefix = Path::from("hot");
    let old = NewPackKey::allocate(&prefix);
    let new = NewPackKey::allocate(&prefix);
    let mut builder = Builder::new(4, 1)?;
    builder.add(
        SourceRange {
            object_key: "cold/a".into(),
            offset: 0,
            length: 4,
        },
        b"data",
    )?;
    let pack = builder.seal()?;
    ledger.reserve(&old, 4).await?;
    assert!(ledger.publish(old.id(), &pack).await?);
    let live = ledger.load_index(1, 1).await?;
    assert!(ledger.mark_deleting(old.id()).await?);
    let retired = ledger.pack_sources(old.id(), 1).await?;
    assert_eq!(retired, vec![pack.entries[0].source.clone()]);
    ledger.reserve(&new, 4).await?;
    assert!(ledger.publish(new.id(), &pack).await?);
    live.publish(new.id(), new.path().clone(), &pack)?;
    live.remove_pack(old.id(), &retired);
    assert!(ledger.pack_sources(old.id(), 1).await?.is_empty());
    assert_eq!(live.get(&pack.entries[0].source).unwrap().pack_id, new.id());
    assert!(ledger.release_after_delete(old.id()).await?);
    let index = ledger.load_index(1, 1).await?;
    assert_eq!(
        index.get(&pack.entries[0].source).unwrap().pack_key,
        *new.path()
    );
    assert!(ledger.mark_deleting(new.id()).await?);
    assert!(ledger.release_after_delete(new.id()).await?);
    sqlx::query("DELETE FROM ow_hot_cache_control WHERE cache_id=?")
        .bind(cache_id.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    Ok(())
}
