use super::*;

pub async fn run_cleanup(state: &Arc<AppState>) {
    let now = now_unix_seconds() as f64;
    let cleanup_threshold = state.config.job_ttl_seconds;

    let active_job_ids = state.list_job_ids().await;
    let local_job_ids = state.local_job_ids().await;
    let job_ids = active_job_ids
        .into_iter()
        .chain(local_job_ids)
        .collect::<std::collections::BTreeSet<_>>();
    let mut jobs_to_remove = Vec::new();
    for job_id in &job_ids {
        let Some(job_state) = state.read_job_state(job_id).await else {
            continue;
        };
        if now - job_state.last_activity >= cleanup_threshold as f64 {
            jobs_to_remove.push(job_id.clone());
        }
    }

    for job_id in jobs_to_remove {
        state.delete_job_and_dir(&job_id).await;
        tracing::info!(job_id, "cleanup removed inactive job");
    }

    let temp_dir = state.temp_dir.clone();
    let read_dir = match std::fs::read_dir(&temp_dir) {
        Ok(entries) => entries,
        Err(_) => return,
    };
    for entry in read_dir.flatten() {
        let job_path = entry.path();
        if !job_path.is_dir() {
            continue;
        }
        let Some(job_folder) = entry.file_name().to_str().map(|value| value.to_string()) else {
            continue;
        };
        if job_ids.contains(&job_folder) {
            continue;
        }
        match entry.metadata().and_then(|meta| meta.modified()) {
            Ok(modified) => {
                let modified_secs = modified
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64();
                if now - modified_secs >= cleanup_threshold as f64 {
                    let _ = tokio::task::spawn_blocking(move || std::fs::remove_dir_all(job_path))
                        .await;
                    tracing::info!(job_id = %job_folder, "cleanup removed old dir");
                }
            }
            Err(_) => {
                tracing::warn!(job_id = %job_folder, "failed to check/cleanup old dir");
            }
        }
    }
}

pub async fn cleanup_loop(state: Arc<AppState>) {
    let cleanup_interval = Duration::from_secs(state.config.cleanup_interval_seconds.max(1));
    loop {
        sleep(cleanup_interval).await;
        run_cleanup(&state).await;
    }
}
