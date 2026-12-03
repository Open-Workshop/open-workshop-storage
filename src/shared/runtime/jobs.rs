use super::*;

impl AppState {
    async fn local_clients(&self, job_id: &str) -> Vec<WsClientHandle> {
        let lock = self.job_state.lock().await;
        lock.get(job_id)
            .map(|state| state.clients.clone())
            .unwrap_or_default()
    }

    async fn close_local_clients(&self, job_id: &str) -> Vec<WsClientHandle> {
        let mut lock = self.job_state.lock().await;
        lock.get_mut(job_id)
            .map(|state| {
                let clients = state.clients.clone();
                state.clients.clear();
                clients
            })
            .unwrap_or_default()
    }

    async fn remove_local_job(&self, job_id: &str) -> Vec<WsClientHandle> {
        let mut lock = self.job_state.lock().await;
        let clients = lock
            .remove(job_id)
            .map(|state| state.clients)
            .unwrap_or_default();
        drop(lock);
        self.job_meta.lock().await.remove(job_id);
        clients
    }

    async fn local_job_state_snapshot(&self, job_id: &str) -> JobState {
        self.job_state
            .lock()
            .await
            .get(job_id)
            .cloned()
            .unwrap_or_else(new_job_state)
    }

    pub async fn local_job_ids(&self) -> Vec<String> {
        let lock = self.job_state.lock().await;
        let mut ids = lock.keys().cloned().collect::<Vec<_>>();
        ids.sort();
        ids
    }

    pub async fn read_job_state(&self, job_id: &str) -> Option<JobState> {
        if let Some(redis) = &self.redis_backend {
            if let Some(mut remote_state) = redis.read_job_state(job_id).await {
                remote_state.clients = self.local_clients(job_id).await;
                let mut lock = self.job_state.lock().await;
                lock.insert(job_id.to_string(), remote_state.clone());
                return Some(remote_state);
            }
        }

        self.job_state.lock().await.get(job_id).cloned()
    }

    pub async fn save_job_state(&self, job_id: &str, state: Option<JobState>) -> JobState {
        let current = match state {
            Some(state) => state,
            None => self
                .job_state
                .lock()
                .await
                .get(job_id)
                .cloned()
                .unwrap_or_else(new_job_state),
        };
        let mut lock = self.job_state.lock().await;
        lock.insert(job_id.to_string(), current.clone());
        drop(lock);
        if let Some(redis) = &self.redis_backend {
            redis.write_job_state(job_id, &current).await;
        }
        current
    }

    pub async fn list_job_ids(&self) -> Vec<String> {
        if let Some(redis) = &self.redis_backend {
            if let Some(job_ids) = redis.list_job_ids().await {
                return job_ids;
            }
        }
        self.local_job_ids().await
    }

    pub async fn read_meta(&self, job_id: &str) -> Option<Value> {
        if let Some(redis) = &self.redis_backend {
            if let Some(remote_meta) = redis.read_meta(job_id).await {
                self.job_meta
                    .lock()
                    .await
                    .insert(job_id.to_string(), remote_meta.clone());
                return Some(remote_meta);
            }
        }
        self.job_meta.lock().await.get(job_id).cloned()
    }

    pub async fn write_meta(&self, job_id: &str, data: Value) {
        self.job_meta
            .lock()
            .await
            .insert(job_id.to_string(), data.clone());
        if let Some(redis) = &self.redis_backend {
            redis.write_meta(job_id, &data).await;
        }
    }

    pub async fn build_state_event(
        &self,
        job_id: &str,
        event: &str,
        extra: Option<Map<String, Value>>,
    ) -> Value {
        let mut lock = self.job_state.lock().await;
        let state = lock.entry(job_id.to_string()).or_insert_with(new_job_state);
        state_event_payload(event, state, extra)
    }

    async fn deliver_local_message(&self, job_id: &str, message: &Value) {
        let clients = self.local_clients(job_id).await;
        if clients.is_empty() {
            return;
        }

        let mut dead_ids = Vec::new();
        for client in clients {
            if client
                .sender
                .send(Message::Text(message.to_string().into()))
                .is_err()
            {
                dead_ids.push(client.id);
            }
        }
        if dead_ids.is_empty() {
            return;
        }

        let mut lock = self.job_state.lock().await;
        if let Some(state) = lock.get_mut(job_id) {
            state
                .clients
                .retain(|client| !dead_ids.contains(&client.id));
        }
    }

    pub async fn broadcast(&self, job_id: &str, message: Value) {
        self.deliver_local_message(job_id, &message).await;
        if let Some(redis) = &self.redis_backend {
            let state = self.local_job_state_snapshot(job_id).await;
            redis.publish_event(job_id, &state, &message).await;
        }
    }

    pub async fn close_clients(&self, job_id: &str) {
        let clients = self.close_local_clients(job_id).await;
        for client in clients {
            let _ = client.sender.send(Message::Close(None));
        }
        if let Some(redis) = &self.redis_backend {
            redis.publish_close_clients(job_id).await;
        }
    }

    pub async fn set_state(&self, job_id: &str, updates: Map<String, Value>) {
        let _ = self.read_job_state(job_id).await;
        let snapshot = {
            let mut lock = self.job_state.lock().await;
            let state = lock.entry(job_id.to_string()).or_insert_with(new_job_state);
            if let Some(started) = updates.get("started").and_then(Value::as_bool) {
                state.started = started;
            }
            if let Some(status) = updates.get("status").and_then(Value::as_str) {
                state.status = status.to_string();
            }
            if let Some(stage) = updates.get("stage").and_then(Value::as_str) {
                state.stage = stage.to_string();
            }
            if let Some(bytes) = updates.get("bytes").and_then(Value::as_u64) {
                state.bytes = bytes;
            }
            if let Some(total) = updates.get("total") {
                state.total = total.as_u64();
            }
            if let Some(percent) = updates.get("percent") {
                state.percent = percent.as_u64();
            }
            if let Some(error) = updates.get("error") {
                state.error = error.as_str().map(|value| value.to_string());
            }
            state.last_activity = unix_time_seconds();
            state.clone()
        };
        let _ = self.save_job_state(job_id, Some(snapshot)).await;
    }

    pub async fn set_stage(&self, job_id: &str, stage: &str) {
        let _ = self.read_job_state(job_id).await;
        let (snapshot, payload) = {
            let mut lock = self.job_state.lock().await;
            let state = lock.entry(job_id.to_string()).or_insert_with(new_job_state);
            state.stage = stage.to_string();
            state.percent = None;
            state.last_activity = unix_time_seconds();
            let payload = state_event_payload("stage", state, None);
            (state.clone(), payload)
        };
        let _ = self.save_job_state(job_id, Some(snapshot)).await;
        self.broadcast(job_id, payload).await;
    }

    pub async fn delete_job_and_dir(&self, job_id: &str) {
        self.close_clients(job_id).await;
        let _ = self.remove_local_job(job_id).await;
        if let Some(redis) = &self.redis_backend {
            redis.delete_job(job_id).await;
            redis.publish_delete(job_id).await;
        }
        if let Ok(job_dir) = self.job_dir(job_id) {
            if job_dir.exists() {
                let _ = tokio::fs::remove_dir_all(job_dir).await;
            }
        }
    }

    pub async fn job_error_cleanup(&self, job_id: &str, reason: &str) {
        tracing::info!(job_id, reason, "job error cleanup");
        self.delete_job_and_dir(job_id).await;
    }

    pub async fn start_job_event_listener(self: &Arc<Self>) {
        let mut listener_state = self.listener_state.lock().await;
        listener_state.users += 1;

        let Some(redis) = self.redis_backend.clone() else {
            return;
        };

        if let Some(task) = listener_state.task.as_ref() {
            if !task.is_finished() {
                return;
            }
        }

        let state = Arc::clone(self);
        let callback: RedisEventCallback = Arc::new(move |payload: Value| {
            let state = Arc::clone(&state);
            async move {
                state.handle_remote_event(payload).await;
            }
            .boxed()
        });

        listener_state.task = Some(tokio::spawn(async move {
            redis.listen(callback).await;
        }));
    }

    pub async fn stop_job_event_listener(self: &Arc<Self>) {
        let task = {
            let mut listener_state = self.listener_state.lock().await;
            if listener_state.users > 0 {
                listener_state.users -= 1;
            }
            if listener_state.users == 0 {
                listener_state.task.take()
            } else {
                None
            }
        };

        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }

    async fn handle_remote_event(self: Arc<Self>, payload: Value) {
        let Some(redis) = &self.redis_backend else {
            return;
        };
        if payload.get("origin_id").and_then(Value::as_str) == Some(redis.instance_id()) {
            return;
        }

        let Some(job_id) = payload
            .get("job_id")
            .and_then(Value::as_str)
            .map(|value| value.to_string())
        else {
            return;
        };

        let Some(kind) = payload.get("kind").and_then(Value::as_str) else {
            return;
        };

        match kind {
            "event" => {
                if let Some(state) = payload.get("state").and_then(Value::as_object) {
                    if let Ok(mut remote_state) =
                        serde_json::from_value::<JobState>(Value::Object(state.clone()))
                    {
                        remote_state.clients = self.local_clients(&job_id).await;
                        let mut lock = self.job_state.lock().await;
                        lock.insert(job_id.clone(), remote_state);
                    }
                }
                if let Some(message) = payload.get("message") {
                    if message.is_object() {
                        self.deliver_local_message(&job_id, message).await;
                    }
                }
            }
            "close_clients" => {
                let clients = self.close_local_clients(&job_id).await;
                for client in clients {
                    let _ = client.sender.send(Message::Close(None));
                }
            }
            "delete" => {
                let clients = self.remove_local_job(&job_id).await;
                for client in clients {
                    let _ = client.sender.send(Message::Close(None));
                }
            }
            _ => {}
        }
    }
}
