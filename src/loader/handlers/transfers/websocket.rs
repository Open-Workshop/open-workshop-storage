use super::*;

pub async fn transfer_ws(
    Extension(state): Extension<Arc<AppState>>,
    Query(query): Query<TransferStartQuery>,
    AxumPath(path): AxumPath<TransferWsPath>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let Some(token) = query.token else {
        return error_response(StatusCode::UNAUTHORIZED, "Token not found");
    };
    let Some(payload) = auth::decode_transfer_jwt(&state.config, &token, "storage") else {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    };
    if payload.get("job_id").and_then(|value| value.as_str()) != Some(path.job_id.as_str()) {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    }

    let job_id = path.job_id.clone();
    ws.on_upgrade(move |socket| async move {
        transfer_ws_connection(state, job_id, socket).await;
    })
}

async fn transfer_ws_connection(state: Arc<AppState>, job_id: String, websocket: WebSocket) {
    let (mut sender, mut receiver) = websocket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
    let client_id = next_client_id();

    let snapshot = {
        let mut lock = state.job_state.lock().await;
        let state_entry = lock.entry(job_id.clone()).or_insert_with(new_job_state);
        let sender_clone = tx.clone();
        state_entry.clients.push(WsClientHandle {
            id: client_id,
            sender: sender_clone,
        });
        state_event_payload("progress", state_entry, None)
    };

    let send_task = tokio::spawn(async move {
        while let Some(message) = rx.recv().await {
            if sender.send(message.clone()).await.is_err() {
                break;
            }
            if matches!(message, Message::Close(_)) {
                break;
            }
        }
    });

    let _ = tx.send(Message::Text(snapshot.to_string().into()));

    while let Some(message) = receiver.next().await {
        match message {
            Ok(Message::Close(_)) => break,
            Ok(_) => {}
            Err(_) => break,
        }
    }

    send_task.abort();

    let mut lock = state.job_state.lock().await;
    if let Some(job_state) = lock.get_mut(&job_id) {
        job_state.clients.retain(|client| client.id != client_id);
        if job_state.clients.is_empty() && !job_state.started {
            lock.remove(&job_id);
        }
    }
}
