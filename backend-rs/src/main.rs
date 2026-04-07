mod processing;

use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use futures_util::{FutureExt, SinkExt, StreamExt};
use processing::{process_frame, Effect};
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::mpsc;
use tower_http::cors::{Any, CorsLayer};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([axum::http::Method::GET, axum::http::Method::POST])
        .allow_headers(Any);

    let app = Router::new()
        .route("/", get(health))
        .route("/ws", get(ws_upgrade))
        .layer(cors);

    let addr = "0.0.0.0:8081";
    tracing::info!("Rust video backend listening on http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn health() -> impl IntoResponse {
    Json(json!({"status": "ok", "backend": "rust"}))
}

async fn ws_upgrade(ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(handle_ws)
}

struct ConnectionConfig {
    effect: Effect,
    delay_ms: u64,
}

async fn handle_ws(socket: WebSocket) {
    tracing::info!("WebSocket connected");

    let (ws_sender, mut ws_receiver) = socket.split();
    let ws_sender = Arc::new(Mutex::new(ws_sender));

    let config = Arc::new(Mutex::new(ConnectionConfig {
        effect: Effect::Edge,
        delay_ms: 0,
    }));

    // Metrics
    let frames_in = Arc::new(AtomicU64::new(0));
    let frames_out = Arc::new(AtomicU64::new(0));
    let frames_dropped = Arc::new(AtomicU64::new(0));
    let total_process_us = Arc::new(AtomicU64::new(0));
    let process_count = Arc::new(AtomicU64::new(0));

    // Bounded channel: capacity 2 for backpressure
    // Frame payload: (frame_seq_bytes, jpeg_bytes)
    let (tx, mut rx) = mpsc::channel::<(Vec<u8>, Vec<u8>)>(2);

    // --- Processor task ---
    let proc_sender = Arc::clone(&ws_sender);
    let proc_config = Arc::clone(&config);
    let proc_frames_out = Arc::clone(&frames_out);
    let proc_total_us = Arc::clone(&total_process_us);
    let proc_count = Arc::clone(&process_count);

    let processor = tokio::spawn(async move {
        while let Some((frame_seq, jpeg_bytes)) = rx.recv().await {
            let (effect, delay) = {
                let cfg = proc_config.lock().unwrap();
                (cfg.effect, cfg.delay_ms)
            };

            if delay > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            }

            let t0 = Instant::now();
            let result = tokio::task::spawn_blocking(move || {
                process_frame(&jpeg_bytes, effect)
            })
            .await;

            let proc_us = t0.elapsed().as_micros() as u64;
            proc_total_us.fetch_add(proc_us, Ordering::Relaxed);
            proc_count.fetch_add(1, Ordering::Relaxed);

            let processed = match result {
                Ok(Ok(data)) => data,
                Ok(Err(e)) => {
                    tracing::error!("Frame processing error: {e}");
                    continue;
                }
                Err(e) => {
                    tracing::error!("Task join error: {e}");
                    continue;
                }
            };

            let mut response = Vec::with_capacity(8 + processed.len());
            response.extend_from_slice(&frame_seq);
            response.extend_from_slice(&processed);

            let mut sender = proc_sender.lock().unwrap();
            if sender
                .send(Message::Binary(response.into()))
                .now_or_never()
                .is_some()
            {
                proc_frames_out.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    // --- Metrics task ---
    let metrics_sender = Arc::clone(&ws_sender);
    let m_in = Arc::clone(&frames_in);
    let m_out = Arc::clone(&frames_out);
    let m_dropped = Arc::clone(&frames_dropped);
    let m_total_us = Arc::clone(&total_process_us);
    let m_count = Arc::clone(&process_count);

    let metrics_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            interval.tick().await;

            let fin = m_in.swap(0, Ordering::Relaxed);
            let fout = m_out.swap(0, Ordering::Relaxed);
            let dropped = m_dropped.load(Ordering::Relaxed);
            let t_us = m_total_us.swap(0, Ordering::Relaxed);
            let cnt = m_count.swap(0, Ordering::Relaxed);

            let avg_ms = if cnt > 0 {
                (t_us as f64 / cnt as f64) / 1000.0
            } else {
                0.0
            };

            let metrics = json!({
                "type": "metrics",
                "fps_in": fin,
                "fps_out": fout,
                "queue_depth": 0,
                "dropped": dropped,
                "avg_process_ms": (avg_ms * 100.0).round() / 100.0,
            });

            let msg = Message::Text(metrics.to_string().into());
            let mut sender = metrics_sender.lock().unwrap();
            let _ = sender.send(msg).now_or_never();
        }
    });

    // --- Receiver loop ---
    while let Some(Ok(msg)) = ws_receiver.next().await {
        match msg {
            Message::Binary(data) => {
                let data = data.to_vec();
                if data.len() < 8 {
                    continue;
                }

                frames_in.fetch_add(1, Ordering::Relaxed);

                let frame_seq = data[..8].to_vec();
                let jpeg_bytes = data[8..].to_vec();

                // Backpressure: try_send drops frame if channel full
                if tx.try_send((frame_seq, jpeg_bytes)).is_err() {
                    frames_dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
            Message::Text(text) => {
                if let Ok(data) = serde_json::from_str::<serde_json::Value>(&text) {
                    if data.get("type").and_then(|v| v.as_str()) == Some("config") {
                        let mut cfg = config.lock().unwrap();
                        if let Some(effect) = data.get("effect").and_then(|v| v.as_str()) {
                            cfg.effect = Effect::from_str(effect);
                        }
                        if let Some(delay) = data.get("delay_ms").and_then(|v| v.as_u64()) {
                            cfg.delay_ms = delay;
                        }
                        tracing::info!(
                            "Config updated: effect={:?}, delay_ms={}",
                            cfg.effect,
                            cfg.delay_ms
                        );
                    }
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    tracing::info!("WebSocket disconnected");
    drop(tx);
    metrics_task.abort();
    let _ = processor.await;
}
