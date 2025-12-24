use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::HeaderValue,
    response::IntoResponse,
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::broadcast::{self, Sender};
use tower_http::cors::{Any, CorsLayer};

#[tokio::main]
async fn main() {
    let (tx, _) = broadcast::channel(100);
    let app = app(tx);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000")
        .await
        .unwrap();

    println!("🚀 Server running on http://127.0.0.1:3000");
    println!("📡 WebSocket endpoint: ws://127.0.0.1:3000/chat");

    axum::serve(listener, app).await.unwrap();
}

fn app(tx: Sender<String>) -> Router {
    let cors_layer = CorsLayer::permissive();

    Router::new()
        .route("/", get(|| async { "Chat Server Running" }))
        .route("/chat", get(chat_handler))
        .with_state(tx)
        .layer(cors_layer)
}

async fn chat_handler(State(tx): State<Sender<String>>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(|websocket| handle_websocket(tx, websocket))
}

async fn handle_websocket(tx: Sender<String>, websocket: WebSocket) {
    let (mut sender, mut receiver) = websocket.split();

    // Подписываемся на broadcast канал
    let mut rx = tx.subscribe();

    // Задача для отправки сообщений из broadcast канала в WebSocket
    let mut send_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if sender.send(Message::Text(msg.into())).await.is_err() {
                break;
            }
        }
    });

    // Задача для получения сообщений из WebSocket и отправки в broadcast
    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            match msg {
                Message::Text(content) => {
                    println!("📨 Message received: {}", content);
                    if tx.send(content.to_string()).is_err() {
                        break;
                    }
                }
                Message::Close(_) => {
                    println!("❌ Connection closed");
                    break;
                }
                _ => {}
            }
        }
    });

    // Ждём, пока одна из задач завершится
    tokio::select! {
        _ = (&mut send_task) => {
            recv_task.abort();
        }
        _ = (&mut recv_task) => {
            send_task.abort();
        }
    }
}