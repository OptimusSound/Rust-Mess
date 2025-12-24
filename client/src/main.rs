use dioxus::prelude::*;
use futures::{SinkExt, StreamExt};
use gloo_net::websocket::{futures::WebSocket, Message};

fn main() {
    launch(App);
}

#[component]
fn App() -> Element {
    rsx!(
        document::Stylesheet { href: asset!("/assets/main.css") }
        Home {}
    )
}

#[component]
fn Home() -> Element {
    let mut message_list = use_signal(|| vec![]);
    let mut message_content = use_signal(|| String::new());
    let mut name = use_signal(|| String::new());
    let mut has_name = use_signal(|| false);
    let mut connection_status = use_signal(|| String::from("disconnected"));
    let mut ws_sender = use_signal::<Option<futures::channel::mpsc::UnboundedSender<String>>>(|| None);

    // Подключение к чату
    use_effect(move || {
        if !has_name() {
            return;
        }

        spawn({
            async move {
                match WebSocket::open("ws://127.0.0.1:3000/chat") {
                    Ok(ws) => {
                        connection_status.set("connected".to_string());
                        let (mut sender, mut receiver) = ws.split();

                        // Создаём канал для отправки сообщений
                        let (tx, mut rx) = futures::channel::mpsc::unbounded();
                        ws_sender.set(Some(tx));

                        // Задача отправки
                        let mut send_task = {
                            async move {
                                while let Some(msg) = rx.next().await {
                                    let full_msg = format!("{}:{}", name(), msg);
                                    if sender.send(Message::Text(full_msg)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        };

                        // Задача получения
                        let mut recv_task = {
                            async move {
                                while let Some(Ok(msg)) = receiver.next().await {
                                    match msg {
                                        Message::Text(content) => {
                                            message_list.write().push(content.to_string());
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        };

                        // Запускаем обе задачи параллельно
                        futures::pin_mut!(send_task, recv_task);
                        futures::future::select(send_task, recv_task).await;
                        connection_status.set("disconnected".to_string());
                    }
                    Err(e) => {
                        connection_status.set(format!("Error: {:?}", e));
                    }
                }
            }
        });
    });

    let send_message = move |_| {
        let msg = message_content().trim().to_string();
        if msg.is_empty() {
            return;
        }

        if let Some(mut sender) = ws_sender() {
            let _ = sender.unbounded_send(msg);
            message_content.set(String::new());
        }
    };

    rsx!(
        if !has_name() {
            div { 
                style: "display: flex; justify-content: center; align-items: center; height: 100vh; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);",
                div { 
                    style: "background-color: white; padding: 40px; border-radius: 15px; box-shadow: 0 10px 30px rgba(0,0,0,0.3); text-align: center;",
                    h2 { 
                        style: "margin-bottom: 30px; color: #333;",
                        "Welcome to Chat"
                    }
                    input {
                        r#type: "text",
                        value: "{name}",
                        placeholder: "Enter Your Name ...",
                        oninput: move |e| name.set(e.value()),
                        style: "width: 100%; padding: 12px; margin-bottom: 15px; border: 2px solid #ddd; border-radius: 8px; font-size: 16px;"
                    }
                    button {
                        onclick: move |_| {
                            if !name().trim().is_empty() {
                                has_name.set(true);
                            }
                        },
                        style: "width: 100%; padding: 12px; background-color: #667eea; color: white; border: none; border-radius: 8px; font-size: 16px; cursor: pointer; font-weight: bold;",
                        "Join Chat"
                    }
                }
            }
        } else {
            div { 
                style: "display: flex; justify-content: center; align-items: center; height: 100vh; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);",
                div {
                    style: "width: 70%; height: 90vh; background-color: white; border-radius: 15px; box-shadow: 0 10px 30px rgba(0,0,0,0.3); display: flex; flex-direction: column;",
                    div { 
                        style: "padding: 15px; background-color: #667eea; color: white; border-radius: 15px 15px 0 0; font-weight: bold;",
                        "Chat - Status: {connection_status}"
                    }
                    div { 
                        style: "flex: 1; overflow-y: auto; padding: 15px; background-color: #f9f9f9; display: flex; flex-direction: column;",
                        {
                            message_list()
                                .iter()
                                .enumerate()
                                .map(|(idx, item)| {
                                    let username = item.split(':').next().unwrap_or("");
                                    let is_user = username == name();
                                    let bg_color = if is_user { "#667eea" } else { "#e0e0e0" };
                                    let text_color = if is_user { "white" } else { "black" };
                                    let align = if is_user { "flex-end" } else { "flex-start" };
                                    rsx! {
                                        div {
                                            key: "{idx}",
                                            style: format!("display: flex; justify-content: {}; margin-bottom: 10px;", align),
                                            p {
                                                style: format!("max-width: 70%; padding: 10px 15px; border-radius: 10px; background-color: {}; color: {}; margin: 0;", bg_color, text_color),
                                                "{item}"
                                            }
                                        }
                                    }
                                })
                        }
                    }
                    div { 
                        style: "display: flex; padding: 15px; background-color: white; border-top: 1px solid #ddd; border-radius: 0 0 15px 15px;",
                        input {
                            r#type: "text",
                            value: "{message_content}",
                            placeholder: "Enter message...",
                            oninput: move |e| message_content.set(e.value()),
                            style: "flex: 1; padding: 12px; border: 2px solid #ddd; border-radius: 8px; font-size: 16px; margin-right: 10px;"
                        }
                        button {
                            onclick: send_message,
                            style: "padding: 12px 30px; background-color: #667eea; color: white; border: none; border-radius: 8px; font-size: 16px; cursor: pointer; font-weight: bold;",
                            "Send"
                        }
                    }
                }
            }
        }
    )
}