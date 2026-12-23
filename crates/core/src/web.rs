//! freeseekd's web UI: the window built for the browser (`crates/app`, wasm; `scripts/web.sh`
//! puts it in `crates/app/web/dist`), served from the binary, and a WebSocket that carries the
//! window's commands and the view's updates (`freeseek_types::ui`, JSON) after a password.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{StatusCode, Uri, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use freeseek_types::ui::{ToDaemon, ToWindow};
use sha2::{Digest, Sha256};
use tokio::sync::broadcast::error::RecvError;

use crate::view::View;

/// In release builds the files are in the binary; debug builds read them from the folder.
#[derive(rust_embed::Embed)]
#[folder = "../app/web/dist"]
#[allow_missing = true]
struct Bundle;

/// Whether this binary carries the web UI (a build without `scripts/web.sh` first doesn't).
pub fn bundled() -> bool {
    Bundle::get("index.html").is_some()
}

const NOT_BUILT: &str = "<!doctype html><title>freeseekd</title><p>This freeseekd was built without its web UI: run <code>scripts/web.sh</code>, then build it again.</p>";

struct Web {
    view: Arc<View>,
    password: [u8; 32],
}

/// Serves until the listener fails.
pub async fn serve(listener: tokio::net::TcpListener, password: &str, view: Arc<View>) -> anyhow::Result<()> {
    let web = Arc::new(Web { view, password: Sha256::digest(password).into() });
    let app = Router::new().route("/ws", get(socket)).fallback(asset).with_state(web);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn asset(uri: Uri) -> Response {
    let path = match uri.path().trim_start_matches('/') {
        "" => "index.html",
        path => path,
    };
    match Bundle::get(path) {
        Some(file) => ([(header::CONTENT_TYPE, file.metadata.mimetype().to_owned())], file.data).into_response(),
        None if path == "index.html" => Html(NOT_BUILT).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn socket(ws: WebSocketUpgrade, State(web): State<Arc<Web>>) -> Response {
    ws.on_upgrade(move |socket| async move {
        if let Err(e) = session(socket, web).await {
            tracing::debug!(error = %e, "a web session ended");
        }
    })
}

async fn send(socket: &mut WebSocket, message: &ToWindow) -> anyhow::Result<()> {
    socket.send(Message::Text(serde_json::to_string(message)?.into())).await?;
    Ok(())
}

/// Equal SHA-256 digests, compared in constant time.
fn same(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn session(mut socket: WebSocket, web: Arc<Web>) -> anyhow::Result<()> {
    // The password first, within a few seconds.
    let first = tokio::time::timeout(Duration::from_secs(10), socket.recv()).await;
    let login = match first {
        Ok(Some(Ok(Message::Text(text)))) => serde_json::from_str::<ToDaemon>(&text).ok(),
        _ => None,
    };
    let given = match login {
        Some(ToDaemon::Login { password }) => Sha256::digest(password).into(),
        _ => [0; 32],
    };
    if !same(&given, &web.password) {
        tracing::warn!("a web login with the wrong password");
        tokio::time::sleep(Duration::from_secs(1)).await; // guessing is slow
        send(&mut socket, &ToWindow::Denied).await?;
        return Ok(());
    }
    send(&mut socket, &ToWindow::Welcome).await?;
    tracing::info!("a web window connected");
    loop {
        let (latest, mut updates) = web.view.subscribe();
        for update in latest {
            send(&mut socket, &ToWindow::Update(update)).await?;
        }
        loop {
            tokio::select! {
                update = updates.recv() => match update {
                    Ok(update) => send(&mut socket, &ToWindow::Update(update)).await?,
                    Err(RecvError::Lagged(_)) => break, // start again from the latest
                    Err(RecvError::Closed) => return Ok(()),
                },
                incoming = socket.recv() => match incoming {
                    Some(Ok(Message::Text(text))) => match serde_json::from_str::<ToDaemon>(&text) {
                        Ok(ToDaemon::Command(command)) => {
                            let view = web.view.clone();
                            tokio::task::spawn_blocking(move || view.handle(command)); // some write the TOML
                        }
                        Ok(ToDaemon::Login { .. }) => {}
                        Err(e) => tracing::warn!(error = %e, "a web command that doesn't parse"),
                    },
                    Some(Ok(Message::Close(_))) | None => return Ok(()),
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e.into()),
                },
            }
        }
    }
}
