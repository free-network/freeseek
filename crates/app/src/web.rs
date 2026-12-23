//! The browser build: the window, with freeseekd's view logic behind a WebSocket (`/ws` on the
//! page's own host). The password is asked for first; a connection that drops comes back with it.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use freeseek_types::ui::{Command, ToDaemon, ToWindow};
use slint::ComponentHandle;
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;
use web_sys::{CloseEvent, MessageEvent, WebSocket};

use crate::{AppWindow, glue};

#[derive(Default)]
struct Client {
    socket: Option<WebSocket>,
    password: String,
    /// The daemon took the password on this connection.
    welcomed: bool,
    /// Counts connections: a callback of an older one does nothing.
    generation: u32,
}

fn url() -> Result<String, JsValue> {
    let location = web_sys::window().ok_or("no window")?.location();
    let scheme = if location.protocol()? == "https:" { "wss" } else { "ws" };
    Ok(format!("{scheme}://{}/ws", location.host()?))
}

fn send(socket: &WebSocket, message: &ToDaemon) {
    match serde_json::to_string(message) {
        Ok(text) => {
            if let Err(e) = socket.send_with_str(&text) {
                tracing::warn!(error = ?e, "sending to freeseekd failed");
            }
        }
        Err(e) => tracing::error!(error = %e, "a message that doesn't serialize"),
    }
}

fn connect(client: Rc<RefCell<Client>>, ui: slint::Weak<AppWindow>) {
    let generation = {
        let mut c = client.borrow_mut();
        c.generation += 1;
        c.welcomed = false;
        c.generation
    };
    let current = move |c: &Client| c.generation == generation;
    let socket = match url().and_then(|url| WebSocket::new(&url)) {
        Ok(socket) => socket,
        Err(e) => {
            if let Some(ui) = ui.upgrade() {
                ui.set_unlocking(false);
                ui.set_lock_error(format!("Can't open a connection to freeseekd: {e:?}").into());
            }
            return;
        }
    };
    {
        let (client, socket_) = (client.clone(), socket.clone());
        let on_open = Closure::<dyn FnMut()>::new(move || send(&socket_, &ToDaemon::Login { password: client.borrow().password.clone() }));
        socket.set_onopen(Some(on_open.as_ref().unchecked_ref()));
        on_open.forget();
    }
    {
        let (client, ui) = (client.clone(), ui.clone());
        let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
            if !current(&client.borrow()) {
                return;
            }
            let Some(text) = event.data().as_string() else { return };
            let Some(ui) = ui.upgrade() else { return };
            match serde_json::from_str::<ToWindow>(&text) {
                Ok(ToWindow::Welcome) => {
                    client.borrow_mut().welcomed = true;
                    ui.set_unlocking(false);
                    ui.set_lock_error("".into());
                    ui.set_locked(false);
                }
                Ok(ToWindow::Denied) => {
                    ui.set_unlocking(false);
                    ui.set_locked(true);
                    ui.set_lock_error("That's not the password.".into());
                }
                Ok(ToWindow::Update(update)) => glue::apply(&ui, update),
                Err(e) => tracing::warn!(error = %e, "a message from freeseekd that doesn't parse"),
            }
        });
        socket.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
        on_message.forget();
    }
    {
        let (client, ui) = (client.clone(), ui.clone());
        let on_close = Closure::<dyn FnMut(CloseEvent)>::new(move |_: CloseEvent| {
            if !current(&client.borrow()) {
                return;
            }
            let was_in = std::mem::take(&mut client.borrow_mut().welcomed);
            client.borrow_mut().socket = None;
            let Some(window) = ui.upgrade() else { return };
            if was_in {
                // Dropped after logging in: try again with the same password.
                window.set_status("Lost freeseekd; reconnecting…".into());
                let (client, ui) = (client.clone(), ui.clone());
                slint::Timer::single_shot(Duration::from_secs(2), move || connect(client, ui));
            } else if window.get_lock_error().is_empty() {
                window.set_unlocking(false);
                window.set_lock_error("Can't reach freeseekd.".into());
            }
        });
        socket.set_onclose(Some(on_close.as_ref().unchecked_ref()));
        on_close.forget();
    }
    client.borrow_mut().socket = Some(socket);
}

#[wasm_bindgen(start)]
pub fn main() -> Result<(), JsValue> {
    console_error_panic_hook::set_once();
    let ui = AppWindow::new().map_err(|e| e.to_string())?;
    ui.set_locked(true);
    ui.set_status("Not connected".into());
    let client = Rc::new(RefCell::new(Client::default()));

    let c = client.clone();
    glue::bind(&ui, move |command: Command| match &c.borrow().socket {
        Some(socket) => send(socket, &ToDaemon::Command(command)),
        None => tracing::warn!(?command, "not connected to freeseekd"),
    });
    let (c, weak) = (client.clone(), ui.as_weak());
    ui.on_unlock(move |password| {
        if let Some(ui) = weak.upgrade() {
            ui.set_unlocking(true);
            ui.set_lock_error("".into());
        }
        if let Some(old) = c.borrow_mut().socket.take() {
            let _ = old.close();
        }
        c.borrow_mut().password = password.into();
        connect(c.clone(), weak.clone());
    });
    // The window fills the page (left alone, it takes its preferred size), and follows it.
    let fill = {
        let weak = ui.as_weak();
        move || {
            let (Some(page), Some(ui)) = (web_sys::window(), weak.upgrade()) else { return };
            let (w, h) = (page.inner_width().ok().and_then(|v| v.as_f64()), page.inner_height().ok().and_then(|v| v.as_f64()));
            if let (Some(w), Some(h)) = (w, h) {
                ui.window().set_size(slint::LogicalSize::new(w as f32, h as f32));
            }
        }
    };
    fill();
    let on_resize = Closure::<dyn FnMut()>::new(fill);
    web_sys::window().ok_or("no window")?.set_onresize(Some(on_resize.as_ref().unchecked_ref()));
    on_resize.forget();
    ui.run().map_err(|e| e.to_string())?;
    Ok(())
}
