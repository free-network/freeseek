//! freeseek's window. Its view logic (`freeseek_core::view`) runs on a tokio runtime beside the
//! UI thread; [`glue`] turns the window's callbacks into commands and the view's updates into
//! properties. Desktops start here from `main.rs`; Android from [`android_main`]. The browser
//! build (wasm) shares the window and the glue, with the view logic in freeseekd.

mod glue;
#[cfg(not(target_arch = "wasm32"))]
mod services;
#[cfg(target_arch = "wasm32")]
mod web;

#[cfg(not(target_arch = "wasm32"))]
pub use services::NodeSource;

slint::include_modules!();

#[cfg(not(target_arch = "wasm32"))]
pub use desktop::*;

#[cfg(not(target_arch = "wasm32"))]
mod desktop {
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use anyhow::Result;
    use freeseek_core::index::Root;
    use freeseek_core::view::{Host, View};
    use freeseek_types::ui;
    use slint::ComponentHandle;

    use crate::services::{self, NodeSource, Services};
    use crate::{AppWindow, glue};

    /// The desktop keeps settings in settings.json and shares in the index directly.
    struct Desktop(Arc<Services>);

    impl Host for Desktop {
        fn settings(&self) -> ui::Settings {
            let c = self.0.config();
            ui::Settings { nick: c.nick, download_dir: c.download_dir.display().to_string(), slots: c.slots as i32, freenet_url: c.freenet_url, theme: Some(c.theme as i32), reprovide: c.reprovide }
        }

        fn save_settings(&self, s: ui::Settings) -> Result<String> {
            let mut config = self.0.config.lock().expect("lock");
            let restart = config.slots != s.slots.max(1) as usize || config.freenet_url != s.freenet_url;
            config.nick = s.nick.trim().chars().take(freeseek_types::directory::MAX_NICK).collect();
            config.download_dir = s.download_dir.into();
            config.slots = s.slots.max(1) as usize;
            config.freenet_url = s.freenet_url;
            config.reprovide = s.reprovide;
            self.0.set_reprovide(s.reprovide);
            if let Some(theme) = s.theme {
                config.theme = [services::Theme::System, services::Theme::Light, services::Theme::Dark][theme.clamp(0, 2) as usize];
            }
            self.0.set_nick(&config.nick);
            config.save()?;
            Ok(if restart { "Saved. Upload slots and the Freenet node take effect when freeseek starts again.".into() } else { "Saved.".into() })
        }

        fn download_dir(&self) -> PathBuf {
            self.0.config().download_dir
        }

        fn save_buddies(&self, buddies: &HashSet<String>) -> Result<()> {
            let mut config = self.0.config.lock().expect("lock");
            config.buddies = buddies.iter().cloned().collect();
            config.save()
        }

        fn add_share(&self, name: &str, path: &Path, public: bool) -> Result<i64> {
            Ok(self.0.index.add_root(name, path, public)?.id)
        }

        fn remove_share(&self, root: &Root) -> Result<()> {
            Ok(self.0.index.remove_root(root.id)?)
        }

        fn set_share_public(&self, root: &Root, public: bool) -> Result<()> {
            Ok(self.0.index.set_public(root.id, public)?)
        }
    }

    /// Runs freeseek until its window closes. `data`: where its state lives, if not the platform's
    /// usual place.
    pub fn run(node: NodeSource, data: Option<std::path::PathBuf>) -> anyhow::Result<()> {
        let running = start(node, data)?;
        running.ui.run()?;
        Ok(())
    }

    /// freeseek, started but not yet shown: its window, and the runtime behind it (dropping it stops
    /// everything). For running the window under another event loop, as the UI tests do.
    pub struct Running {
        pub ui: AppWindow,
        _rt: tokio::runtime::Runtime,
    }

    /// Sets freeseek up: services, the window and its wiring, and starts the background work.
    pub fn start(node: NodeSource, data: Option<std::path::PathBuf>) -> anyhow::Result<Running> {
        if let Some(data) = data {
            services::set_data_dir(data);
        }
        let rt = tokio::runtime::Runtime::new()?;
        let svc = Services::new()?;
        let ui = AppWindow::new()?;
        let view = View::start(svc.service(), Arc::new(Desktop(svc.clone())), rt.handle().clone());
        let v = view.clone();
        glue::bind(&ui, move |command| v.handle(command));
        // The view's updates, onto the UI thread; a window that fell behind starts from the latest.
        let (v, weak) = (view.clone(), ui.as_weak());
        rt.spawn(async move {
            loop {
                let (latest, mut updates) = v.subscribe();
                let _ = weak.upgrade_in_event_loop(move |ui| latest.into_iter().for_each(|u| glue::apply(&ui, u)));
                loop {
                    match updates.recv().await {
                        Ok(update) => drop(weak.upgrade_in_event_loop(move |ui| glue::apply(&ui, update))),
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => break,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    }
                }
            }
        });
        view.rescan(None); // pick up what changed while we were away
        rt.spawn(async move {
            if let Err(e) = svc.run(node).await {
                view.status(format!("freeseek stopped: {e:#}"));
            }
        });
        Ok(Running { ui, _rt: rt })
    }

    /// Android: the activity (`MainActivity`, a NativeActivity) has started `NodeService`, which runs
    /// rtc-node in its own process; we talk to it on loopback like any client.
    #[cfg(target_os = "android")]
    #[unsafe(no_mangle)]
    fn android_main(app: slint::android::AndroidApp) {
        let data = app.internal_data_path();
        // Nothing reads stdout on Android: the log goes beside the app's state.
        if let Some(log) = data.as_ref().and_then(|d| std::fs::OpenOptions::new().create(true).append(true).open(d.join("freeseek.log")).ok()) {
            let _ = tracing_subscriber::fmt().with_ansi(false).with_env_filter("info").with_writer(std::sync::Mutex::new(log)).try_init();
        }
        if let Err(e) = slint::android::init(app) {
            tracing::error!(error = %e, "starting Slint failed");
            return;
        }
        if let Err(e) = run(NodeSource::Url(services::ANDROID_NODE_URL.into()), data) {
            tracing::error!(error = %e, "freeseek stopped");
        }
    }
}
