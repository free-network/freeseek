//! The window and freeseek's view logic, wherever that runs: callbacks become [`Command`]s,
//! [`Update`]s become properties. The desktop app's view logic runs in its process; the browser
//! build's in freeseekd, over a WebSocket.

use freeseek_types::ui::{self, Command, Update};
use slint::{ModelRc, SharedString, VecModel};

use crate::*;

fn list<T: Clone + 'static, U>(rows: Vec<U>, f: impl Fn(U) -> T) -> ModelRc<T> {
    ModelRc::new(VecModel::from(rows.into_iter().map(f).collect::<Vec<_>>()))
}

fn s(text: String) -> SharedString {
    text.into()
}

/// Sends every action of the window through `send`.
pub fn bind(ui: &AppWindow, send: impl Fn(Command) + Clone + 'static) {
    macro_rules! on {
        ($callback:ident, |$($arg:ident),*| $command:expr) => {{
            let send = send.clone();
            ui.$callback(move |$($arg),*| send($command));
        }};
    }
    on!(on_search, |q| Command::Search(q.into()));
    on!(on_search_filter, |kind, free| Command::SearchFilter { kind: kind.into(), free });
    on!(on_search_download, |row| Command::SearchDownload(row));
    on!(on_search_download_folder, |row| Command::SearchDownloadFolder(row));
    on!(on_search_browse, |row| Command::SearchBrowse(row));
    on!(on_search_link, |row| Command::SearchLink(row));
    on!(on_browse_link, |row| Command::BrowseLink(row));
    on!(on_link_close, | | Command::LinkClose);
    on!(on_browse_open, |row| Command::BrowseOpen(row));
    on!(on_browse_up, | | Command::BrowseUp);
    on!(on_browse_crumb, |depth| Command::BrowseCrumb(depth));
    on!(on_browse_more, | | Command::BrowseMore);
    on!(on_browse_download, |row| Command::BrowseDownload(row));
    on!(on_browse_download_here, | | Command::BrowseDownloadHere);
    on!(on_transfers_show, |filter| Command::TransfersShow(filter));
    on!(on_transfer_cancel, |row| Command::TransferCancel(row));
    on!(on_transfer_retry, |row| Command::TransferRetry(row));
    on!(on_transfers_clear, | | Command::TransfersClear);
    on!(on_user_browse, |row| Command::UserBrowse(row));
    on!(on_user_buddy, |row| Command::UserBuddy(row));
    on!(on_room_join, |name| Command::RoomJoin(name.into()));
    on!(on_room_say, |text| Command::RoomSay(text.into()));
    on!(on_share_add, |name, path, public| Command::ShareAdd { name: name.into(), path: path.into(), public });
    on!(on_share_remove, |row| Command::ShareRemove(row));
    on!(on_share_toggle, |row| Command::ShareToggle(row));
    on!(on_share_browse, |row| Command::ShareBrowse(row));
    on!(on_shares_rescan, | | Command::SharesRescan);
    let weak = ui.as_weak();
    ui.on_settings_save(move || {
        let Some(ui) = weak.upgrade() else { return };
        send(Command::SettingsSave(ui::Settings {
            nick: ui.get_nick().into(),
            download_dir: ui.get_download_dir().into(),
            slots: ui.get_slots(),
            freenet_url: ui.get_freenet_url().into(),
            theme: Some(ui.get_theme()),
            reprovide: ui.get_reprovide(),
        }))
    });
}

/// Shows `update`; on the UI thread.
pub fn apply(ui: &AppWindow, update: Update) {
    match update {
        Update::Status(text) => ui.set_status(s(text)),
        Update::Tab(tab) => ui.set_tab(tab),
        Update::Search { rows, counts, info } => {
            ui.set_search_rows(list(rows, |r| SearchItem {
                nick: s(r.nick),
                others: r.others,
                initials: s(r.initials),
                hue: r.hue,
                folder: s(r.folder),
                name: s(r.name),
                size: s(r.size),
                slots: r.slots,
                kind: s(r.kind),
                buddy: r.buddy,
            }));
            ui.set_search_counts(SearchCounts { all: counts.all, audio: counts.audio, video: counts.video, other: counts.other });
            ui.set_search_info(s(info));
        }
        Update::Browse(b) => {
            ui.set_browse_rows(list(b.rows, |r| BrowseItem { name: s(r.name), size: s(r.size), dir: r.dir, kind: s(r.kind) }));
            ui.set_browse_own(b.own);
            ui.set_browse_user(s(b.user));
            ui.set_browse_nick(s(b.nick));
            ui.set_browse_initials(s(b.initials));
            ui.set_browse_hue(b.hue);
            ui.set_browse_stats(s(b.stats));
            ui.set_browse_buddy(b.buddy);
            ui.set_browse_path(s(b.path));
            ui.set_browse_crumbs(list(b.crumbs, s));
            ui.set_browse_has_more(b.has_more);
        }
        Update::Transfers(t) => {
            ui.set_transfer_rows(list(t.rows, |r| TransferItem {
                upload: r.upload,
                nick: s(r.nick),
                name: s(r.name),
                kind: s(r.kind),
                progress: r.progress,
                amount: s(r.amount),
                speed: s(r.speed),
                left: s(r.left),
                state: s(r.state),
                tone: s(r.tone),
                note: s(r.note),
                can_cancel: r.can_cancel,
                can_retry: r.can_retry,
            }));
            ui.set_transfer_counts(TransferCounts { all: t.counts.all, down: t.counts.down, up: t.counts.up });
            ui.set_transfers_active(t.active);
            ui.set_down_speed(s(t.down_speed));
            ui.set_up_speed(s(t.up_speed));
            ui.set_uploads_info(s(t.uploads_info));
            ui.set_transfers_left(s(t.left));
            ui.set_transfers_amount(s(t.amount));
            ui.set_transfers_progress(t.progress);
        }
        Update::Users(rows) => ui.set_user_rows(list(rows, |r| UserItem { nick: s(r.nick), initials: s(r.initials), hue: r.hue, files: r.files, size: s(r.size), seen: s(r.seen), buddy: r.buddy })),
        Update::Room(name) => ui.set_room(s(name)),
        Update::RoomLines(lines) => ui.set_room_lines(list(lines, |l| RoomLine { time: s(l.time), nick: s(l.nick), initials: s(l.initials), hue: l.hue, text: s(l.text), mine: l.mine })),
        Update::Shares { rows, status } => {
            ui.set_share_rows(list(rows, |r| ShareItem { name: s(r.name), path: s(r.path), public: r.public }));
            ui.set_share_status(s(status));
        }
        Update::Link(link) => ui.set_link(s(link)),
        Update::Settings(c) => {
            ui.set_nick(s(c.nick));
            ui.set_download_dir(s(c.download_dir));
            ui.set_slots(c.slots);
            ui.set_freenet_url(s(c.freenet_url));
            ui.set_reprovide(c.reprovide);
            if let Some(theme) = c.theme {
                ui.set_theme(theme);
            }
        }
    }
}
