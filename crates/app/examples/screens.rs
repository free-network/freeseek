//! Renders every page of the window, with demo data, to PNGs: `scripts/screenshots.sh` runs it
//! (see `.agents/skills/screenshot-verify`). OUT is the folder, THEME 1 light or 2 dark, W the width.
use freeseek::*;
use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use std::rc::Rc;

fn s(x: &str) -> SharedString { x.into() }
fn m<T: Clone + 'static>(v: Vec<T>) -> ModelRc<T> { ModelRc::new(VecModel::from(v)) }

fn main() {
    let ui = AppWindow::new().unwrap();
    let theme: i32 = std::env::var("THEME").ok().and_then(|t| t.parse().ok()).unwrap_or(2);
    let w: u32 = std::env::var("W").ok().and_then(|t| t.parse().ok()).unwrap_or(1280);
    ui.set_theme(theme);
    ui.set_status(s("Online as 12D3KooWQx7… · Freenet: connected, 38 users"));
    let si = |nick: &str, folder: &str, name: &str, size: &str, slots: i32, kind: &str, buddy: bool, hue: i32| SearchItem { nick: s(nick), others: if hue == 0 { 2 } else { 0 }, initials: s(&nick[..2].to_uppercase()), hue, folder: s(folder), name: s(name), size: s(size), slots, kind: s(kind), buddy };
    ui.set_search_rows(m(vec![
        si("mira", "Music/Lumen Tide/Night Shapes (2024)", "01 Night Shapes.flac", "38.2 MiB", 3, "audio", true, 0),
        si("mira", "Music/Lumen Tide/Night Shapes (2024)", "02 Night Shapes (Reprise).flac", "41.7 MiB", 3, "audio", true, 0),
        si("okapi", "Recordings/2025/Harbour Hall", "Night Shapes — live set.flac", "612 MiB", 0, "audio", false, 1),
        si("tessel", "Video/Music videos", "Night Shapes (official video).mkv", "1.4 GiB", 1, "video", false, 2),
        si("mira", "Music/Lumen Tide/Night Shapes (2024)", "night-shapes-liner-notes.pdf", "2.3 MiB", 3, "doc", true, 0),
    ]));
    ui.set_search_counts(SearchCounts { all: 5, audio: 3, video: 1, other: 1 });
    ui.set_search_info(s("5 files from 3 people"));
    ui.set_browse_nick(s("mira")); ui.set_browse_initials(s("MI")); ui.set_browse_buddy(true);
    ui.set_browse_stats(s("1248 files · 9.3 GiB shared · seen just now"));
    ui.set_browse_path(s("Music/Lumen Tide"));
    ui.set_browse_crumbs(m(vec![s("Shares"), s("Music"), s("Lumen Tide")]));
    let bi = |name: &str, size: &str, dir: bool, kind: &str| BrowseItem { name: s(name), size: s(size), dir, kind: s(kind) };
    ui.set_browse_rows(m(vec![bi("Artwork", "", true, "folder"), bi("Stems", "", true, "folder"), bi("01 Night Shapes.flac", "38.2 MiB", false, "audio"), bi("02 Glasshouse.flac", "46.9 MiB", false, "audio"), bi("cover.jpg", "1.2 MiB", false, "image"), bi("notes.pdf", "2.3 MiB", false, "doc")]));
    ui.set_browse_has_more(true);
    let ti = |upload: bool, nick: &str, name: &str, kind: &str, p: f32, amount: &str, speed: &str, left: &str, state: &str, tone: &str, cancel: bool, retry: bool| TransferItem { upload, nick: s(nick), name: s(name), kind: s(kind), progress: p, amount: s(amount), speed: s(speed), left: s(left), state: s(state), tone: s(tone), note: s(if tone == "failed" { "the connection broke off; retry resumes it" } else { "" }), can_cancel: cancel, can_retry: retry };
    ui.set_transfer_rows(m(vec![
        ti(false, "mira", "01 Night Shapes.flac", "audio", 1.0, "100% of 38.2 MiB", "", "", "done", "done", false, false),
        ti(false, "mira", "04 Undertow.flac", "audio", 0.72, "72% of 44.0 MiB", "2.4 MiB/s", "0:05", "transferring", "active", true, false),
        ti(false, "tessel", "Night Shapes (official video).mkv", "video", 0.38, "38% of 1.4 GiB", "3.1 MiB/s", "4:52", "transferring", "active", true, false),
        ti(false, "okapi", "Night Shapes — live set.flac", "audio", 0.0, "0% of 612 MiB", "", "", "queued #2", "wait", true, false),
        ti(false, "juno", "07 Low Tide.flac", "audio", 0.41, "41% of 39.5 MiB", "", "", "failed", "failed", false, true),
        ti(true, "okapi", "field-guide-to-mosses.epub", "doc", 0.86, "86% of 14.8 MiB", "1.1 MiB/s", "0:02", "transferring", "active", true, false),
    ]));
    ui.set_transfer_counts(TransferCounts { all: 6, down: 5, up: 1 });
    ui.set_transfers_active(3); ui.set_down_speed(s("5.5 MiB/s")); ui.set_up_speed(s("1.1 MiB/s")); ui.set_uploads_info(s("1 uploading"));
    ui.set_transfers_left(s("4:52")); ui.set_transfers_amount(s("595 MiB of 2.0 GiB")); ui.set_transfers_progress(0.29);
    let ui_ = |nick: &str, files: i32, size: &str, seen: &str, buddy: bool, hue: i32| UserItem { nick: s(nick), initials: s(&nick[..2].to_uppercase()), hue, files, size: s(size), seen: s(seen), buddy };
    ui.set_user_rows(m(vec![ui_("mira", 1248, "9.3 GiB", "just now", true, 0), ui_("okapi", 30211, "410 GiB", "3 min ago", false, 1), ui_("tessel", 872, "61 GiB", "1 h ago", false, 2), ui_("juno", 15, "120 MiB", "2 h ago", false, 3)]));
    ui.set_room(s("lobby"));
    let rl = |nick: &str, hue: i32, time: &str, text: &str, mine: bool| RoomLine { time: s(time), nick: s(nick), initials: s(&nick[..2].to_uppercase()), hue, text: s(text), mine };
    ui.set_room_lines(m(vec![rl("okapi", 1, "10:41", "anyone have the Harbour Hall set in lossless?", false), rl("mira", 0, "10:42", "yes, under Recordings / 2025. slots are open", false), rl("alice", 3, "10:43", "grabbing it now, thanks!", true), rl("tessel", 2, "10:45", "the video is up too if you want it", false)]));
    ui.set_share_rows(m(vec![ShareItem { name: s("Music"), path: s("/home/alice/Music"), public: true }, ShareItem { name: s("Books"), path: s("/home/alice/Documents/Books"), public: false }]));
    ui.set_share_status(s("2 431 files, 18.2 GiB shared"));
    ui.set_nick(s("alice")); ui.set_download_dir(s("/home/alice/Downloads/freeseek")); ui.set_freenet_url(s("ws://127.0.0.1:7509"));
    ui.set_link(s("freeseek:bafyb4iazqtzkuzfgr3gg5lvrqso6q7nixfqxkus65v4ez5hhpcjpbxot3y?name=Night+Shapes+%282024%29&size=402653184&type=folder"));
    ui.window().set_size(slint::PhysicalSize::new(w, 800));
    ui.show().unwrap();
    let step = Rc::new(std::cell::Cell::new(0));
    let weak = ui.as_weak();
    let timer = slint::Timer::default();
    timer.start(slint::TimerMode::Repeated, std::time::Duration::from_millis(400), move || {
        let ui = weak.upgrade().unwrap();
        let i = step.get();
        if i > 0 {
            let shot = ui.window().take_snapshot().unwrap();
            let name = ["search", "browse", "transfers", "users", "rooms", "shares", "settings"][i as usize - 1];
            let file = std::fs::File::create(std::path::Path::new(&std::env::var("OUT").unwrap()).join(format!("{name}.png"))).unwrap();
            let mut png = png::Encoder::new(std::io::BufWriter::new(file), shot.width(), shot.height());
            png.set_color(png::ColorType::Rgba);
            png.set_depth(png::BitDepth::Eight);
            png.write_header().unwrap().write_image_data(shot.as_bytes()).unwrap();
        }
        if i == 7 { slint::quit_event_loop().unwrap(); return; }
        ui.set_tab(i);
        step.set(i + 1);
    });
    slint::run_event_loop().unwrap();
}
