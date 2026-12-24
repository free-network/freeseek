//! What the window and freeseek's view logic say to each other: [`Command`]s from the window,
//! [`Update`]s to it. In the desktop app both stay in the process; a browser on `freeseekd` gets
//! them as JSON over a WebSocket. Rows are ready to show (sizes formatted, kinds picked).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchItem {
    pub nick: String,
    /// How many more people have the same file.
    pub others: i32,
    pub initials: String,
    pub hue: i32,
    pub folder: String,
    pub name: String,
    pub size: String,
    pub slots: i32,
    pub kind: String,
    pub buddy: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchCounts {
    pub all: i32,
    pub audio: i32,
    pub video: i32,
    pub other: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BrowseItem {
    pub name: String,
    pub size: String,
    pub dir: bool,
    pub kind: String,
}

/// The user being browsed, and where in their shares.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Browse {
    /// These are our own shares: nothing to download.
    pub own: bool,
    /// "nick (peer id)"; empty: browsing nobody.
    pub user: String,
    pub nick: String,
    pub initials: String,
    pub hue: i32,
    pub stats: String,
    pub buddy: bool,
    pub path: String,
    pub crumbs: Vec<String>,
    pub rows: Vec<BrowseItem>,
    pub has_more: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TransferItem {
    pub upload: bool,
    pub nick: String,
    pub name: String,
    pub kind: String,
    pub progress: f32,
    pub amount: String,
    pub speed: String,
    pub left: String,
    pub state: String,
    pub tone: String,
    pub note: String,
    pub can_cancel: bool,
    pub can_retry: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TransferCounts {
    pub all: i32,
    pub down: i32,
    pub up: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Transfers {
    pub rows: Vec<TransferItem>,
    pub counts: TransferCounts,
    /// Downloads not yet finished.
    pub active: i32,
    pub down_speed: String,
    pub up_speed: String,
    pub uploads_info: String,
    pub left: String,
    pub amount: String,
    pub progress: f32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UserItem {
    pub nick: String,
    pub initials: String,
    pub hue: i32,
    pub files: i32,
    pub size: String,
    pub seen: String,
    pub buddy: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ShareItem {
    pub name: String,
    pub path: String,
    pub public: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RoomLine {
    pub time: String,
    pub nick: String,
    pub initials: String,
    pub hue: i32,
    pub text: String,
    pub mine: bool,
}

/// The Settings page.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Settings {
    pub nick: String,
    pub download_dir: String,
    pub slots: i32,
    pub freenet_url: String,
    /// 0 follow the system, 1 light, 2 dark; None: the window keeps its own (the daemon stores
    /// none).
    pub theme: Option<i32>,
    /// Pass on what we download.
    pub reprovide: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Update {
    Status(String),
    /// Show this page (0 Search, 1 Browse, 2 Transfers, 3 Users, 4 Rooms, 5 Shares, 6 Settings).
    Tab(i32),
    Search { rows: Vec<SearchItem>, counts: SearchCounts, info: String },
    Browse(Browse),
    Transfers(Transfers),
    Users(Vec<UserItem>),
    /// The room we're in; its lines follow.
    Room(String),
    RoomLines(Vec<RoomLine>),
    Shares { rows: Vec<ShareItem>, status: String },
    Settings(Settings),
    /// A link to copy; empty: none.
    Link(String),
}

impl Update {
    /// Updates of the same kind replace each other: what a newly connected window needs is the
    /// latest of each.
    pub fn kind(&self) -> u8 {
        match self {
            Update::Status(_) => 0,
            Update::Tab(_) => 1,
            Update::Search { .. } => 2,
            Update::Browse(_) => 3,
            Update::Transfers(_) => 4,
            Update::Users(_) => 5,
            Update::Room(_) => 6,
            Update::RoomLines(_) => 7,
            Update::Shares { .. } => 8,
            Update::Settings(_) => 9,
            Update::Link(_) => 10,
        }
    }
}

/// Rows are indexes into what the window was last shown.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Command {
    /// Words to find, or a `freeseek:` link to download.
    Search(String),
    /// all, audio, video or other; and free slots only.
    SearchFilter { kind: String, free: bool },
    SearchDownload(i32),
    SearchDownloadFolder(i32),
    SearchBrowse(i32),
    SearchLink(i32),
    BrowseOpen(i32),
    BrowseUp,
    BrowseCrumb(i32),
    BrowseMore,
    BrowseDownload(i32),
    BrowseDownloadHere,
    BrowseLink(i32),
    LinkClose,
    /// 0 all, 1 downloads, 2 uploads.
    TransfersShow(i32),
    TransferCancel(i32),
    TransferRetry(i32),
    TransfersClear,
    UserBrowse(i32),
    UserBuddy(i32),
    RoomJoin(String),
    RoomSay(String),
    ShareAdd { name: String, path: String, public: bool },
    ShareRemove(i32),
    ShareToggle(i32),
    ShareBrowse(i32),
    SharesRescan,
    SettingsSave(Settings),
}

/// From a browser to freeseekd's WebSocket: a login first, then commands.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ToDaemon {
    Login { password: String },
    Command(Command),
}

/// From freeseekd's WebSocket to a browser.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ToWindow {
    /// The password was right: updates follow, the latest of each kind first.
    Welcome,
    /// It wasn't; the connection closes.
    Denied,
    Update(Update),
}
