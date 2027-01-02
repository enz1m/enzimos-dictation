//! Offers text on the Wayland clipboard and commits it at keyboard focus.

use std::cell::RefCell;
use std::io::{self, Read as _, Write as _};
use std::os::fd::{AsRawFd as _, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, TryRecvError};
use std::time::Duration;
use wayland_client::protocol::{wl_registry, wl_seat};
use wayland_client::{Connection, Dispatch, EventQueue, QueueHandle, event_created_child};
use wayland_protocols_wlr::data_control::v1::client::{
    zwlr_data_control_device_v1::{self, ZwlrDataControlDeviceV1},
    zwlr_data_control_manager_v1::ZwlrDataControlManagerV1,
    zwlr_data_control_offer_v1::ZwlrDataControlOfferV1,
    zwlr_data_control_source_v1::{self, ZwlrDataControlSourceV1},
};

mod text_commit {
    #[allow(
        clippy::single_component_path_imports,
        reason = "the Wayland scanner imports the client crate from its parent module"
    )]
    use wayland_client;

    mod __interfaces {
        wayland_scanner::generate_interfaces!("protocols/enzui-text-commit-v1.xml");
    }
    use self::__interfaces::*;
    wayland_scanner::generate_client_code!("protocols/enzui-text-commit-v1.xml");
}

use text_commit::enzui_text_commit_v1::{self, EnzuiTextCommitV1};

/// What happened to the words.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Copied and typed into the focused text field.
    Typed,
    /// Put on the clipboard when direct insertion was unavailable.
    Copied,
    Failed(String),
}

/// Why a cancelled take could not be finished after all.
pub(crate) const GONE: &str = "the text field this was for is gone";

/// Text delivery request for the Wayland delivery thread.
enum Action {
    Place(String),
    Commit { text: String, space_before: bool },
    CopyOnly(String),
}

/// Action to run, and where to say what happened.
type Job = (Action, Sender<Outcome>);

/// The delivery thread's handle.
pub(crate) struct Deliverer {
    jobs: Sender<Job>,
    wake: UnixStream,
    compositor: Option<PathBuf>,
    /// The window that had focus when the take began.
    target: RefCell<Option<String>>,
}

impl Deliverer {
    /// Connects to the compositor and starts the delivery thread.
    pub(crate) fn connect() -> Result<Self, String> {
        let connection = Connection::connect_to_env()
            .map_err(|_| "no Wayland session to type into".to_owned())?;
        let (jobs, rx) = std::sync::mpsc::channel();
        let (wake, reader) = UnixStream::pair().map_err(|error| error.to_string())?;
        wake.set_nonblocking(true)
            .map_err(|error| error.to_string())?;
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || run(&connection, &rx, &reader, &ready_tx));
        ready_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| "the compositor did not answer".to_owned())??;
        Ok(Self {
            jobs,
            wake,
            compositor: control_socket(),
            target: RefCell::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn aimed_at(window: &str, compositor: PathBuf) -> Self {
        Self {
            jobs: std::sync::mpsc::channel().0,
            wake: UnixStream::pair().unwrap().0,
            compositor: Some(compositor),
            target: RefCell::new(Some(window.to_owned())),
        }
    }

    /// Remembers the focused window as the one this take is for.
    pub(crate) fn aim(&self) {
        *self.target.borrow_mut() = self.compositor.as_deref().and_then(focused_window);
    }

    /// Whether focus is known to have moved to another window since [`Self::aim`].
    fn moved(&self) -> bool {
        let target = self.target.borrow();
        target.is_some()
            && self
                .compositor
                .as_deref()
                .and_then(focused_window)
                .is_some_and(|now| Some(now) != *target)
    }

    /// Whether the window this take is for is known.
    pub(crate) fn aimed(&self) -> bool {
        self.target
            .borrow()
            .as_deref()
            .is_some_and(|address| !address.is_empty())
    }

    /// Whether the session is locked, or cannot be asked.
    pub(crate) fn locked(&self) -> bool {
        self.compositor
            .as_deref()
            .and_then(|socket| ask(socket, "j/locked"))
            .and_then(|reply| reply.get("locked")?.as_bool())
            .unwrap_or(true)
    }

    /// Whether the window this take is for has the keyboard of an unlocked session.
    pub(crate) fn present(&self) -> bool {
        self.aimed()
            && self.compositor.as_deref().and_then(focused_window) == *self.target.borrow()
            && !self.locked()
    }

    /// Types `text` where the take began. Elsewhere it is not even copied.
    pub(crate) fn insert(&self, text: &str) -> Outcome {
        if self.present()
            && self.commit_chunk(text, crate::daemon::needs_space_before(text)) == Outcome::Typed
        {
            let _ = self.copy_only(text);
            return Outcome::Typed;
        }
        Outcome::Failed(GONE.to_owned())
    }

    /// Types or copies `text`, waiting for the outcome.
    pub(crate) fn deliver(&self, text: &str) -> Outcome {
        if self.moved() {
            return self.copy_only(text);
        }
        self.send(Action::Place(text.to_owned()))
    }

    /// Commits a streaming chunk into the focused field without touching the clipboard.
    pub(crate) fn commit_chunk(&self, text: &str, space_before: bool) -> Outcome {
        if self.moved() {
            return Outcome::Copied;
        }
        self.send(Action::Commit {
            text: text.to_owned(),
            space_before,
        })
    }

    /// Copies the completed transcript to the clipboard without committing text again.
    pub(crate) fn copy_only(&self, text: &str) -> Outcome {
        self.send(Action::CopyOnly(text.to_owned()))
    }

    fn send(&self, action: Action) -> Outcome {
        let (tx, rx) = std::sync::mpsc::channel();
        if self.jobs.send((action, tx)).is_err() {
            return Outcome::Failed("the compositor connection closed".to_owned());
        }
        // A full socket already has a wakeup queued.
        if let Err(error) = (&self.wake).write_all(&[0])
            && error.kind() != io::ErrorKind::WouldBlock
        {
            return Outcome::Failed("the compositor connection closed".to_owned());
        }
        rx.recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| Outcome::Failed("the compositor did not answer".to_owned()))
    }
}

/// The compositor's request socket.
fn control_socket() -> Option<PathBuf> {
    let runtime = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
    let instance = std::env::var_os("HYPRLAND_INSTANCE_SIGNATURE")?;
    Some(runtime.join("hypr").join(instance).join(".socket.sock"))
}

/// The compositor's answer to a JSON request.
fn ask(socket: &Path, request: &str) -> Option<serde_json::Value> {
    let mut stream = UnixStream::connect(socket).ok()?;
    let limit = Some(Duration::from_millis(500));
    stream.set_read_timeout(limit).ok()?;
    stream.set_write_timeout(limit).ok()?;
    stream.write_all(request.as_bytes()).ok()?;
    let mut reply = Vec::new();
    stream.take(1 << 20).read_to_end(&mut reply).ok()?;
    serde_json::from_slice(&reply).ok()
}

/// The focused window's address, empty when no window has focus.
fn focused_window(socket: &Path) -> Option<String> {
    let window = ask(socket, "j/activewindow")?;
    let window = window.as_object()?;
    Some(
        window
            .get("address")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned(),
    )
}

#[derive(Default)]
struct State {
    seat: Option<wl_seat::WlSeat>,
    clipboard_manager: Option<ZwlrDataControlManagerV1>,
    text_commit: Option<EnzuiTextCommitV1>,
    text_sent: Option<bool>,
    device: Option<ZwlrDataControlDeviceV1>,
    /// The clipboard's text while this owns the selection.
    selection: Option<(ZwlrDataControlSourceV1, String)>,
}

fn run(
    connection: &Connection,
    jobs: &Receiver<Job>,
    wake: &UnixStream,
    ready: &Sender<Result<(), String>>,
) {
    let mut queue: EventQueue<State> = connection.new_event_queue();
    let qh = queue.handle();
    connection.display().get_registry(&qh, ());
    let mut state = State::default();
    if queue.roundtrip(&mut state).is_err() {
        let _ = ready.send(Err("the compositor connection failed".to_owned()));
        return;
    }
    let Some(seat) = state.seat.clone() else {
        let _ = ready.send(Err("the compositor has no seat".to_owned()));
        return;
    };
    if let Some(manager) = &state.clipboard_manager {
        state.device = Some(manager.get_data_device(&seat, &qh, ()));
    }
    if queue.roundtrip(&mut state).is_err() {
        let _ = ready.send(Err("the compositor connection failed".to_owned()));
        return;
    }
    let _ = ready.send(Ok(()));
    loop {
        if dispatch(connection, &mut queue, &mut state, wake).is_err() {
            return;
        }
        loop {
            match jobs.try_recv() {
                Ok((action, reply)) => {
                    let outcome = match action {
                        Action::Place(text) => place(&mut queue, &mut state, &text),
                        Action::Commit { text, space_before } => {
                            commit_text(&mut queue, &mut state, &text, space_before)
                        }
                        Action::CopyOnly(text) => copy(&mut state, &queue.handle(), &text),
                    };
                    let outcome = match connection.flush() {
                        Ok(()) => outcome,
                        Err(_) => Outcome::Failed("the compositor connection closed".to_owned()),
                    };
                    let _ = reply.send(outcome);
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => return,
            }
        }
    }
}

fn dispatch(
    connection: &Connection,
    queue: &mut EventQueue<State>,
    state: &mut State,
    mut wake: &UnixStream,
) -> Result<(), ()> {
    connection.flush().map_err(|_| ())?;
    if let Some(guard) = queue.prepare_read() {
        let [wayland, jobs] = wait_for_input(guard.connection_fd(), wake).map_err(|_| ())?;
        if wayland {
            guard.read().map_err(|_| ())?;
        } else {
            drop(guard);
        }
        if jobs {
            let _ = wake.read(&mut [0; 64]).map_err(|_| ())?;
        }
    }
    queue.dispatch_pending(state).map_err(|_| ())?;
    Ok(())
}

#[allow(unsafe_code, reason = "poll(2) on the Wayland and job sockets")]
fn wait_for_input(wayland: BorrowedFd<'_>, wake: &UnixStream) -> io::Result<[bool; 2]> {
    let mut fds = [wayland.as_raw_fd(), wake.as_raw_fd()].map(|fd| libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    });
    loop {
        // SAFETY: Both sockets stay open and fds is valid for two entries.
        if unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) } >= 0 {
            return Ok(fds.map(|entry| entry.revents != 0));
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn place(queue: &mut EventQueue<State>, state: &mut State, text: &str) -> Outcome {
    if let Outcome::Failed(error) = copy(state, &queue.handle(), text) {
        return Outcome::Failed(error);
    }
    commit_text(queue, state, text, crate::daemon::needs_space_before(text))
}

fn commit_text(
    queue: &mut EventQueue<State>,
    state: &mut State,
    text: &str,
    space_before: bool,
) -> Outcome {
    if let Some(commit) = &state.text_commit
        && !text.is_empty()
        && text.len() <= 4000
        && !text.contains('\0')
    {
        commit.commit(text.to_owned(), u32::from(space_before));
        if queue.roundtrip(state).is_err() {
            return Outcome::Failed("the compositor connection closed".to_owned());
        }
        match state.text_sent.take() {
            Some(true) => return Outcome::Typed,
            Some(false) => {}
            None => {
                return Outcome::Failed("the compositor did not confirm text delivery".to_owned());
            }
        }
    }
    Outcome::Copied
}

fn copy(state: &mut State, qh: &QueueHandle<State>, text: &str) -> Outcome {
    let (Some(manager), Some(device)) = (&state.clipboard_manager, &state.device) else {
        return wl_copy(text);
    };
    let source = manager.create_data_source(qh, ());
    for mime in [
        "text/plain;charset=utf-8",
        "text/plain",
        "UTF8_STRING",
        "TEXT",
        "STRING",
    ] {
        source.offer(mime.to_owned());
    }
    device.set_selection(Some(&source));
    if let Some((old, _)) = state.selection.replace((source, text.to_owned())) {
        old.destroy();
    }
    Outcome::Copied
}

/// The clipboard through `wl-copy`, for a compositor without data-control.
fn wl_copy(text: &str) -> Outcome {
    use std::io::Write as _;
    let child = std::process::Command::new("wl-copy")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
    let Ok(mut child) = child else {
        return Outcome::Failed("there is no clipboard to put the words on".to_owned());
    };
    let written = child
        .stdin
        .take()
        .is_some_and(|mut stdin| stdin.write_all(text.as_bytes()).is_ok());
    if written && child.wait().is_ok_and(|status| status.success()) {
        Outcome::Copied
    } else {
        Outcome::Failed("the clipboard did not take the words".to_owned())
    }
}

impl Dispatch<wl_registry::WlRegistry, ()> for State {
    fn event(
        state: &mut Self,
        registry: &wl_registry::WlRegistry,
        event: wl_registry::Event,
        (): &(),
        _: &Connection,
        qh: &QueueHandle<Self>,
    ) {
        let wl_registry::Event::Global {
            name,
            interface,
            version,
        } = event
        else {
            return;
        };
        match interface.as_str() {
            "wl_seat" if state.seat.is_none() => {
                state.seat = Some(registry.bind(name, version.min(7), qh, ()));
            }
            "enzui_text_commit_v1" => {
                state.text_commit = Some(registry.bind(name, 1, qh, ()));
            }
            "zwlr_data_control_manager_v1" => {
                state.clipboard_manager = Some(registry.bind(name, version.min(2), qh, ()));
            }
            _ => {}
        }
    }
}

impl Dispatch<EnzuiTextCommitV1, ()> for State {
    fn event(
        state: &mut Self,
        _: &EnzuiTextCommitV1,
        event: enzui_text_commit_v1::Event,
        (): &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        let enzui_text_commit_v1::Event::Result { sent } = event;
        state.text_sent = Some(sent == 1);
    }
}

impl Dispatch<ZwlrDataControlSourceV1, ()> for State {
    fn event(
        state: &mut Self,
        source: &ZwlrDataControlSourceV1,
        event: zwlr_data_control_source_v1::Event,
        (): &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        match event {
            zwlr_data_control_source_v1::Event::Send { fd, .. } => {
                use std::io::Write as _;
                if let Some((_, text)) = state.selection.as_ref().filter(|(own, _)| own == source) {
                    let mut file = std::fs::File::from(fd);
                    let _ = file.write_all(text.as_bytes());
                }
            }
            zwlr_data_control_source_v1::Event::Cancelled => {
                if state
                    .selection
                    .as_ref()
                    .is_some_and(|(own, _)| own == source)
                {
                    state.selection = None;
                }
                source.destroy();
            }
            _ => {}
        }
    }
}

impl Dispatch<ZwlrDataControlDeviceV1, ()> for State {
    fn event(
        state: &mut Self,
        _: &ZwlrDataControlDeviceV1,
        event: zwlr_data_control_device_v1::Event,
        (): &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        match event {
            zwlr_data_control_device_v1::Event::Selection { id: Some(offer) }
            | zwlr_data_control_device_v1::Event::PrimarySelection { id: Some(offer) } => {
                offer.destroy();
            }
            zwlr_data_control_device_v1::Event::Finished => state.device = None,
            _ => {}
        }
    }

    event_created_child!(State, ZwlrDataControlDeviceV1, [
        zwlr_data_control_device_v1::EVT_DATA_OFFER_OPCODE => (ZwlrDataControlOfferV1, ()),
    ]);
}

macro_rules! ignore_events {
    ($($proxy:ty),*) => {$(
        impl Dispatch<$proxy, ()> for State {
            fn event(_: &mut Self, _: &$proxy, _: <$proxy as wayland_client::Proxy>::Event, (): &(), _: &Connection, _: &QueueHandle<Self>) {}
        }
    )*};
}
ignore_events!(
    wl_seat::WlSeat,
    ZwlrDataControlManagerV1,
    ZwlrDataControlOfferV1
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_are_not_typed_after_focus_moves_to_another_window() {
        let socket = std::env::temp_dir().join(format!("focus-{}.sock", std::process::id()));
        let compositor = std::os::unix::net::UnixListener::bind(&socket).expect("socket");
        std::thread::spawn(move || {
            for reply in [r#"{"address":"0xa"}"#, r#"{"address":"0xa"}"#, "{}"] {
                let (mut stream, _) = compositor.accept().expect("request");
                let _ = stream.read(&mut [0; 64]);
                stream.write_all(reply.as_bytes()).expect("reply");
            }
        });
        let deliverer = Deliverer {
            jobs: std::sync::mpsc::channel().0,
            wake: UnixStream::pair().expect("pair").0,
            compositor: Some(socket.clone()),
            target: RefCell::default(),
        };
        deliverer.aim();
        assert!(!deliverer.moved());
        assert_eq!(deliverer.commit_chunk("words", false), Outcome::Copied);
        let _ = std::fs::remove_file(socket);
    }
}
