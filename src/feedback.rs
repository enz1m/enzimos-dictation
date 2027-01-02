use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub(crate) enum State {
    Idle,
    Permission,
    DownloadSpeech,
    Listening,
    Transcribing,
    /// Cancelled, and undo can still finish it.
    Cancelled,
    Inserted,
    Copied,
    NoMicrophone,
    NoModel,
    NothingHeard,
    Disabled,
    Failed,
}

impl State {
    fn line(self, undo: bool) -> &'static [u8] {
        match self {
            Self::Cancelled if undo => b"cancelled\n",
            Self::Idle | Self::Cancelled => b"idle\n",
            Self::Permission => b"permission\n",
            Self::DownloadSpeech => b"download-speech\n",
            Self::Listening => b"listening\n",
            Self::Transcribing => b"transcribing\n",
            Self::Inserted => b"inserted\n",
            Self::Copied => b"copied\n",
            Self::NoMicrophone => b"no-microphone\n",
            Self::NoModel => b"no-model\n",
            Self::NothingHeard => b"nothing-heard\n",
            Self::Disabled => b"disabled\n",
            Self::Failed => b"failed\n",
        }
    }

    fn transient(self) -> bool {
        !matches!(
            self,
            Self::Idle | Self::Permission | Self::Listening | Self::Transcribing | Self::Cancelled
        )
    }
}

pub(crate) struct Feedback {
    /// Each observer, and whether it knows [`State::Cancelled`].
    observers: Vec<(UnixStream, bool)>,
    state: State,
    changed: Instant,
}

impl Default for Feedback {
    fn default() -> Self {
        Self {
            observers: Vec::new(),
            state: State::Idle,
            changed: Instant::now(),
        }
    }
}

impl Feedback {
    pub(crate) fn subscribe(&mut self, mut stream: UnixStream, undo: bool) {
        self.observers.retain_mut(|(observer, _)| {
            observer
                .read(&mut [0])
                .is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
        });
        let state =
            if self.state.transient() && self.changed.elapsed() >= Duration::from_millis(1500) {
                State::Idle
            } else {
                self.state
            };
        if self.observers.len() < 8
            && stream.set_nonblocking(true).is_ok()
            && stream.write_all(state.line(undo)).is_ok()
        {
            self.observers.push((stream, undo));
        }
    }

    pub(crate) fn show(&mut self, state: State) {
        self.state = state;
        self.changed = Instant::now();
        self.publish(|undo| state.line(undo));
    }

    pub(crate) fn level(&mut self, level: u8) {
        if !self.observers.is_empty() {
            let line = format!("level {level}\n");
            self.publish(|_| line.as_bytes());
        }
    }

    /// Whether anyone is there to offer the undo.
    pub(crate) fn offers_undo(&self) -> bool {
        self.observers.iter().any(|(_, undo)| *undo)
    }

    fn publish<'a>(&mut self, line: impl Fn(bool) -> &'a [u8]) {
        // A stalled observer cannot delay capture or keep a partial line in the stream.
        self.observers
            .retain_mut(|(stream, undo)| stream.write_all(line(*undo)).is_ok());
    }
}
