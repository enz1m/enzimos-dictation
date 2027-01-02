//! The daemon: one take at a time, from the key press to the words placed.

use crate::config::{Config, Switches};
use crate::consent;
use crate::control::{self, Command, Request};
use crate::deliver::{Deliverer, GONE, Outcome};
use crate::feedback::{Feedback, State};
use crate::record::Recording;
use crate::{streaming, transcribe, wav};
use std::cell::Cell;
use std::os::unix::fs::PermissionsExt as _;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

const HOLD: Duration = Duration::from_millis(400);
const PAUSE: Duration = Duration::from_millis(1500);
const LEVEL_INTERVAL: Duration = Duration::from_millis(40);
const PAUSE_INTERVAL: Duration = Duration::from_millis(200);
const MIC_TIMEOUT: Duration = Duration::from_secs(2);
const NO_SPEECH: Duration = Duration::from_secs(8);
const PARTIAL_FLUSH: Duration = Duration::from_millis(450);
const PERMISSION_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a cancelled take can be undone.
const UNDO: Duration = Duration::from_secs(4);
const LOCK_INTERVAL: Duration = Duration::from_millis(100);

enum Phase {
    Idle,
    Asking(Instant),
    Listening(Recording, bool),
    Streaming(StreamingTake),
    Recognising(Spoken),
}

/// A finished recording on its way to its words. Dropping it drops audio still waiting its turn.
struct Spoken {
    id: u64,
    _audio: Arc<Mutex<Option<Audio>>>,
}

type Audio = Result<Vec<u8>, String>;

/// A cancelled take that undo can still finish. It is only ever kept in memory, and dropping it
/// forgets the words.
struct Held {
    until: Instant,
    next_lock_check: Instant,
    words: Words,
}

enum Words {
    /// A recording waiting in its thread: a message has it recognised, a hang-up drops it.
    Recorded(Spoken, Sender<()>),
    /// A recording that was being recognised already, and its words once they arrive.
    Recognised(Spoken, Option<Result<Option<String>, Failure>>),
    /// A live take, and its last words once they arrive.
    Streaming(StreamingTake, Option<Result<Option<String>, String>>),
}

struct StreamingTake {
    id: u64,
    started: Instant,
    hands_free: bool,
    finishing: bool,
    speech: wav::SpeechWait,
    control: streaming::Control,
    committed: String,
    last_partial: String,
    partial_at: Option<Instant>,
    direct_typing: Option<bool>,
}

struct Failure {
    state: State,
    detail: String,
}

impl Failure {
    fn report(self, feedback: &mut Feedback) {
        eprintln!("enzimos-dictation: {}", self.detail);
        feedback.show(self.state);
    }
}

enum Event {
    Request(Request),
    Heard(u64, Result<Option<String>, Failure>),
    StreamProgress(u64, streaming::Progress),
    StreamHeard(u64, Result<Option<String>, String>),
}

pub(crate) fn run(config: &Config) -> Result<(), String> {
    std::fs::create_dir_all(&config.runtime).map_err(|error| error.to_string())?;
    std::fs::set_permissions(&config.runtime, std::fs::Permissions::from_mode(0o700))
        .map_err(|error| error.to_string())?;
    let lock = std::fs::File::create(config.runtime.join("daemon.lock"))
        .map_err(|error| error.to_string())?;
    if lock.try_lock().is_err() {
        return Err("the dictation service is already running".to_owned());
    }
    let deliverer = Deliverer::connect()?;
    let (events, rx) = std::sync::mpsc::channel::<Event>();
    let (requests, incoming) = std::sync::mpsc::channel::<Request>();
    control::listen(&config.control, requests)?;
    {
        let events = events.clone();
        std::thread::spawn(move || {
            for request in incoming {
                if events.send(Event::Request(request)).is_err() {
                    return;
                }
            }
        });
    }
    let mut daemon = Daemon::new(config.clone(), deliverer, events);
    daemon.serve(&rx);
    drop(lock);
    Ok(())
}

struct Daemon {
    config: Config,
    phase: Phase,
    pause: wav::Pause,
    next_pause: Instant,
    speech: wav::SpeechWait,
    feedback: Feedback,
    deliverer: Deliverer,
    events: Sender<Event>,
    take_id: u64,
    held: Option<Held>,
    /// The current take was cancelled before, so its words only go where it began.
    undone: bool,
    /// Held during a request, so a new take waits for a cancelled one's.
    recogniser: Arc<Mutex<()>>,
}

impl Daemon {
    fn new(config: Config, deliverer: Deliverer, events: Sender<Event>) -> Self {
        Self {
            config,
            phase: Phase::Idle,
            pause: wav::Pause::new(PAUSE),
            next_pause: Instant::now(),
            speech: wav::SpeechWait::new(Instant::now(), NO_SPEECH),
            feedback: Feedback::default(),
            deliverer,
            events,
            take_id: 0,
            held: None,
            undone: false,
            recogniser: Arc::default(),
        }
    }

    fn serve(&mut self, rx: &Receiver<Event>) {
        loop {
            self.check_held();
            let wait = match &self.phase {
                Phase::Listening(recording, _) => (recording.started
                    + Duration::from_secs(u64::from(self.config.max_seconds)))
                .saturating_duration_since(Instant::now())
                .min(LEVEL_INTERVAL),
                Phase::Asking(deadline) => deadline.saturating_duration_since(Instant::now()),
                Phase::Streaming(take) if !take.finishing => {
                    let now = Instant::now();
                    let mut wait = Duration::from_secs(3600);
                    if take.hands_free
                        && let Some(deadline) = take.speech.deadline()
                    {
                        wait = wait.min(deadline.saturating_duration_since(now));
                    }
                    if take.direct_typing != Some(false)
                        && let Some(at) = take.partial_at
                        && take.last_partial != take.committed
                    {
                        wait = wait.min((at + PARTIAL_FLUSH).saturating_duration_since(now));
                    }
                    wait
                }
                _ => Duration::from_secs(3600),
            };
            let wait = self.held.as_ref().map_or(wait, |held| {
                held.until
                    .min(held.next_lock_check)
                    .saturating_duration_since(Instant::now())
            });
            match rx.recv_timeout(wait) {
                Ok(Event::Request(Request::Command(command, reply))) => {
                    let answer = self.command(command);
                    let _ = reply.send(answer);
                }
                Ok(Event::Request(Request::Subscribe(stream, undo))) => {
                    self.feedback.subscribe(stream, undo);
                }
                Ok(Event::Heard(id, result)) => match (&self.phase, &mut self.held) {
                    (Phase::Recognising(take), _) if take.id == id => self.heard(result),
                    (
                        _,
                        Some(Held {
                            words: Words::Recognised(take, words),
                            ..
                        }),
                    ) if take.id == id => *words = Some(result),
                    _ => {}
                },
                Ok(Event::StreamProgress(id, progress)) => {
                    if let Phase::Streaming(take) = &mut self.phase
                        && take.id == id
                        && !take.finishing
                    {
                        match progress {
                            streaming::Progress::Peak(peak) => {
                                take.speech.observe(peak);
                                self.feedback.level(wav::level(peak));
                            }
                            streaming::Progress::Partial(words) => {
                                if words != take.last_partial {
                                    take.last_partial = words;
                                    take.partial_at = Some(Instant::now());
                                }
                                commit_streaming_delta(take, &self.deliverer, false);
                            }
                            streaming::Progress::Finalizing => {
                                take.finishing = true;
                                self.feedback.show(State::Transcribing);
                            }
                        }
                    }
                }
                Ok(Event::StreamHeard(id, result)) => {
                    if matches!(&self.phase, Phase::Streaming(take) if take.id == id)
                        && let Phase::Streaming(take) =
                            std::mem::replace(&mut self.phase, Phase::Idle)
                    {
                        self.stream_heard(take, result);
                    } else if let Some(Held {
                        words: Words::Streaming(take, words),
                        ..
                    }) = &mut self.held
                        && take.id == id
                    {
                        *words = Some(result);
                    }
                }
                Err(RecvTimeoutError::Timeout) => self.tick(),
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
    }

    fn tick(&mut self) {
        if matches!(self.phase, Phase::Asking(_)) {
            let _ = self.command(Command::Deny);
            return;
        }
        if let Phase::Streaming(take) = &mut self.phase {
            let now = Instant::now();
            if !take.finishing
                && take.direct_typing != Some(false)
                && take.last_partial != take.committed
                && take
                    .partial_at
                    .is_some_and(|at| now.saturating_duration_since(at) >= PARTIAL_FLUSH)
            {
                take.partial_at = None;
                commit_streaming_delta(take, &self.deliverer, true);
            }
            if take.hands_free && !take.finishing && take.speech.expired(now) {
                let _ = self.streaming_command(Command::Stop);
            }
            return;
        }
        let Phase::Listening(recording, hands_free) = &mut self.phase else {
            return;
        };
        let now = Instant::now();
        let peak = recording.recent_peak(Duration::from_millis(65));
        if recording.exited() || (peak.is_none() && recording.started.elapsed() >= MIC_TIMEOUT) {
            self.discard_recording();
            self.feedback.show(State::NoMicrophone);
            return;
        }
        if let Some(peak) = peak {
            self.speech.observe(peak);
        }
        // Finishing rather than discarding lets a quiet speaker's words still be recognised.
        let unheard = *hands_free && self.speech.expired(now);
        let mut paused = false;
        if *hands_free && now >= self.next_pause {
            self.next_pause = now + PAUSE_INTERVAL;
            paused = recording
                .recent_peak(Duration::from_millis(300))
                .is_some_and(|peak| self.pause.observe(peak, now));
        }
        let limit = Duration::from_secs(u64::from(self.config.max_seconds));
        if paused || unheard || recording.started.elapsed() >= limit {
            let _ = self.stop();
        } else if let Some(peak) = peak {
            self.feedback.level(wav::level(peak));
        }
    }

    fn command(&mut self, command: Command) -> String {
        match (command, &self.phase) {
            (_, Phase::Streaming(_)) => self.streaming_command(command),
            (Command::Status, Phase::Idle) => "idle".into(),
            (Command::Status, Phase::Listening(..)) => "listening".into(),
            (Command::Allow, Phase::Asking(_)) => {
                self.phase = Phase::Idle;
                if let Err(error) = consent::grant(self.config.consent.as_deref()) {
                    Failure {
                        state: State::Failed,
                        detail: error.to_string(),
                    }
                    .report(&mut self.feedback);
                    "idle".into()
                } else {
                    self.listen(true)
                }
            }
            (Command::Deny | Command::Cancel | Command::Stop, Phase::Asking(_)) => {
                self.phase = Phase::Idle;
                self.feedback.show(State::Idle);
                "idle".into()
            }
            (_, Phase::Asking(_)) => "asking".into(),
            (Command::Cancel, Phase::Recognising(_) | Phase::Listening(..)) => self.cancel(),
            (_, Phase::Recognising(_)) => "recognising".into(),
            (Command::Undo, Phase::Idle) => self.undo(),
            (Command::Press, Phase::Idle) => self.listen(false),
            (Command::Start | Command::Toggle, Phase::Idle) => self.listen(true),
            (Command::Release, Phase::Listening(recording, false)) => {
                if recording.started.elapsed() >= HOLD {
                    self.stop()
                } else {
                    if let Phase::Listening(_, hands_free) = &mut self.phase {
                        *hands_free = true;
                    }
                    "listening".into()
                }
            }
            (Command::Stop | Command::Toggle | Command::Press, Phase::Listening(..)) => self.stop(),
            (_, Phase::Listening(..)) => "listening".into(),
            (_, Phase::Idle) => "idle".into(),
        }
    }

    fn streaming_command(&mut self, command: Command) -> String {
        let Phase::Streaming(take) = &mut self.phase else {
            return "idle".into();
        };
        if matches!(command, Command::Cancel) {
            return self.cancel();
        }
        if take.finishing {
            return "recognising".into();
        }
        let result = match command {
            Command::Release if take.hands_free => return "listening".into(),
            Command::Release if take.started.elapsed() < HOLD => {
                take.hands_free = true;
                take.control.hands_free()
            }
            Command::Release | Command::Stop | Command::Toggle | Command::Press => {
                take.finishing = true;
                self.feedback.show(State::Transcribing);
                take.control.finish()
            }
            _ => return "listening".into(),
        };
        match result {
            Ok(()) if take.finishing => "recognising".into(),
            Ok(()) => "listening".into(),
            // A pause can finish the worker before a stop request arrives.
            Err(_) => "recognising".into(),
        }
    }

    /// Ends the take without its words, which stay in memory for [`UNDO`] when someone offers to
    /// undo it and the window they were for is known.
    fn cancel(&mut self) -> String {
        let keep = self.feedback.offers_undo() && self.deliverer.aimed();
        let words = match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Listening(recording, _) if keep => {
                let (undo, undone) = std::sync::mpsc::channel();
                Words::Recorded(self.recognise(recording, Some(undone)), undo)
            }
            Phase::Recognising(take) if keep => Words::Recognised(take, None),
            Phase::Streaming(mut take) if keep => {
                if !take.finishing {
                    take.finishing = true;
                    // A pause can finish the worker before this request arrives.
                    let _ = take.control.finish();
                }
                Words::Streaming(take, None)
            }
            phase => {
                if let Phase::Listening(recording, _) = phase {
                    recording.cancel();
                }
                self.feedback.show(State::Idle);
                return "idle".into();
            }
        };
        let now = Instant::now();
        self.held = Some(Held {
            until: now + UNDO,
            next_lock_check: now,
            words,
        });
        self.feedback.show(State::Cancelled);
        "cancelled".into()
    }

    /// Forgets a cancelled take once its time is over or the session is locked.
    fn check_held(&mut self) {
        let now = Instant::now();
        let Some(held) = &mut self.held else { return };
        let mut over = now >= held.until;
        if !over && now >= held.next_lock_check {
            held.next_lock_check = now + LOCK_INTERVAL;
            over = self.deliverer.locked();
        }
        if over {
            self.held = None;
            self.feedback.show(State::Idle);
        }
    }

    /// Carries on with the cancelled take as if it had been finished.
    fn undo(&mut self) -> String {
        self.check_held();
        let Some(held) = self.held.take() else {
            return "idle".into();
        };
        self.undone = true;
        self.feedback.show(State::Transcribing);
        match held.words {
            Words::Recorded(take, undo) => {
                let _ = undo.send(());
                self.phase = Phase::Recognising(take);
            }
            Words::Recognised(take, None) => self.phase = Phase::Recognising(take),
            Words::Recognised(_, Some(words)) => self.heard(words),
            Words::Streaming(take, None) => self.phase = Phase::Streaming(take),
            Words::Streaming(take, Some(words)) => self.stream_heard(take, words),
        }
        "recognising".into()
    }

    fn discard_recording(&mut self) {
        if let Phase::Listening(recording, _) = std::mem::replace(&mut self.phase, Phase::Idle) {
            recording.cancel();
        }
    }

    fn listen(&mut self, hands_free: bool) -> String {
        self.held = None;
        self.undone = false;
        if self
            .config
            .switches
            .as_ref()
            .is_some_and(|switches| !switches.dictation())
        {
            self.feedback.show(State::Disabled);
            return "disabled".into();
        }
        if !consent::given(self.config.consent.as_deref()) {
            self.phase = Phase::Asking(Instant::now() + PERMISSION_TIMEOUT);
            self.feedback.show(State::Permission);
            return "asking".into();
        }
        self.deliverer.aim();
        let local_ai = self.config.switches.as_ref().is_none_or(Switches::local_ai);
        // The other speech models need on-device AI.
        let streaming = !local_ai
            || (self.config.model.is_none()
                && self
                    .config
                    .use_inference
                    .as_ref()
                    .is_none_or(|marker| !marker.exists()));
        if streaming && let Some(runtime) = self.config.runtime.parent() {
            match streaming::Control::connect(runtime, hands_free, self.config.max_seconds as u8) {
                Ok(Some((control, reader))) => {
                    self.take_id = self.take_id.wrapping_add(1);
                    let id = self.take_id;
                    self.phase = Phase::Streaming(StreamingTake {
                        id,
                        started: Instant::now(),
                        hands_free,
                        finishing: false,
                        speech: wav::SpeechWait::new(Instant::now(), NO_SPEECH),
                        control,
                        committed: String::new(),
                        last_partial: String::new(),
                        partial_at: None,
                        direct_typing: None,
                    });
                    self.feedback.show(State::Listening);
                    let events = self.events.clone();
                    std::thread::spawn(move || {
                        let result = streaming::read(reader, |progress| {
                            let _ = events.send(Event::StreamProgress(id, progress));
                        });
                        let _ = events.send(Event::StreamHeard(id, result));
                    });
                    return "listening".into();
                }
                Ok(None)
                    if streaming::models_missing()
                        && (!local_ai
                            || transcribe::model(None, &self.config.inference).is_err()) =>
                {
                    self.feedback.show(State::DownloadSpeech);
                    return "download-speech".into();
                }
                Ok(None) => {}
                Err(error) => {
                    Failure {
                        state: State::Failed,
                        detail: error.to_string(),
                    }
                    .report(&mut self.feedback);
                    return format!("error: {error}");
                }
            }
        }
        match Recording::start(&self.config.runtime) {
            Ok(recording) => {
                self.speech = wav::SpeechWait::new(recording.started, NO_SPEECH);
                self.phase = Phase::Listening(recording, hands_free);
                self.pause = wav::Pause::new(PAUSE);
                self.next_pause = Instant::now();
                self.feedback.show(State::Listening);
                "listening".into()
            }
            Err(error) => {
                Failure {
                    state: State::NoMicrophone,
                    detail: error.clone(),
                }
                .report(&mut self.feedback);
                format!("error: {error}")
            }
        }
    }

    fn stop(&mut self) -> String {
        let Phase::Listening(recording, _) = std::mem::replace(&mut self.phase, Phase::Idle) else {
            return "idle".into();
        };
        self.phase = Phase::Recognising(self.recognise(recording, None));
        self.feedback.show(State::Transcribing);
        "recognising".into()
    }

    /// Ends `recording` and has its words sent as [`Event::Heard`], unless the returned take is
    /// dropped before its turn. With `undone`, the audio goes nowhere until that says so.
    fn recognise(&mut self, recording: Recording, undone: Option<Receiver<()>>) -> Spoken {
        self.take_id = self.take_id.wrapping_add(1);
        let id = self.take_id;
        let audio = Arc::default();
        let waiting = Arc::downgrade(&audio);
        let config = self.config.clone();
        let events = self.events.clone();
        let recogniser = Arc::clone(&self.recogniser);
        std::thread::spawn(move || {
            let recorded = recording.finish();
            let Some(audio) = waiting.upgrade() else {
                return;
            };
            *lock(&audio) = Some(recorded);
            drop(audio);
            if undone.is_some_and(|undone| undone.recv().is_err()) {
                return;
            }
            let _turn = lock(&recogniser);
            let audio = waiting.upgrade().and_then(|audio| lock(&audio).take());
            if let Some(audio) = audio {
                let _ = events.send(Event::Heard(id, recognise(audio, &config)));
            }
        });
        Spoken { id, _audio: audio }
    }

    fn heard(&mut self, result: Result<Option<String>, Failure>) {
        self.phase = Phase::Idle;
        let deliver = if self.undone {
            Deliverer::insert
        } else {
            Deliverer::deliver
        };
        let state = match result {
            Ok(Some(text)) if !text.is_empty() => match deliver(&self.deliverer, &text) {
                Outcome::Typed => State::Inserted,
                Outcome::Copied => State::Copied,
                Outcome::Failed(detail) => {
                    Failure {
                        state: State::Failed,
                        detail,
                    }
                    .report(&mut self.feedback);
                    return;
                }
            },
            Ok(_) => State::NothingHeard,
            Err(error) => {
                error.report(&mut self.feedback);
                return;
            }
        };
        self.feedback.show(state);
    }

    fn stream_heard(&mut self, mut take: StreamingTake, result: Result<Option<String>, String>) {
        if take.committed.is_empty() {
            self.heard(result.map_err(|detail| Failure {
                state: State::Failed,
                detail,
            }));
            return;
        }
        let gone = Cell::new(self.undone && !self.deliverer.present());
        let state = finish_streaming_take(
            &mut take.committed,
            &mut take.direct_typing,
            result,
            |delta, space| {
                if gone.get() {
                    return Outcome::Failed(GONE.to_owned());
                }
                let outcome = self.deliverer.commit_chunk(delta, space);
                gone.set(self.undone && outcome != Outcome::Typed);
                outcome
            },
            |text| {
                if gone.get() {
                    return Outcome::Failed(GONE.to_owned());
                }
                self.deliverer.copy_only(text)
            },
        );
        match state {
            Ok(state) => self.feedback.show(state),
            Err(error) => error.report(&mut self.feedback),
        }
    }
}

fn finish_streaming_take(
    committed: &mut String,
    direct_typing: &mut Option<bool>,
    result: Result<Option<String>, String>,
    mut commit_chunk: impl FnMut(&str, bool) -> Outcome,
    mut copy_only: impl FnMut(&str) -> Outcome,
) -> Result<State, Failure> {
    match result {
        Ok(Some(text)) if !text.is_empty() => {
            let mut typed_all = *direct_typing == Some(true);
            if typed_all {
                match streaming_delta(committed, &text, true) {
                    StreamingDelta::Emit {
                        delta,
                        space_before,
                        next,
                    } => match commit_chunk(&delta, space_before) {
                        Outcome::Typed => *committed = next,
                        Outcome::Copied => {
                            *direct_typing = Some(false);
                            typed_all = false;
                        }
                        Outcome::Failed(detail) => {
                            return Err(Failure {
                                state: State::Failed,
                                detail,
                            });
                        }
                    },
                    StreamingDelta::Wait => {}
                    StreamingDelta::Diverged => {
                        *direct_typing = Some(false);
                        typed_all = false;
                    }
                }
            }
            if let Outcome::Failed(detail) = copy_only(&text) {
                return Err(Failure {
                    state: State::Failed,
                    detail,
                });
            }
            Ok(if typed_all {
                State::Inserted
            } else {
                State::Copied
            })
        }
        Ok(_) => {
            let _ = copy_only(committed);
            Ok(State::Inserted)
        }
        Err(detail) => Err(Failure {
            state: State::Failed,
            detail,
        }),
    }
}

pub(crate) fn needs_space_before(text: &str) -> bool {
    text.chars()
        .next()
        .is_some_and(|c| !c.is_whitespace() && !".,;:!?)]}%…".contains(c))
}

fn normalize_word(word: &str) -> String {
    word.trim_matches(|c: char| !c.is_alphanumeric())
        .to_lowercase()
}

#[derive(Debug, PartialEq, Eq)]
enum StreamingDelta {
    /// Safe incremental chunk to type into the focused field.
    Emit {
        delta: String,
        space_before: bool,
        next: String,
    },
    /// No new completed words yet (or only case/punctuation revision with same words).
    Wait,
    /// Committed prefix no longer matches the partial even after normalization; stop typing.
    Diverged,
}

/// Computes the next safe incremental chunk to commit for a live streaming partial.
/// When `flush_tail` is false, holds back the trailing in-progress word so beam-search
/// revisions do not corrupt already-committed text.
fn streaming_delta(committed: &str, partial: &str, flush_tail: bool) -> StreamingDelta {
    let partial = partial.trim();
    if partial.is_empty() {
        return StreamingDelta::Wait;
    }
    let target = if flush_tail {
        partial
    } else {
        let Some((head, _)) = partial.rsplit_once(char::is_whitespace) else {
            return StreamingDelta::Wait;
        };
        head.trim_end()
    };
    if target.is_empty() || target == committed {
        return StreamingDelta::Wait;
    }
    if committed.is_empty() {
        return StreamingDelta::Emit {
            delta: target.to_owned(),
            space_before: needs_space_before(target),
            next: target.to_owned(),
        };
    }
    if let Some(rest) = target.strip_prefix(committed) {
        if rest.is_empty() {
            return StreamingDelta::Wait;
        }
        return StreamingDelta::Emit {
            delta: rest.to_owned(),
            space_before: false,
            next: target.to_owned(),
        };
    }
    let committed_words: Vec<String> = committed
        .split_whitespace()
        .map(normalize_word)
        .filter(|w| !w.is_empty())
        .collect();
    let target_raw: Vec<&str> = target.split_whitespace().collect();
    let target_words: Vec<String> = target_raw
        .iter()
        .map(|w| normalize_word(w))
        .filter(|w| !w.is_empty())
        .collect();
    if committed_words.is_empty()
        || target_words.len() < committed_words.len()
        || target_words[..committed_words.len()] != committed_words[..]
    {
        return StreamingDelta::Diverged;
    }
    if target_words.len() == committed_words.len() {
        return StreamingDelta::Wait;
    }
    // Map back to the raw token index corresponding to the committed normalized words.
    let mut matched = 0usize;
    let mut split_idx = 0usize;
    for (idx, raw) in target_raw.iter().enumerate() {
        if !normalize_word(raw).is_empty() {
            matched += 1;
            if matched == committed_words.len() {
                split_idx = idx + 1;
                break;
            }
        }
    }
    let tail = target_raw[split_idx..].join(" ");
    if tail.is_empty() {
        return StreamingDelta::Wait;
    }
    let delta = if needs_space_before(&tail) {
        format!(" {tail}")
    } else {
        tail
    };
    StreamingDelta::Emit {
        delta,
        space_before: false,
        next: target.to_owned(),
    }
}

fn commit_streaming_delta(take: &mut StreamingTake, deliverer: &Deliverer, flush_tail: bool) {
    if take.direct_typing == Some(false) {
        return;
    }
    match streaming_delta(&take.committed, &take.last_partial, flush_tail) {
        StreamingDelta::Emit {
            delta,
            space_before,
            next,
        } => match deliverer.commit_chunk(&delta, space_before) {
            Outcome::Typed => {
                take.direct_typing = Some(true);
                take.committed = next;
                if take.committed == take.last_partial.trim() {
                    take.partial_at = None;
                }
            }
            Outcome::Copied => {
                take.direct_typing = Some(false);
                take.partial_at = None;
            }
            Outcome::Failed(error) => {
                eprintln!("enzimos-dictation: streaming commit failed: {error}");
                take.direct_typing = Some(false);
                take.partial_at = None;
            }
        },
        StreamingDelta::Wait => {}
        StreamingDelta::Diverged => {
            take.direct_typing = Some(false);
            take.partial_at = None;
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn recognise(audio: Audio, config: &Config) -> Result<Option<String>, Failure> {
    let bytes = audio.map_err(|detail| Failure {
        state: State::NoMicrophone,
        detail,
    })?;
    let wav::Take::Audio(audio) =
        wav::prepare(&bytes, config.max_seconds).map_err(|detail| Failure {
            state: State::NoMicrophone,
            detail,
        })?
    else {
        return Ok(None);
    };
    let model =
        transcribe::model(config.model.as_deref(), &config.inference).map_err(|detail| {
            Failure {
                state: State::NoModel,
                detail,
            }
        })?;
    transcribe::transcribe(&config.gateway, &model, &audio)
        .map(Some)
        .map_err(|error| Failure {
            state: if error.model_unavailable {
                State::NoModel
            } else {
                State::Failed
            },
            detail: error.detail,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cancelled_take_can_be_undone_until_the_session_locks() {
        use std::io::{Read as _, Write as _};
        use std::os::unix::net::{UnixListener, UnixStream};
        use std::sync::atomic::{AtomicBool, Ordering};

        let socket =
            std::env::temp_dir().join(format!("dictation-undo-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let locked = Arc::new(AtomicBool::new(false));
        let lock = Arc::clone(&locked);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let _ = stream.read(&mut [0; 64]);
                let _ = write!(stream, "{{\"locked\":{}}}", lock.load(Ordering::SeqCst));
            }
        });
        let daemon = |undo| {
            let config = Config::from_parts(std::path::Path::new("/nonexistent"), None).unwrap();
            let deliverer = Deliverer::aimed_at("0x1", socket.clone());
            let mut daemon = Daemon::new(config, deliverer, std::sync::mpsc::channel().0);
            let (observer, stream) = UnixStream::pair().unwrap();
            daemon.feedback.subscribe(stream, undo);
            daemon.phase = Phase::Recognising(Spoken {
                id: 1,
                _audio: Arc::default(),
            });
            (daemon, observer)
        };

        let (mut plain, _observer) = daemon(false);
        assert_eq!(plain.command(Command::Cancel), "idle");
        assert_eq!(plain.command(Command::Undo), "idle");

        let (mut daemon, _observer) = daemon(true);
        assert_eq!(daemon.command(Command::Cancel), "cancelled");
        assert_eq!(daemon.command(Command::Undo), "recognising");
        assert!(matches!(&daemon.phase, Phase::Recognising(take) if take.id == 1) && daemon.undone);

        daemon.command(Command::Cancel);
        locked.store(true, Ordering::SeqCst);
        assert_eq!(daemon.command(Command::Undo), "idle");
        assert!(daemon.held.is_none());
        let _ = std::fs::remove_file(&socket);
    }

    #[test]
    fn streaming_delta_never_duplicates_committed_words() {
        assert_eq!(streaming_delta("", "Hello", false), StreamingDelta::Wait);

        assert_eq!(
            streaming_delta("", "A quick round fo", false),
            StreamingDelta::Emit {
                delta: "A quick round".into(),
                space_before: true,
                next: "A quick round".into(),
            }
        );

        assert_eq!(
            streaming_delta(
                "A quick round",
                "A quick round fox jumps over the lady",
                false
            ),
            StreamingDelta::Emit {
                delta: " fox jumps over the".into(),
                space_before: false,
                next: "A quick round fox jumps over the".into(),
            }
        );

        assert_eq!(
            streaming_delta(
                "A quick round fox jumps over the",
                "A quick round fox jumps over the lady",
                true
            ),
            StreamingDelta::Emit {
                delta: " lady".into(),
                space_before: false,
                next: "A quick round fox jumps over the lady".into(),
            }
        );

        assert_eq!(
            streaming_delta("a quick", "A quick brown fox", false),
            StreamingDelta::Emit {
                delta: " brown".into(),
                space_before: false,
                next: "A quick brown".into(),
            }
        );
        assert_eq!(
            streaming_delta("hello world", "Hello, world", true),
            StreamingDelta::Wait
        );
        assert_eq!(
            streaming_delta("A quick brown", "A quick brown", true),
            StreamingDelta::Wait
        );

        assert_eq!(
            streaming_delta("I cannot", "I can not believe", false),
            StreamingDelta::Diverged
        );
        assert_eq!(
            streaming_delta("A quick fox", "A quick round fox jumps", false),
            StreamingDelta::Diverged
        );
    }

    #[test]
    fn focus_loss_mid_take_copies_without_retyping_committed_words() {
        let mut committed = "A quick".to_owned();
        let mut direct_typing = Some(false);
        let mut typed = Vec::new();
        let mut copied = Vec::new();

        let state = finish_streaming_take(
            &mut committed,
            &mut direct_typing,
            Ok(Some("A quick brown fox".to_owned())),
            |delta, space| {
                typed.push((delta.to_owned(), space));
                Outcome::Typed
            },
            |text| {
                copied.push(text.to_owned());
                Outcome::Copied
            },
        );

        assert!(matches!(state, Ok(State::Copied)));
        assert!(typed.is_empty());
        assert_eq!(copied, vec!["A quick brown fox"]);
    }

    #[test]
    fn final_divergence_does_not_retype_and_copies_full_transcript() {
        let mut committed = "I cannot".to_owned();
        let mut direct_typing = Some(true);
        let mut typed = Vec::new();
        let mut copied = Vec::new();

        let state = finish_streaming_take(
            &mut committed,
            &mut direct_typing,
            Ok(Some("I can not believe".to_owned())),
            |delta, space| {
                typed.push((delta.to_owned(), space));
                Outcome::Typed
            },
            |text| {
                copied.push(text.to_owned());
                Outcome::Copied
            },
        );

        assert!(matches!(state, Ok(State::Copied)));
        assert_eq!(direct_typing, Some(false));
        assert!(typed.is_empty());
        assert_eq!(copied, vec!["I can not believe"]);
    }
}
