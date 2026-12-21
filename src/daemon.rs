//! The daemon: one take at a time, from the key press to the words placed.

use crate::config::Config;
use crate::consent;
use crate::control::{self, Command, Request};
use crate::deliver::{Deliverer, Outcome};
use crate::feedback::{Feedback, State};
use crate::record::Recording;
use crate::{streaming, transcribe, wav};
use std::os::unix::fs::PermissionsExt as _;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

const HOLD: Duration = Duration::from_millis(400);
const PAUSE: Duration = Duration::from_millis(1500);
const LEVEL_INTERVAL: Duration = Duration::from_millis(40);
const PAUSE_INTERVAL: Duration = Duration::from_millis(200);
const MIC_TIMEOUT: Duration = Duration::from_secs(2);
const NO_SPEECH: Duration = Duration::from_secs(8);
const PARTIAL_FLUSH: Duration = Duration::from_millis(450);
const PERMISSION_TIMEOUT: Duration = Duration::from_secs(120);

enum Phase {
    Idle,
    Asking(Instant),
    Listening(Recording, bool),
    Streaming(StreamingTake),
    Recognising { discard: bool },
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
    Heard(Result<Option<String>, Failure>),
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
    let mut daemon = Daemon {
        config: config.clone(),
        phase: Phase::Idle,
        pause: wav::Pause::new(PAUSE),
        next_pause: Instant::now(),
        speech: wav::SpeechWait::new(Instant::now(), NO_SPEECH),
        feedback: Feedback::default(),
        deliverer,
        events,
        stream_id: 0,
    };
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
    stream_id: u64,
}

impl Daemon {
    fn serve(&mut self, rx: &Receiver<Event>) {
        loop {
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
            match rx.recv_timeout(wait) {
                Ok(Event::Request(Request::Command(command, reply))) => {
                    let answer = self.command(command);
                    let _ = reply.send(answer);
                }
                Ok(Event::Request(Request::Subscribe(stream))) => self.feedback.subscribe(stream),
                Ok(Event::Heard(result)) => self.heard(result),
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
            (Command::Cancel, Phase::Recognising { .. }) => {
                self.phase = Phase::Recognising { discard: true };
                self.feedback.show(State::Idle);
                "cancelling".into()
            }
            (_, Phase::Recognising { discard: true }) => "cancelling".into(),
            (_, Phase::Recognising { discard: false }) => "recognising".into(),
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
            (Command::Cancel, Phase::Listening(..)) => {
                self.discard_recording();
                self.feedback.show(State::Idle);
                "idle".into()
            }
            (
                Command::Start | Command::Release | Command::Allow | Command::Deny,
                Phase::Listening(..),
            ) => "listening".into(),
            (_, Phase::Idle) => "idle".into(),
        }
    }

    fn streaming_command(&mut self, command: Command) -> String {
        let Phase::Streaming(take) = &mut self.phase else {
            return "idle".into();
        };
        if matches!(command, Command::Cancel) {
            self.phase = Phase::Idle;
            self.feedback.show(State::Idle);
            return "idle".into();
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

    fn discard_recording(&mut self) {
        if let Phase::Listening(recording, _) = std::mem::replace(&mut self.phase, Phase::Idle) {
            recording.cancel();
        }
    }

    fn listen(&mut self, hands_free: bool) -> String {
        if self
            .config
            .disabled
            .as_ref()
            .is_some_and(|marker| marker.exists())
        {
            self.feedback.show(State::Disabled);
            return "disabled".into();
        }
        if !consent::given(self.config.consent.as_deref()) {
            self.phase = Phase::Asking(Instant::now() + PERMISSION_TIMEOUT);
            self.feedback.show(State::Permission);
            return "asking".into();
        }
        if self.config.model.is_none()
            && self
                .config
                .use_inference
                .as_ref()
                .is_none_or(|marker| !marker.exists())
            && let Some(runtime) = self.config.runtime.parent()
        {
            match streaming::Control::connect(runtime, hands_free, self.config.max_seconds as u8) {
                Ok(Some((control, reader))) => {
                    self.stream_id = self.stream_id.wrapping_add(1);
                    let id = self.stream_id;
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
                        && transcribe::model(None, &self.config.inference).is_err() =>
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
        let Phase::Listening(recording, _) =
            std::mem::replace(&mut self.phase, Phase::Recognising { discard: false })
        else {
            return "idle".into();
        };
        self.feedback.show(State::Transcribing);
        let config = self.config.clone();
        let events = self.events.clone();
        std::thread::spawn(move || {
            let _ = events.send(Event::Heard(recognise(recording, &config)));
        });
        "recognising".into()
    }

    fn heard(&mut self, result: Result<Option<String>, Failure>) {
        let discard = matches!(self.phase, Phase::Recognising { discard: true });
        self.phase = Phase::Idle;
        if discard {
            return;
        }
        let state = match result {
            Ok(Some(text)) if !text.is_empty() => match self.deliverer.deliver(&text) {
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
        let state = finish_streaming_take(
            &mut take.committed,
            &mut take.direct_typing,
            result,
            |delta, space| self.deliverer.commit_chunk(delta, space),
            |text| self.deliverer.copy_only(text),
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

fn needs_space_before(text: &str) -> bool {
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

fn recognise(recording: Recording, config: &Config) -> Result<Option<String>, Failure> {
    let bytes = recording.finish().map_err(|detail| Failure {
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
    use super::{Outcome, State, StreamingDelta, finish_streaming_take, streaming_delta};

    #[test]
    fn streaming_delta_commits_completed_words_and_flushes_tail() {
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
    }

    #[test]
    fn streaming_delta_handles_case_and_punctuation_revision_without_duplicating() {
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
    }

    #[test]
    fn streaming_delta_stops_instead_of_duplicating_on_split_or_inserted_words() {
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
    fn streaming_delta_flushes_single_word_on_pause_or_final() {
        assert_eq!(
            streaming_delta("", "Hello", true),
            StreamingDelta::Emit {
                delta: "Hello".into(),
                space_before: true,
                next: "Hello".into(),
            }
        );
        assert_eq!(
            streaming_delta("Hel", "Hello", true),
            StreamingDelta::Emit {
                delta: "lo".into(),
                space_before: false,
                next: "Hello".into(),
            }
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
