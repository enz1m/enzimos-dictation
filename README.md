# enzimOS Dictation

Local speech-to-text for a compatible Wayland desktop.
Hold **Super + H**, speak, and release to copy your words and insert them where
you are typing. Tap **Super + H** or open **Dictation** from the app launcher to
listen hands-free. The take ends after a pause in speech or when you tap the shortcut. Dictation uses the local
streaming English speech service when installed and running. The fallback is
the local AI service (`enzimos-inference-service`: Whisper base on whisper.cpp by
default, or Parakeet TDT or Moonshine on sherpa-onnx when chosen) through
`enzimos-ai-gateway`; nothing is sent to the cloud.

<p align="center">
  <a href="docs/screenshots/listening.webp"><img src="docs/screenshots/listening.webp" width="720" alt="The dictation indicator listening at the top of the screen while a note is open in Text"></a>
  <br><sub>Listening while you type in Text</sub>
</p>

```sh
enzimos-dictation daemon        # one per session (enzimos-dictation.service)
enzimos-dictation press|release # the dictation key, as the desktop binds it
enzimos-dictation start|stop|toggle|cancel|status  # start and toggle listen hands-free
```

The enzimOS desktop starts the service through `enzimos-session-ready.target`. A command
starts the daemon when none runs. `$XDG_CONFIG_HOME/enzimos/dictation.json`
may set an explicit `model` to use the inference service directly. The
**Streaming English** switch in Settings → Agents → Voice Typing controls
whether Dictation prefers the streaming service for new takes. Without that
setting, the inference fallback uses its configured speech model
(`enzimos-inference-models default ID`, else `whisper-base`). The file also accepts `gateway_socket`,
`inference_socket` and `max_seconds` (at most 60, the speech service's limit).

How it works:

- Consent: the Shell asks whether Dictation may use the microphone on the first take. **Allow microphone** is remembered in
  `$XDG_CONFIG_HOME/enzimos/dictation-consent` and starts the take; **Not now**
  records nothing. Delete that file to be asked again. Cancelling a take while
  it is being recognised discards the transcript.

- Recording: the streaming worker reads PipeWire audio in memory. The
  inference fallback records 16 kHz mono PCM into the private runtime directory
  and drops takes that are too short or too quiet.
- Typing: the daemon asks the compositor to commit text into the focused field
  with `enzui_text_commit_v1`. The compositor admits the installed Dictation
  executable for this request. Fcitx5 and other input methods keep their seat.
  The compositor adds a space when needed. If the focused field uses an
  unsupported input protocol or an IME has an active composition, the user can
  paste the transcript from the clipboard. The same happens when another window
  took the focus after dictation started.
- Feedback: a dedicated Shell indicator presents listening, the live microphone
  level, transcription and completion.
  It has no launcher entry: search, Control Center and Super+H start it.

## Shell feedback

Connect to `$XDG_RUNTIME_DIR/enzimos-dictation/control.sock` and write
`subscribe\n`. The first line reports the current state. Subsequent lines
report state changes and `level N` samples (0–100, at most 25 per second).
States are `idle`, `permission`, `listening`, `transcribing`, `inserted`,
`copied`, `no-microphone`, `no-model`, `nothing-heard`, `disabled`, and
`failed`. A result older than 1.5 seconds is reported as idle to new
subscribers. The Shell replies to a pending permission request over a
separate connection with `allow` or `deny`.

## On and off

Dictation runs with on-device AI. With `dictation-enabled` in
`$XDG_CONFIG_HOME/enzimos`, it also runs while `local-ai-disabled` turns
on-device AI off, and then uses only the streaming speech service.
`dictation-disabled` turns it off in either case.

## Build and test

Requires Linux, Rust 1.95 or newer, PipeWire's `pw-record`, a compatible Shell,
and a configured local speech model through the inference service and AI gateway.
Text insertion needs the compositor's `enzui_text_commit_v1` support. Clipboard
delivery uses wlr data-control or `wl-copy`. Keep the protocol XML in sync
with `protocols/enzui-text-commit-v1.xml` in the compositor fork. A global key
binding must be configured by the desktop; building alone does not bind Super+H.

```sh
cargo build --release --locked
cargo test --locked
cargo clippy --all-targets --locked
cargo fmt --check
```

Tests use generated audio and fixture sockets. They do not open a microphone,
record your desktop or contact cloud services. Installed key handling, microphone
consent and text delivery require a disposable compatible Wayland session.
`deploy/` contains the user service.

## Community

Questions, ideas or something to show? Join the [enzimOS forum](https://forum.enzim.dev).

## License

MIT; see [LICENSE](LICENSE).
