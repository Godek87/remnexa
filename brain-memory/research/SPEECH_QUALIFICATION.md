# Speech qualification — 2026-10-23

This is a reproducible local alpha measurement, not a general accuracy claim.
Originals, HTTP receipts, job storage, revision recovery and erasure use real
PostgreSQL. Recognition uses the actual local CPU provider, not fixed transcripts.
Only synthetic speech is used; no customer's microphone or recording was captured.

## Reproducible runtime

- macOS arm64; CPU-only whisper.cpp v1.8.7, commit
  `48f628a84833905ee4a0658ee6d4a5c915ce1997`.
- `ggerganov/whisper.cpp`, `ggml-base.bin`, revision
  `5359861c739e955e79d9a303bcbc70fb988958b1`.
- FFmpeg/ffprobe 8.1.1; mono 16 kHz signed-16 PCM normalization of a private copy.
- Four CPU threads, one concurrent inference per provider, 30-second probe/decode
  budgets and 180-second inference timeout. No GPU, paid provider or runtime download.
- Chrome `155.0.8059.85`, Node `24.15`, real MediaRecorder/WebM for browser tests.

The [machine-readable artifact](speech-measurements-2026-10-23.json) records runtime,
model and executable hashes, text, intervals, original digests and measured latency.
Runtime/model bytes and private configuration stay outside Git. The fixture
[README](../tests/fixtures/speech/README.md) documents reproduction.

```sh
cd brain-memory
uv run --frozen python -m research.qualify_speech \
  --config /absolute/private/local-speech-config.json \
  --output /absolute/private/speech-measurements.json
cd web
REMNEXA_TEST_SPEECH_CONFIG=/absolute/private/local-speech-config.json npm test
```

Use the module invocation: the harness shares typed integration helpers under
`tests`. The config is a `LocalSpeechConfig` object, not a complete server config.
No tests are skipped when PostgreSQL or the required speech provider is missing.

## Measured samples

The five fixtures were made with macOS synthetic Samantha/Milena/Daniel voices at
150 words/minute. Noise is seeded additive integer noise in [-700, 700]. This is
not a varied corpus of people, accents, devices or room acoustics.

| Fixture | Result | Reference words | Word errors / WER | Adapter elapsed | Audio duration | First/last boundary error |
|---|---|---:|---|---:|---:|---:|
| English WAV | completed | 14 | 0 / 0.00 | 704 ms | 5,466 ms | 1 / 22 ms |
| Russian WAV | completed | 11 | 0 / 0.00 | 955 ms | 6,338 ms | 4 / 11 ms |
| Two synthetic voices | completed | 26 | 1 / 0.03846 | 652 ms | 11,080 ms | 1 / 38 ms |
| Noisy English WAV | completed | 14 | 0 / 0.00 | 593 ms | 5,466 ms | 1 / 18 ms |
| Four seconds of silence | failed; original retained | 0 | not defined | not qualified | 4,000 ms | not qualified |

WER normalizes case/punctuation and Russian е/ё. The two-voice sample recognized
“I check” for the reference “I checked”. No speaker identity or diarization is
claimed; speaker fields remain unknown. Boundary measurements compare the first
and last model interval to the synthetic signal envelope above amplitude 512.
They are not independently labelled word alignment or conversational timing accuracy.

All four completed cases retained byte-identical originals and exact transcript
revisions after constructing a fresh server runtime. Correction/restart/erasure
checks passed. Silence produced a raw `[BLANK_AUDIO]` interval extending beyond the
recording; strict validation rejected it instead of publishing fabricated speech.

## Browser path

Four new scenarios pass with the real provider:

1. Lost upload acknowledgement → retry exact chunks → recognize WAV → play exact
   original → correct to revision 2 → search the correction → reload → read
   revision 1 → deny another member. Responsive width also checked at 390 px.
2. Explicit microphone permission → real Chrome MediaRecorder → WebM/Opus original
   → recognize locally → play a referenced segment. Chrome's test microphone is a
   synthetic file, not a physical microphone or a user's voice.
3. Actual denied browser microphone permission; malformed RIFF container produces
   failed ASR, retains the verified bytes and never shows a successful transcript.
4. Interrupted microphone and sign-out stop tracks and discard unsubmitted audio.

The test microphone contains a complete synthetic utterance plus ten seconds of
silence. An earlier test loop cut a repeated utterance at 7,140 ms; Whisper returned
7,160 ms as its final interval. The unmodified strict validator refused that result.
The complete-utterance fixture fixes the qualification input, **not** the underlying
model's clipped-utterance limitation. Valid recordings can still fail this check;
their originals remain available. We did not silently clamp timestamps or weaken
the provider test that rejects out-of-range segments.

## Regression and scope

Full local gates: **63 Python tests**, **39 integration tests** (subset of 63),
**15 Chrome scenarios** (11 existing + 4 voice), strict mypy on **114 source files**,
Ruff on **135 formatted files** in the development worktree and **136** in main's
local tree. TypeScript and both Vite builds pass. Exact commands
and output are in the [delivery report](../../openspec/changes/add-memory-voice-transcripts/CODEX_REPORT.md).
Deterministic test providers are used separately for race, ACL and fault injection;
they are not counted as speech recognition measurements.

Not qualified: MP3 decoding, arbitrary languages/accents, spontaneous or clipped
speech accuracy, human speaker identity, word alignment, long recordings at scale,
Safari/Firefox/mobile capture, hostile-media OS isolation, multi-process scheduling,
semantic transcript understanding or offline archive restoration. A WAV/WebM passing
this fixture set does not certify all files of that format.
