# Synthetic speech qualification fixtures

Generated locally with macOS `say`, rate 150: Samantha (English), Milena (Russian),
Daniel (second English voice). No real person/customer recording. PCM WAV, mono
16 kHz signed 16-bit. `two-speakers` concatenates the two English recordings with
one second of digital silence. `noisy` adds deterministic uniform samples [-700,700]
with Python Random seed 20261023 to the English waveform. `silence` is four seconds
of zero PCM, which exposed an out-of-duration `[BLANK_AUDIO]` ASR segment; the
adapter rejects it rather than storing it as speech.

References and original SHA-256 are in cases.json. Speech boundary references use
first/last sample amplitude >512 in the clean synthetic waveform, not linguistic
word alignment or human annotation. The two-voice test does not establish diarization.

Run `uv run --frozen python -m research.qualify_speech --config /private/speech.json
--output /private/measurements.json` with the explicitly installed/pinned runtime.
No model is downloaded by this harness. A missing runtime fails, not skips.
WER lowercases, strips punctuation and treats Russian ё/е identically. This tiny
fixture is a reproducible smoke test, not accuracy on real meetings or production speech.
