import { useEffect, useRef, useState } from "react";
import {
  AudioLines,
  Check,
  FileAudio,
  Play,
  RefreshCw,
  Search,
  Upload,
} from "lucide-react";
import type { HostSession } from "../sdk";
import "./voice.css";
import { VoiceRecorder } from "./VoiceRecorder";
import {
  VoiceApi,
  MAX_AUDIO,
  sha256,
  type Hit,
  type Job,
  type Original,
  type PreparedAudio,
  type TranscriptResponse,
  type VoicePointer,
} from "./voice-api";

function clock(ms: number) {
  return `${Math.floor(ms / 60000)}:${String(Math.floor(ms / 1000) % 60).padStart(2, "0")}`;
}

export function Voice({ session }: { session: HostSession }) {
  const [api] = useState(() => new VoiceApi(session));
  const [busy, setBusy] = useState(false);
  const [capturing, setCapturing] = useState(false);
  const [notice, setNotice] = useState(
    "Choose a recording or capture a new voice note.",
  );
  const [error, setError] = useState<string | null>(null);
  const [file, setFile] = useState<Blob | null>(null);
  const [fileName, setFileName] = useState("");
  const [language, setLanguage] = useState<"en" | "ru">("en");
  const [pointers, setPointers] = useState<VoicePointer[]>([]);
  const [selected, setSelected] = useState<string | null>(null);
  const [original, setOriginal] = useState<Original | null>(null);
  const [job, setJob] = useState<Job | null>(null);
  const [result, setResult] = useState<TranscriptResponse | null>(null);
  const [edits, setEdits] = useState<string[] | null>(null);
  const [revision, setRevision] = useState(1);
  const [query, setQuery] = useState("");
  const [hits, setHits] = useState<Hit[] | null>(null);
  const [lastCursor, setLastCursor] = useState("");
  const prepared = useRef<PreparedAudio | null>(null);
  const editRequest = useRef<string | null>(null);
  const audio = useRef<HTMLAudioElement>(null);
  const interval = useRef<{ start: number; end: number } | null>(null);
  const storageKey = `remnexa.voice-pointers.v1.${session.member}`;
  useEffect(() => {
    try {
      const raw = localStorage.getItem(storageKey);
      const stored: unknown = raw && raw.length <= 10000 ? JSON.parse(raw) : [];
      if (Array.isArray(stored))
        setPointers(
          stored
            .filter(
              (p): p is VoicePointer =>
                typeof p?.id === "string" &&
                /^[a-zA-Z0-9_-]{1,64}$/.test(p.id) &&
                Number.isInteger(p.revision) &&
                p.revision > 0,
            )
            .slice(-20),
        );
    } catch {
      setError(
        "Local navigation history is unavailable. Server originals are unaffected.",
      );
    }
    return () => {
      api.close();
      audio.current?.pause();
    };
  }, [api, storageKey]);
  function remember(id: string, version: number) {
    setPointers((previous) => {
      const next = [
        ...previous.filter((p) => p.id !== id),
        { id, revision: version },
      ].slice(-20);
      try {
        localStorage.setItem(storageKey, JSON.stringify(next));
      } catch {
        setError(
          "Original saved, but local navigation history could not be saved.",
        );
      }
      return next;
    });
  }
  async function run(work: () => Promise<void>) {
    setBusy(true);
    setError(null);
    try {
      await work();
    } catch (error) {
      if (!api.closed)
        setError(
          error instanceof Error
            ? error.message
            : "Voice operation unavailable. Retry after checking the connection.",
        );
    } finally {
      if (!api.closed) setBusy(false);
    }
  }
  function chooseFile(data: Blob, name: string) {
    if (data.size < 1 || data.size > MAX_AUDIO) {
      setError("Choose a nonempty audio file up to 32 MiB.");
      return;
    }
    const type = data.type.split(";")[0];
    const extension = name.split(".").pop()?.toLowerCase();
    const media = [
      "audio/wav",
      "audio/x-wav",
      "audio/mpeg",
      "audio/webm",
    ].includes(type ?? "")
      ? type === "audio/x-wav"
        ? "audio/wav"
        : type
      : (
          { wav: "audio/wav", mp3: "audio/mpeg", webm: "audio/webm" } as Record<
            string,
            string
          >
        )[extension ?? ""];
    if (!media) {
      setError(
        "Choose WAV, MP3 or WebM audio. Other formats are not supported here.",
      );
      return;
    }
    prepared.current = null;
    setFile(data.slice(0, data.size, media));
    setFileName(name);
    setError(null);
    setNotice("Draft ready · not saved. Submit explicitly to retain it.");
  }
  async function load(id: string, version = 1) {
    audio.current?.pause();
    interval.current = null;
    setSelected(id);
    setResult(null);
    setEdits(null);
    setOriginal(null);
    setJob(null);
    const source = await api.request<Original>(api.path(id));
    setOriginal(source);
    if (source.state !== "ready") {
      setNotice(
        "Original upload is incomplete. No complete recording is available.",
      );
      return;
    }
    const current = await api.request<Job>(`${api.path(id)}/request`, "PUT");
    setJob(current);
    if (current.status === "completed")
      await readTranscript(id, Math.max(version, current.revision ?? 1));
    setNotice(
      "Original loaded from PostgreSQL. Speech processing is shown separately.",
    );
  }
  async function readTranscript(id: string, version: number) {
    const next = await api.request<TranscriptResponse>(
      `${api.path(id)}/transcripts/${version}`,
    );
    setResult(next);
    setRevision(next.transcript.revision);
    setEdits(null);
    editRequest.current = null;
  }
  async function save() {
    if (!file) return;
    await run(async () => {
      if (!prepared.current)
        prepared.current = {
          id: crypto.randomUUID(),
          file,
          manifest: {
            size: file.size,
            media_type: file.type,
            language,
            sha256: await sha256(await file.arrayBuffer()),
            captured_at: new Date().toISOString(),
          },
        };
      const draft = prepared.current;
      const saved = await api.upload(draft, setNotice);
      setSelected(draft.id);
      setOriginal(saved);
      setResult(null);
      setJob(null);
      remember(draft.id, 1);
      const next = await api.request<Job>(
        `${api.path(draft.id)}/request`,
        "PUT",
      );
      setJob(next);
      prepared.current = null;
      setFile(null);
      setFileName("");
      setNotice(
        "Original saved and verified. Transcription queued; run the local processor below.",
      );
    });
  }
  async function process() {
    if (!selected) return;
    await run(async () => {
      if (job?.status === "failed" || job?.status === "unavailable")
        setJob(await api.request<Job>(`${api.path(selected)}/retry`, "POST"));
      setNotice(
        "Local speech processor is running. Your original is already saved.",
      );
      const next = await api.request<Job>(
        `${api.path(selected)}/process`,
        "POST",
      );
      setJob(next);
      if (next.status === "completed") {
        await readTranscript(selected, next.revision ?? 1);
        remember(selected, next.revision ?? 1);
        setNotice("Transcription saved. Review it against the original audio.");
      } else if (next.status === "unavailable")
        setNotice(
          "ASR unavailable. Configure local_speech on the server; the original remains available.",
        );
      else if (next.status === "failed")
        setNotice(
          `Transcription failed: ${next.error}. Original preserved. Check the file and retry if appropriate.`,
        );
      else
        setNotice(
          "The shared worker processed another queued job or has an active lease. Refresh this recording or run the next queued job.",
        );
    });
  }
  async function search(after = "") {
    await run(async () => {
      const found = await api.request<Hit[]>(
        `/api/voice-search?query=${encodeURIComponent(query)}&after=${encodeURIComponent(after)}`,
      );
      setHits(found);
      setLastCursor(found.at(-1)?.hit.audio.ref ?? "");
    });
  }
  function play(start: number, end: number) {
    const player = audio.current;
    if (!player) return;
    interval.current = { start: start / 1000, end: end / 1000 };
    const begin = () => {
      player.currentTime = start / 1000;
      void player
        .play()
        .catch(() =>
          setError(
            "Playback could not start. Use the original audio controls or refresh access.",
          ),
        );
    };
    if (player.readyState >= 1) begin();
    else {
      player.addEventListener("loadedmetadata", begin, { once: true });
      player.load();
    }
  }
  async function correct() {
    if (!selected || !result || !edits) return;
    await run(async () => {
      editRequest.current ??= crypto.randomUUID();
      const saved = await api.request<TranscriptResponse>(
        `${api.path(selected)}/corrections`,
        "POST",
        {
          expected_revision: result.transcript.revision,
          request_id: editRequest.current,
          segments: result.transcript.result.segments.map((segment, i) => ({
            ...segment,
            text: edits[i],
          })),
        },
      );
      setResult(saved);
      setRevision(saved.transcript.revision);
      setEdits(null);
      editRequest.current = null;
      remember(selected, saved.transcript.revision);
      setNotice(
        "Correction saved as a new revision. The earlier transcript and original audio remain unchanged.",
      );
    });
  }
  return (
    <section className="voice-workspace" aria-label="Voice memory">
      <div className="voice-intro">
        <div>
          <span className="eyebrow">VOICE / ORIGINALS & EVIDENCE</span>
          <h2>Every word, with its source.</h2>
          <p>Record a note. Keep the original. Find the exact moment.</p>
        </div>
        <span className="voice-local">
          <AudioLines size={17} /> Local speech processing
        </span>
      </div>
      <div className="voice-grid">
        <div className="panel voice-compose">
          <h3>Capture a voice note</h3>
          <p>
            Recording starts only when you ask. Drafts are discarded when you
            leave this view.
          </p>
          <label htmlFor="voice-language">Spoken language</label>
          <select
            id="voice-language"
            disabled={busy || capturing || prepared.current !== null}
            value={language}
            onChange={(e) => setLanguage(e.target.value as "en" | "ru")}
          >
            <option value="en">English</option>
            <option value="ru">Russian</option>
          </select>
          <VoiceRecorder
            onActive={(active) => {
              setCapturing(active);
              if (active) {
                setFile(null);
                setFileName("");
              }
            }}
            disabled={busy || prepared.current !== null}
            onAudio={(data) => chooseFile(data, "Microphone recording.webm")}
            onError={setError}
          />
          <label className="voice-upload" htmlFor="voice-file">
            <Upload size={20} />
            <strong>Or choose an existing recording</strong>
            <span>WAV, MP3, WebM · up to 32 MiB / 10 minutes</span>
          </label>
          <input
            id="voice-file"
            aria-label="Audio file"
            type="file"
            accept=".wav,.mp3,.webm,audio/wav,audio/mpeg,audio/webm"
            disabled={busy || capturing || prepared.current !== null}
            onChange={(e) => {
              const chosen = e.target.files?.[0];
              if (chosen) chooseFile(chosen, chosen.name);
              e.target.value = "";
            }}
          />
          {file && (
            <div className="voice-draft">
              <FileAudio size={20} />
              <div>
                <strong>{fileName}</strong>
                <small>
                  {(file.size / 1024).toFixed(1)} KiB · unsaved draft
                </small>
              </div>
            </div>
          )}
          <button
            className="primary"
            disabled={busy || capturing || !file}
            onClick={() => void save()}
          >
            <Upload size={15} />
            {prepared.current
              ? "Retry original upload"
              : "Save original & queue transcript"}
          </button>
          {file && !busy && (
            <button
              className="secondary"
              onClick={() => {
                prepared.current = null;
                setFile(null);
                setFileName("");
                setError(null);
                setNotice(
                  "Local draft discarded. Uploaded parts remain on the server for explicit operator cleanup.",
                );
              }}
            >
              Discard local draft
            </button>
          )}
          <p className="voice-small">
            Microphone capture stops after 5 minutes. No audio is recorded in
            the background.
          </p>
          <h3>Saved recording pointers</h3>
          <p className="voice-small">
            Last 20 pointers on this browser. Originals and transcript versions
            are stored on the server.
          </p>
          {!pointers.length && <p>No saved recordings yet.</p>}
          <div className="voice-library">
            {pointers.map((p, index) => (
              <button
                key={p.id}
                className={selected === p.id ? "selected" : ""}
                disabled={busy}
                onClick={() => void run(() => load(p.id, p.revision))}
              >
                <FileAudio size={17} />
                <span>
                  Recording {index + 1}
                  <small>
                    {p.id.slice(0, 8)} · revision {p.revision}
                  </small>
                </span>
              </button>
            ))}
          </div>
        </div>
        <div className="panel voice-reader">
          <div className="panel-heading">
            <div>
              <span className="eyebrow">SOURCE REVIEW</span>
              <h3>Original & transcript</h3>
            </div>
            {selected && (
              <button
                className="secondary"
                disabled={busy}
                onClick={() =>
                  void run(() =>
                    load(selected, result?.transcript.revision ?? 1),
                  )
                }
              >
                <RefreshCw size={14} />
                Refresh
              </button>
            )}
          </div>
          <p role="status" className="voice-notice">
            {busy && <span className="tiny-dot" />}
            {notice}
          </p>
          {error && (
            <p role="alert" className="voice-error">
              {error}
            </p>
          )}
          {original?.state === "ready" && selected ? (
            <>
              <div className="voice-receipt">
                <Check size={17} />
                <span>
                  Original bytes verified ·{" "}
                  {(original.manifest.size / 1024).toFixed(1)} KiB
                </span>
                <b>ASR: {job?.status ?? "not queued"}</b>
              </div>
              <audio
                ref={audio}
                key={selected}
                controls
                preload="metadata"
                src={api.audio(selected)}
                aria-label="Original audio"
                onError={() =>
                  setError(
                    "Original playback unavailable. Refresh your session or check browser codec support.",
                  )
                }
                onTimeUpdate={() => {
                  if (
                    audio.current &&
                    interval.current &&
                    audio.current.currentTime >= interval.current.end
                  ) {
                    audio.current.pause();
                    interval.current = null;
                  }
                }}
              />
              {job && job.status !== "completed" && (
                <button
                  className="primary"
                  disabled={
                    busy || (job.attempts >= 3 && job.status !== "processing")
                  }
                  onClick={() => void process()}
                >
                  <AudioLines size={16} />
                  {job.status === "failed" || job.status === "unavailable"
                    ? "Retry transcription"
                    : "Process queued audio"}
                </button>
              )}
              <details className="voice-evidence">
                <summary>Original evidence reference</summary>
                <pre>{JSON.stringify(original.evidence, null, 2)}</pre>
              </details>
            </>
          ) : (
            <div className="voice-empty">
              <AudioLines size={38} />
              <h3>Your audio stays connected to its words.</h3>
              <p>
                Save a recording or open a saved pointer. Processing never
                replaces the original.
              </p>
            </div>
          )}
          {result && (
            <div className="voice-transcript">
              <div className="voice-transcript-heading">
                <h3>Transcript · revision {result.transcript.revision}</h3>
                <span>
                  {result.transcript.origin === "asr"
                    ? "Model transcript · review required"
                    : "Explicit source correction"}
                </span>
              </div>
              <p className="voice-small">
                {result.transcript.result.processor.model_name} ·{" "}
                {result.transcript.result.language.toUpperCase()} · speaker
                identity unknown · timestamps estimated
              </p>
              {result.transcript.result.segments.map((segment, i) => (
                <article className="voice-segment" key={i}>
                  <button
                    className="voice-time"
                    disabled={busy}
                    aria-label={`Play segment ${i + 1}`}
                    onClick={() => play(segment.start_ms, segment.end_ms)}
                  >
                    <Play size={13} />
                    {clock(segment.start_ms)}–{clock(segment.end_ms)}
                  </button>
                  {edits ? (
                    <textarea
                      aria-label={`Correct segment ${i + 1}`}
                      maxLength={4096}
                      disabled={busy || editRequest.current !== null}
                      value={edits[i]}
                      onChange={(e) =>
                        setEdits(
                          edits.map((text, index) =>
                            i === index ? e.target.value : text,
                          ),
                        )
                      }
                    />
                  ) : (
                    <p>{segment.text}</p>
                  )}
                </article>
              ))}
              {!edits ? (
                <button
                  className="secondary"
                  disabled={busy}
                  onClick={() =>
                    setEdits(
                      result.transcript.result.segments.map((s) => s.text),
                    )
                  }
                >
                  Correct transcript
                </button>
              ) : (
                <button
                  className="primary"
                  disabled={busy || edits.some((t) => !t.trim())}
                  onClick={() => void correct()}
                >
                  Save correction as new revision
                </button>
              )}
              <div className="voice-version">
                <label htmlFor="transcript-revision">Read version</label>
                <input
                  id="transcript-revision"
                  type="number"
                  min={1}
                  max={2147483647}
                  value={revision}
                  onChange={(e) => setRevision(Number(e.target.value))}
                />
                <button
                  className="secondary"
                  disabled={busy || !Number.isInteger(revision) || revision < 1}
                  onClick={() =>
                    selected &&
                    void run(() => readTranscript(selected, revision))
                  }
                >
                  Open revision
                </button>
              </div>
              <details className="voice-evidence">
                <summary>Transcript evidence reference</summary>
                <pre>{JSON.stringify(result.evidence, null, 2)}</pre>
              </details>
            </div>
          )}
        </div>
      </div>
      <section className="panel voice-search">
        <div>
          <span className="eyebrow">FIND THE SOURCE</span>
          <h3>Search your transcripts</h3>
          <p>
            Exact text matching in the latest accessible revisions. Semantic
            search is not enabled.
          </p>
        </div>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            void search();
          }}
        >
          <label htmlFor="voice-query">Words to find</label>
          <div>
            <input
              id="voice-query"
              value={query}
              minLength={2}
              maxLength={128}
              placeholder="For example: delivery"
              onChange={(e) => {
                setQuery(e.target.value);
                setHits(null);
                setLastCursor("");
              }}
            />
            <button
              className="primary"
              disabled={busy || query.trim().length < 2}
            >
              <Search size={16} />
              Search words
            </button>
          </div>
        </form>
        {hits?.length === 0 && (
          <p>No matching segments in this page of accessible transcripts.</p>
        )}
        {hits?.map((hit) => (
          <button
            className="voice-search-hit"
            key={`${hit.local_id}-${hit.hit.segment_index}`}
            disabled={busy}
            onClick={() =>
              void run(async () => {
                await load(hit.local_id, Number(hit.hit.transcript.revision));
                setNotice(
                  `Source opened at ${clock(hit.hit.segment.start_ms)}. Play the matching segment below.`,
                );
                requestAnimationFrame(() =>
                  play(hit.hit.segment.start_ms, hit.hit.segment.end_ms),
                );
              })
            }
          >
            <Play size={16} />
            <span>
              {hit.hit.segment.text}
              <small>
                {clock(hit.hit.segment.start_ms)} · revision{" "}
                {hit.hit.transcript.revision} · exact original reference
              </small>
            </span>
          </button>
        ))}
        {lastCursor && (
          <button
            className="secondary"
            disabled={busy}
            onClick={() => void search(lastCursor)}
          >
            Search next page
          </button>
        )}
      </section>
    </section>
  );
}
