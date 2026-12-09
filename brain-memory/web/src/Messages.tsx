import { useRef, useState } from "react";
import {
  BrainCapture,
  type SubmittedMessage,
  type MessageReceipt,
} from "../sdk";

export function Messages({ sdk }: { sdk: BrainCapture | null }) {
  const [text, setText] = useState("");
  const [receipt, setReceipt] = useState<MessageReceipt | null>(null);
  const [history, setHistory] = useState<MessageReceipt[]>([]);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const pending = useRef<SubmittedMessage | null>(null);
  const identity = useRef({
    identifier: crypto.randomUUID(),
    sent_at: new Date().toISOString(),
  });
  async function save() {
    if (!sdk) return;
    setBusy(true);
    setError(null);
    const revision = (receipt?.original.payload.revision ?? 0) + 1;
    const input = pending.current ?? {
      ...identity.current,
      revision,
      text,
      edited_at: revision > 1 ? new Date().toISOString() : null,
    };
    pending.current = input;
    try {
      const result = await sdk.captureMessage(input);
      setReceipt(result);
      setHistory((old) => [
        ...old.filter(
          (r) =>
            r.original.payload.revision !== result.original.payload.revision,
        ),
        result,
      ]);
      pending.current = null;
    } catch (error) {
      setError(
        error instanceof Error
          ? error.message
          : "Message not confirmed. Retry the same revision.",
      );
    } finally {
      setBusy(false);
    }
  }
  return (
    <section
      className="panel memory-panel message-panel"
      aria-label="Explicit message memory"
    >
      <div className="panel-heading">
        <div>
          <span className="eyebrow">ORIGINAL CONTENT</span>
          <h2>Keep the exact words.</h2>
        </div>
      </div>
      <p>
        Explicit personal notes with immutable revisions. Nothing is captured
        while you type. Drafts remain in this page until you submit them.
      </p>
      <label htmlFor="memory-message">Message to retain</label>
      <textarea
        id="memory-message"
        value={text}
        maxLength={12000}
        rows={5}
        disabled={busy || pending.current !== null}
        onChange={(event) => setText(event.target.value)}
        placeholder="Write a decision or customer requirement you want Memory to preserve…"
      />
      {error && (
        <p role="alert">
          {error} The page retains this unconfirmed request for retry; it is not
          an offline queue.
        </p>
      )}
      <button
        className="primary"
        onClick={() => void save()}
        disabled={busy || !text.trim() || !sdk}
      >
        {busy
          ? "Saving original…"
          : pending.current
            ? "Retry same message"
            : receipt
              ? "Save new revision"
              : "Save message"}
      </button>
      {receipt && (
        <p role="status">
          Revision {receipt.original.payload.revision} saved in PostgreSQL.
          Author supplied by the host session. Semantic extraction has not run.
        </p>
      )}
      <h3>Revisions saved during this session</h3>
      {!history.length && (
        <p>
          No confirmed revisions yet. API originals survive reload; this session
          preview starts empty.
        </p>
      )}
      {history.map((item) => (
        <article className="message-revision" key={item.evidence.sha256}>
          <strong>Revision {item.original.payload.revision}</strong>
          <p>{item.original.payload.text}</p>
          <details>
            <summary>Exact source reference</summary>
            <pre>{JSON.stringify(item.evidence, null, 2)}</pre>
            <small>{item.original.recorded_at}</small>
          </details>
        </article>
      ))}
    </section>
  );
}
