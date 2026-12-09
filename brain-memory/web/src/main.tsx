import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  Activity,
  ArrowDownLeft,
  ArrowUpRight,
  Check,
  ChevronRight,
  CircleHelp,
  Clock3,
  Database,
  FileCheck2,
  Fingerprint,
  History,
  Layers3,
  ListTodo,
  Loader2,
  LogOut,
  Pause,
  Play,
  RefreshCw,
  ShieldCheck,
  Sparkles,
  Terminal,
  X,
} from "lucide-react";
import { BrainCapture, type CaptureStatus, type HostSession } from "../sdk";
import "./styles.css";
import { Messages } from "./Messages";
import { Voice } from "./Voice";

type Task = {
  identifier: string;
  title: string;
  state: "open" | "in_progress" | "completed";
  revision: number;
  assignee: string;
};
type Entry = {
  identifier: string;
  producer: string;
  person_id: string | null;
  authority: string;
  observed_at: string;
  payload: {
    event_type: string;
    occurred_at: string;
    operation_id?: string;
    objects: { identifier: string; revision?: string }[];
    data: { label?: string; field?: string; before?: string; after?: string };
  };
};
type Page = { entries: Entry[]; next_cursor: string | null; watermark: number };
const initial: CaptureStatus = {
  mode: "signed_out",
  pending: 0,
  dropped: 0,
  excluded: 0,
  accepted: 0,
  bytes: 0,
  reason: null,
  profile: "semantic-allowlist-v1",
};
const labels = {
  open: "Ready to start",
  in_progress: "In progress",
  completed: "Completed",
};
function App() {
  const sessionEpoch = useRef<string | null>(null);
  const [session, setSession] = useState<HostSession | null>(null);
  const [members, setMembers] = useState<Record<string, string>>({});
  const [sdk, setSdk] = useState<BrainCapture | null>(null);
  const [status, setStatus] = useState(initial);
  const [tasks, setTasks] = useState<Task[]>([]);
  const [selected, setSelected] = useState<string | null>(null);
  const [state, setState] = useState<Task["state"]>("open");
  const [view, setView] = useState<"tasks" | "memory" | "messages" | "voice">(
    "tasks",
  );
  const [page, setPage] = useState<Page | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [evidence, setEvidence] = useState<unknown>(null);
  const pendingCommand = useRef<{
    epoch: string;
    object: string;
    state: string;
    revision: number;
    operation: string;
  } | null>(null);
  const evidenceDialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    if (evidence !== null) evidenceDialog.current?.showModal();
  }, [evidence]);
  const [period, setPeriod] = useState(() => new Date().toISOString());
  const task = tasks.find((item) => item.identifier === selected);
  async function request<T>(
    path: string,
    body?: unknown,
    method?: string,
  ): Promise<T> {
    const requestEpoch = session?.epoch ?? null;
    const response = await fetch(path, {
      method: method ?? (body === undefined ? "GET" : "POST"),
      credentials: "same-origin",
      headers: {
        "Content-Type": "application/json",
        ...(session ? { "X-CSRF-Token": session.csrf } : {}),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (!response.ok) {
      if (response.status === 409)
        throw new Error(
          "This task changed elsewhere. Reload tasks to review the latest revision; your selection is kept.",
        );
      if (response.status === 401)
        throw new Error(
          "Your host session expired. Sign in again before continuing.",
        );
      throw new Error(
        `Request unavailable (${response.status}). Your draft has not been confirmed.`,
      );
    }
    const resultBody = (await response.json()) as T;
    if (path !== "/api/session" && requestEpoch !== sessionEpoch.current)
      throw new Error(
        "Your session changed. The previous response has been discarded.",
      );
    return resultBody;
  }
  async function loadTasks() {
    setTasks(await request<Task[]>("/api/tasks"));
  }
  useEffect(() => {
    let live = true;
    let unsubscribe: (() => void) | undefined;
    let sessionUnsubscribe: (() => void) | undefined;
    void (async () => {
      const bootstrap = (await fetch("/api/bootstrap").then((r) =>
        r.json(),
      )) as { session: HostSession | null; members: Record<string, string> };
      const capture = await BrainCapture.initialize({ captureMessages: true });
      if (!live) return;
      setSession(bootstrap.session);
      setMembers(bootstrap.members);
      setSdk(capture);
      unsubscribe = capture.onStatus(setStatus);
      sessionUnsubscribe = capture.onSession((next) => {
        if (!live) return;
        sessionEpoch.current = next?.epoch ?? null;
        setSession(next);
        setTasks([]);
        setSelected(null);
        setPage(null);
        setEvidence(null);
        setView("tasks");
        if (next)
          void fetch("/api/tasks")
            .then((r) => {
              if (!r.ok) throw new Error("Session changed");
              return r.json();
            })
            .then((rows) => {
              if (live && sessionEpoch.current === next.epoch)
                setTasks(rows as Task[]);
            })
            .catch(() => {
              if (live)
                setError(
                  "Reload the workspace to verify your current session.",
                );
            });
      });
    })().catch(() => {
      if (live)
        setError("The local host is unavailable. Start the server and reload.");
    });
    return () => {
      live = false;
      unsubscribe?.();
      sessionUnsubscribe?.();
    };
  }, []);
  async function login(member: string) {
    setBusy(true);
    setError(null);
    try {
      const next = await request<HostSession>("/api/session", { member });
      setSession(next);
      await sdk?.sessionChanged();
      setSelected(null);
      setPage(null);
      setEvidence(null);
      setTasks((await fetch("/api/tasks").then((r) => r.json())) as Task[]);
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }
  async function logout() {
    try {
      await request("/api/session", undefined, "DELETE");
      setSession(null);
      setTasks([]);
      setPage(null);
      setSelected(null);
      setEvidence(null);
      await sdk?.sessionChanged();
    } catch (e) {
      setError(String(e));
    }
  }
  function choose(item: Task) {
    setSelected(item.identifier);
    setState(item.state);
    sdk?.attachObject(item.identifier);
    setNotice(null);
    setError(null);
  }
  async function save(event: React.FormEvent) {
    event.preventDefault();
    if (!task) return;
    setBusy(true);
    setError(null);
    setNotice(null);
    const previous = pendingCommand.current;
    const operation =
      previous &&
      previous.epoch === session?.epoch &&
      previous.object === task.identifier &&
      previous.state === state &&
      previous.revision === task.revision
        ? previous.operation
        : crypto.randomUUID();
    pendingCommand.current = {
      epoch: session?.epoch ?? "",
      object: task.identifier,
      state,
      revision: task.revision,
      operation,
    };
    try {
      await sdk?.track(
        "ui.element_activated",
        { label: "task.save" },
        operation,
      );
      const result = await request<{ task: Task; memory_delivery: string }>(
        `/api/tasks/${task.identifier}`,
        { operation_id: operation, revision: task.revision, state },
      );
      pendingCommand.current = null;
      setTasks((previous) =>
        previous.map((item) =>
          item.identifier === task.identifier ? result.task : item,
        ),
      );
      setNotice(
        `Revision ${result.task.revision} committed. Memory delivery is queued.`,
      );
      await sdk?.flush();
      try {
        const delivery = await request<{ pending_host: number }>(
          "/api/sync",
          {},
        );
        setNotice(
          delivery.pending_host === 0
            ? `Revision ${result.task.revision} committed and delivered to memory.`
            : `Revision ${result.task.revision} committed. Memory delivery remains pending; retry Sync memory.`,
        );
      } catch {
        setNotice(
          `Revision ${result.task.revision} committed. Memory is unavailable; the durable server outbox is pending. Use Sync memory or the relay CLI to retry.`,
        );
      }
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }
  async function timeline(continuation = false) {
    setBusy(true);
    setError(null);
    const known = continuation ? period : new Date().toISOString();
    if (!continuation) setPeriod(known);
    try {
      const result = await request<Page>("/api/memory/timeline", {
        start: "2020-01-01T00:00:00Z",
        end: "2100-01-01T00:00:00Z",
        known_at: known,
        limit: 30,
        ...(continuation && page?.next_cursor
          ? { cursor: page.next_cursor }
          : {}),
      });
      setPage((previous) => ({
        ...result,
        entries: continuation
          ? [...(previous?.entries ?? []), ...result.entries]
          : result.entries,
      }));
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }
  async function synchronize() {
    setBusy(true);
    setError(null);
    try {
      await sdk?.flush();
      await request("/api/sync", {});
      await timeline();
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }
  const completed = tasks.filter((item) => item.state === "completed").length;
  return (
    <div className="app">
      <aside className="sidebar">
        <a className="brand" href="/" aria-label="Remnexa workspace">
          <span className="brand-mark">
            <Layers3 size={23} />
          </span>
          remnexa<span className="brand-dot">.</span>
        </a>
        <div className="workspace">
          <div className="workspace-icon">N</div>
          <div>
            <strong>Northstar workspace</strong>
            <span>Local reference integration</span>
          </div>
          <ChevronRight size={15} />
        </div>
        <div className="nav-label">YOUR WORK</div>
        <button
          className={`nav ${view === "voice" ? "active" : ""}`}
          disabled={!session}
          onClick={() => setView("voice")}
        >
          <Play size={19} /> Voice notes
        </button>
        <button
          className={`nav ${view === "messages" ? "active" : ""}`}
          disabled={!session || !sdk}
          onClick={() => setView("messages")}
        >
          <FileCheck2 size={19} /> Messages
        </button>
        <button
          className={`nav ${view === "tasks" ? "active" : ""}`}
          onClick={() => {
            setView("tasks");
            void sdk?.track("ui.page_viewed", {
              label: "page.view",
              route: "/tasks",
            });
          }}
        >
          <ListTodo size={18} />
          Tasks<span>{tasks.length}</span>
        </button>
        <button
          className={`nav ${view === "memory" ? "active" : ""}`}
          onClick={() => {
            setView("memory");
            void timeline();
            void sdk?.track("ui.page_viewed", {
              label: "page.view",
              route: "/memory",
            });
          }}
        >
          <History size={18} />
          Work memory
          <ArrowUpRight size={14} />
        </button>
        <div className="sidebar-explanation">
          <Fingerprint size={23} />
          <h3>Work has a history.</h3>
          <p>
            Every authorized action stays connected to its source, person and
            result.
          </p>
          <div className="scope-pill">
            <ShieldCheck size={12} /> Your session · your scope
          </div>
        </div>
        <div className="sidebar-bottom">
          <span className="tiny-dot" /> Synthetic project · real persistence
        </div>
      </aside>
      <main>
        <header className="topbar">
          <div className="breadcrumb">
            Workspace <ChevronRight size={13} />
            <b>
              {view === "tasks"
                ? "Tasks"
                : view === "messages"
                  ? "Messages"
                  : view === "voice"
                    ? "Voice notes"
                    : "Work memory"}
            </b>
          </div>
          <div className="top-actions">
            <span className={`status-chip ${status.mode}`}>
              <span className="tiny-dot" />
              {status.mode === "active"
                ? "Capture connected"
                : status.mode.replace("_", " ")}
            </span>
            <button
              className="icon-button"
              aria-label="Integration scope"
              onClick={() =>
                setNotice(
                  "This demo uses synthetic identities. Tasks, memory receipts and PostgreSQL persistence are real. It records only marked interactions and approved state fields.",
                )
              }
            >
              <CircleHelp size={18} />
            </button>
            {session && (
              <button
                className="avatar"
                onClick={() => void logout()}
                title="Sign out"
              >
                {(members[session.member] ?? session.member)
                  .slice(0, 2)
                  .toUpperCase()}
              </button>
            )}
          </div>
        </header>
        <div className="content">
          <div className="eyebrow">
            <span className="tiny-line" /> BRAIN MEMORY / CLIENT INTEGRATION
          </div>
          <div className="page-heading">
            <div>
              <h1>
                {view === "tasks"
                  ? "Work, with a memory."
                  : view === "messages"
                    ? "Keep the context. Preserve the words."
                    : "The story behind the work."}
              </h1>
              <p>
                {view === "tasks"
                  ? "A real workspace, with a memory that follows the work."
                  : view === "messages"
                    ? "Explicit messages, exact versions and traceable original evidence."
                    : "Inspect original actions. Trace results back to the person and source."}
              </p>
            </div>
            {session && (
              <button
                className="secondary"
                disabled={busy}
                onClick={() => void synchronize()}
              >
                <RefreshCw size={15} className={busy ? "spin" : ""} />
                Sync memory
              </button>
            )}
          </div>
          {!session ? (
            <section className="signin">
              <div className="signin-art">
                <Layers3 size={48} />
                <span className="eyebrow">YOUR WORK, CONNECTED</span>
                <h2>
                  See what memory
                  <br />
                  actually remembers.
                </h2>
                <p>
                  Open a task. Make a change. Follow its evidence from an
                  interface observation to a committed server result.
                </p>
              </div>
              <div className="signin-form">
                <span className="pill">LOCAL DEMO</span>
                <h2>Choose a workspace member</h2>
                <p>
                  These are synthetic identities for this local example. A
                  customer's application supplies its own authenticated session.
                </p>
                {Object.entries(members).map(([id, name]) => (
                  <button
                    className="member"
                    key={id}
                    disabled={busy}
                    onClick={() => void login(id)}
                  >
                    <span className="member-avatar">
                      {name.slice(0, 2).toUpperCase()}
                    </span>
                    <span>
                      <b>{name}</b>
                      <small>Project collaborator</small>
                    </span>
                    <ArrowUpRight size={18} />
                  </button>
                ))}
                <div className="privacy-note">
                  <ShieldCheck size={16} />
                  Memory credentials stay on the server.
                </div>
              </div>
            </section>
          ) : (
            <>
              <div className="metrics">
                <Metric
                  icon={<FileCheck2 size={19} />}
                  label="Tasks completed"
                  value={`${completed} / ${tasks.length}`}
                  detail="Calculated from saved task states"
                />
                <Metric
                  icon={<ArrowUpRight size={19} />}
                  label="Browser receipts"
                  value={String(status.accepted)}
                  detail="Accepted or confirmed as duplicates"
                />
                <Metric
                  icon={<Database size={19} />}
                  label="Waiting to deliver"
                  value={String(status.pending)}
                  detail={`${(status.bytes / 1024).toFixed(1)} KiB in bounded local queue`}
                />
                <Metric
                  icon={<ShieldCheck size={19} />}
                  label="Capture profile"
                  value="Allowlisted"
                  detail={`${status.dropped} dropped · ${status.excluded} excluded`}
                />
              </div>
              {view === "tasks" ? (
                <div className="work-grid">
                  <section className="panel task-list">
                    <div className="panel-heading">
                      <div>
                        <h2>Today's workspace</h2>
                        <span>
                          {members[session.member] ?? session.member} · Shared
                          project tasks
                        </span>
                      </div>
                      <button
                        className="icon-button"
                        aria-label="Reload tasks"
                        onClick={() =>
                          void loadTasks().catch((e) => setError(String(e)))
                        }
                      >
                        <RefreshCw size={16} />
                      </button>
                    </div>
                    {tasks.map((item) => (
                      <button
                        key={item.identifier}
                        data-brain-action="task.open"
                        data-brain-object={item.identifier}
                        className={`task-row ${selected === item.identifier ? "selected" : ""}`}
                        onClick={() => choose(item)}
                      >
                        <span
                          className={`task-check ${item.state === "completed" ? "done" : ""}`}
                        >
                          {item.state === "completed" ? (
                            <Check size={14} />
                          ) : null}
                        </span>
                        <span className="task-info">
                          <strong>{item.title}</strong>
                          <small>
                            {item.identifier} · revision {item.revision}
                          </small>
                        </span>
                        <span className={`badge ${item.state}`}>
                          {labels[item.state]}
                        </span>
                        <ChevronRight size={16} />
                      </button>
                    ))}
                    {!tasks.length && (
                      <p className="empty">No tasks in this project.</p>
                    )}
                    <div className="list-footer">
                      <ShieldCheck size={14} />
                      Changes use revision checks and a transactional server
                      outbox.
                    </div>
                  </section>
                  <section className="panel editor">
                    {task ? (
                      <>
                        <div className="panel-heading">
                          <div>
                            <span className="eyebrow">TASK WORKSPACE</span>
                            <h2>{task.title}</h2>
                          </div>
                          <span className="revision">v{task.revision}</span>
                        </div>
                        <form
                          onSubmit={(event) => void save(event)}
                          data-brain-action="task.form"
                        >
                          <label>
                            Current state
                            <select
                              value={state}
                              data-brain-field="state"
                              onChange={(e) =>
                                setState(e.target.value as Task["state"])
                              }
                            >
                              <option value="open">Ready to start</option>
                              <option value="in_progress">In progress</option>
                              <option value="completed">Completed</option>
                            </select>
                          </label>
                          <div className="task-meta">
                            <span>Assigned to</span>
                            <b>{members[task.assignee] ?? task.assignee}</b>
                            <span>Object reference</span>
                            <code>{task.identifier}</code>
                          </div>
                          <div className="flow-note">
                            <span>
                              <Activity size={14} />
                              UI observation
                            </span>
                            <ChevronRight size={12} />
                            <span>
                              <Database size={14} />
                              Server commit
                            </span>
                            <ChevronRight size={12} />
                            <span>
                              <History size={14} />
                              Memory
                            </span>
                          </div>
                          <button
                            className="primary"
                            type="submit"
                            disabled={busy || state === task.state}
                          >
                            {busy ? (
                              <Loader2 className="spin" size={16} />
                            ) : (
                              <Check size={16} />
                            )}
                            Save task state
                          </button>
                          <p className="form-hint">
                            A click is an observation. Only a successful server
                            transaction changes the task.
                          </p>
                        </form>
                      </>
                    ) : (
                      <div className="empty-editor">
                        <ListTodo size={34} />
                        <h3>Choose a task to begin</h3>
                        <p>
                          Your actions and committed changes will appear in Work
                          memory with their original evidence.
                        </p>
                      </div>
                    )}
                  </section>
                </div>
              ) : view === "voice" ? (
                <Voice key={session.epoch} session={session} />
              ) : view === "messages" ? (
                <Messages key={session?.epoch} sdk={sdk} />
              ) : (
                <section className="panel memory-panel">
                  <div className="panel-heading">
                    <div>
                      <h2>Activity ledger</h2>
                      <span>
                        Current person's authorized originals · watermark{" "}
                        {page?.watermark ?? "—"}
                      </span>
                    </div>
                    <button
                      className="secondary"
                      disabled={busy}
                      onClick={() => void timeline()}
                    >
                      <RefreshCw size={14} />
                      Refresh
                    </button>
                  </div>
                  <div className="ledger-labels">
                    <span>WHEN</span>
                    <span>ACTION & OBJECT</span>
                    <span>AUTHORITY</span>
                    <span>SOURCE</span>
                  </div>
                  {page?.entries.map((entry) => (
                    <div className="ledger-row" key={entry.identifier}>
                      <time>
                        {new Date(entry.payload.occurred_at).toLocaleString(
                          "en-GB",
                          {
                            year: "numeric",
                            month: "short",
                            day: "numeric",
                            hour: "2-digit",
                            minute: "2-digit",
                            second: "2-digit",
                          },
                        )}
                      </time>
                      <div>
                        <strong>
                          {entry.payload.data.label ?? entry.payload.event_type}
                        </strong>
                        <small>
                          {entry.payload.objects
                            .map((o) => o.identifier)
                            .join(", ")}
                          {entry.payload.data.after
                            ? ` · ${entry.payload.data.before ?? "not observed"} → ${entry.payload.data.after}`
                            : ""}
                        </small>
                      </div>
                      <span
                        className={`evidence-badge ${entry.authority === "backend_report" ? "confirmed" : ""}`}
                      >
                        {entry.authority === "backend_report"
                          ? "Backend result"
                          : "UI observation"}
                      </span>
                      <button
                        className="text-button"
                        onClick={() =>
                          void request(
                            `/api/memory/originals/${entry.identifier}`,
                          )
                            .then(setEvidence)
                            .catch((e) => setError(String(e)))
                        }
                      >
                        View evidence
                        <ArrowUpRight size={14} />
                      </button>
                    </div>
                  ))}
                  {!page?.entries.length && (
                    <div className="empty-memory">
                      <History size={30} />
                      <h3>No accepted activity in this view yet</h3>
                      <p>
                        Open a task, save a change, then sync memory. No
                        activity does not mean no work happened.
                      </p>
                    </div>
                  )}
                  {page?.next_cursor && (
                    <button
                      className="secondary more"
                      onClick={() => void timeline(true)}
                    >
                      Load next page
                    </button>
                  )}
                  <div className="list-footer">
                    <Fingerprint size={14} />
                    External capture completeness is unknown. This view includes
                    only authorized, accepted events.
                  </div>
                </section>
              )}
              <section className="capture-strip">
                <div className="capture-orb">
                  <Activity size={21} />
                </div>
                <div>
                  <strong>Memory is connected to your work</strong>
                  <p>
                    {status.reason ??
                      "Marked actions and approved state changes only. Passwords, DOM text and URL queries are excluded."}
                  </p>
                </div>
                <button
                  className="secondary"
                  onClick={() =>
                    status.mode === "paused" || status.mode === "error"
                      ? void sdk?.resume().catch((e) => setError(String(e)))
                      : sdk?.pause()
                  }
                >
                  {status.mode === "paused" ? (
                    <Play size={14} />
                  ) : (
                    <Pause size={14} />
                  )}{" "}
                  {status.mode === "paused"
                    ? "Resume capture"
                    : "Pause capture"}
                </button>
                <button className="text-button" onClick={() => void logout()}>
                  <LogOut size={14} />
                  Sign out
                </button>
              </section>
            </>
          )}
          {error && (
            <div role="alert" className="toast error">
              <b>Action needs attention</b>
              <p>{error.replace("Error: ", "")}</p>
              <button aria-label="Dismiss error" onClick={() => setError(null)}>
                <X size={16} />
              </button>
            </div>
          )}
          {notice && (
            <div role="status" className="toast">
              <Check size={17} />
              <p>{notice}</p>
              <button
                aria-label="Dismiss notice"
                onClick={() => setNotice(null)}
              >
                <X size={16} />
              </button>
            </div>
          )}
          <footer>
            <span>
              REMNEXA <span>•</span> WORK MEMORY
            </span>
            <span>
              <ShieldCheck size={12} />
              Local data · explicit capture · source-backed history
            </span>
          </footer>
        </div>
      </main>
      {evidence !== null && (
        <dialog
          ref={evidenceDialog}
          className="evidence-modal"
          aria-label="Original evidence"
          onClose={() => setEvidence(null)}
          onCancel={() => setEvidence(null)}
        >
          <div className="panel-heading">
            <div>
              <span className="eyebrow">SOURCE INSPECTOR</span>
              <h2>Original evidence</h2>
            </div>
            <button
              className="icon-button"
              aria-label="Close evidence"
              onClick={() => setEvidence(null)}
            >
              <X size={20} />
            </button>
          </div>
          <p>
            The hash identifies these stored bytes. It does not independently
            prove an external business outcome.
          </p>
          <pre>{JSON.stringify(evidence, null, 2)}</pre>
        </dialog>
      )}
    </div>
  );
}
function Metric({
  icon,
  label,
  value,
  detail,
}: {
  icon: React.ReactNode;
  label: string;
  value: string;
  detail: string;
}) {
  return (
    <section className="metric">
      <div className="metric-top">
        <span>{label}</span>
        {icon}
      </div>
      <strong>{value}</strong>
      <small>{detail}</small>
    </section>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
