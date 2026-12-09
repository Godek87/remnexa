export interface UIEvent {
  event_id: string;
  event_type:
    | "ui.page_viewed"
    | "ui.element_activated"
    | "ui.field_changed"
    | "ui.form_submitted";
  occurred_at: string;
  stream_id: string;
  sequence: number;
  session_id: string;
  operation_id?: string;
  correlation_id?: string;
  objects: { kind: "task"; identifier: string }[];
  data: {
    label: string;
    route?: string;
    field?: "state";
    before?: string;
    after?: string;
  };
}
export interface QueueState {
  epoch: string;
  stream: string;
  sequence: number;
  events: UIEvent[];
  dropped: number;
  excluded: number;
  accepted: number;
  bytes: number;
}
const bytes = (value: unknown) =>
  new TextEncoder().encode(JSON.stringify(value)).length;
export class DurableQueue {
  private constructor(
    private readonly db: IDBDatabase,
    readonly maxEvents: number,
    readonly maxBytes: number,
  ) {}
  static async open(
    maxEvents = 500,
    maxBytes = 1024 * 1024,
  ): Promise<DurableQueue> {
    if (
      !Number.isSafeInteger(maxEvents) ||
      maxEvents < 1 ||
      maxEvents > 500 ||
      !Number.isSafeInteger(maxBytes) ||
      maxBytes < 512 ||
      maxBytes > 1024 * 1024
    )
      throw new Error(
        "Queue limits must be within 1–500 events and 512–1048576 bytes",
      );
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open("remnexa-capture-v1", 1);
      request.onupgradeneeded = () =>
        request.result.createObjectStore("streams", { keyPath: "epoch" });
      request.onerror = () => reject(new Error("Browser storage unavailable"));
      request.onsuccess = () => resolve(request.result);
      request.onblocked = () =>
        reject(
          new Error("Close older workspace tabs to update capture storage"),
        );
    });
    db.onversionchange = () => db.close();
    return new DurableQueue(db, maxEvents, maxBytes);
  }
  private fresh(epoch: string): QueueState {
    return {
      epoch,
      stream: crypto.randomUUID(),
      sequence: 0,
      events: [],
      dropped: 0,
      excluded: 0,
      accepted: 0,
      bytes: 0,
    };
  }
  async mutate(
    epoch: string,
    update: (state: QueueState) => void,
  ): Promise<QueueState> {
    return new Promise((resolve, reject) => {
      const tx = this.db.transaction("streams", "readwrite");
      const store = tx.objectStore("streams");
      const request = store.get(epoch);
      let result: QueueState;
      request.onsuccess = () => {
        result =
          (request.result as QueueState | undefined) ?? this.fresh(epoch);
        update(result);
        result.bytes = bytes(result.events);
        store.put(result);
      };
      tx.oncomplete = () => resolve(result);
      tx.onabort = tx.onerror = () =>
        reject(new Error("Capture storage quota or transaction failure"));
    });
  }
  async append(
    epoch: string,
    draft: Omit<UIEvent, "stream_id" | "sequence" | "session_id">,
  ): Promise<QueueState> {
    return this.mutate(epoch, (state) => {
      state.sequence += 1;
      const event = {
        ...draft,
        stream_id: state.stream,
        sequence: state.sequence,
        session_id: epoch,
      };
      if (
        state.events.length >= this.maxEvents ||
        bytes([...state.events, event]) > this.maxBytes
      ) {
        state.dropped += 1; // The skipped sequence becomes a visible server gap if a later event arrives.
        return;
      }
      state.events.push(event);
    });
  }
  async acknowledge(
    epoch: string,
    accepted: Set<string>,
    rejected: Set<string>,
  ): Promise<QueueState> {
    return this.mutate(epoch, (state) => {
      state.events = state.events.filter((event) => {
        if (accepted.has(event.event_id)) {
          state.accepted += 1;
          return false;
        }
        if (rejected.has(event.event_id)) {
          state.dropped += 1;
          return false;
        }
        return true;
      });
    });
  }
  async snapshot(epoch: string): Promise<QueueState> {
    return this.mutate(epoch, () => {});
  }
  async clearOtherSessions(epoch: string): Promise<number> {
    return new Promise((resolve, reject) => {
      const tx = this.db.transaction("streams", "readwrite");
      const request = tx.objectStore("streams").openCursor();
      let discarded = 0;
      request.onsuccess = () => {
        const cursor = request.result;
        if (!cursor) return;
        const state = cursor.value as QueueState;
        if (state.epoch !== epoch) {
          discarded += state.events.length;
          cursor.delete();
        }
        cursor.continue();
      };
      tx.oncomplete = () => resolve(discarded);
      tx.onabort = tx.onerror = () =>
        reject(new Error("Capture session cleanup failed"));
    });
  }
  close(): void {
    this.db.close();
  }
}
