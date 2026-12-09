export {};
type Sender = {
  id?: string;
  url?: string;
  frameId?: number;
  tab?: { id?: number; url?: string };
};
declare global {
  const chrome: {
    runtime: {
      id: string;
      sendMessage(message: unknown): Promise<unknown>;
      onMessage: {
        addListener(
          listener: (
            message: unknown,
            sender: Sender,
            respond: (result: unknown) => void,
          ) => boolean | void,
        ): void;
      };
    };
    storage: {
      local: {
        get(key: string): Promise<Record<string, unknown>>;
        set(values: Record<string, unknown>): Promise<void>;
      };
    };
    tabs: {
      query(query: { url?: string }): Promise<{ id?: number; url?: string }[]>;
      sendMessage(id: number, message: unknown): Promise<unknown>;
    };
    alarms: {
      create(name: string, info: { periodInMinutes: number }): Promise<void>;
      onAlarm: {
        addListener(listener: (alarm: { name: string }) => void): void;
      };
    };
    webNavigation: {
      onHistoryStateUpdated: {
        addListener(
          listener: (detail: {
            tabId: number;
            frameId: number;
            url: string;
          }) => void,
        ): void;
      };
    };
  };
}
