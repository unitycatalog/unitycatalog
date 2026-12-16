// History state keys that pages pass through navigate({ state }). TanStack's
// HistoryState is an augmentation point; without this, navigate() rejects the
// literal at compile time.
export {};

declare module "@tanstack/history" {
  interface HistoryState {
    focusHeading?: boolean;
  }
}
