import type { ConnectionState } from "../lib/types";

const LABEL: Record<ConnectionState, string> = {
  connecting: "Connecting",
  open: "Live",
  reconnecting: "Reconnecting",
  closed: "Disconnected",
};

export function ConnectionIndicator({ state, reconnects }: { state: ConnectionState; reconnects: number }) {
  return (
    <div className={`conn conn-${state}`} title={`WebSocket reconnects: ${reconnects}`}>
      <span className="dot" />
      {LABEL[state]}
    </div>
  );
}
