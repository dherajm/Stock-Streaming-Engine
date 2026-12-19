import { useEffect, useState } from "react";
import { fetchSystem } from "../lib/api";
import type { SystemStatus as Status } from "../lib/types";

export function SystemStatus({ messages }: { messages: number }) {
  const [status, setStatus] = useState<Status | null>(null);
  const [fetchedAt, setFetchedAt] = useState(0);
  const [apiUp, setApiUp] = useState<boolean | null>(null);

  useEffect(() => {
    let alive = true;
    const load = () =>
      fetchSystem()
        .then((s) => alive && (setStatus(s), setFetchedAt(Date.now()), setApiUp(true)))
        .catch(() => alive && setApiUp(false));
    load();
    const id = setInterval(load, 5000);
    return () => {
      alive = false;
      clearInterval(id);
    };
  }, []);

  // Age of the newest market state at the moment the status was fetched.
  const lag = status?.last_market_update ? Math.max(0, (fetchedAt - Date.parse(status.last_market_update)) / 1000) : null;
  return (
    <section className="card status">
      <header className="card-head">
        <h2>System</h2>
      </header>
      <dl>
        <Item label="API" ok={apiUp} />
        <Item label="Redis state" ok={status?.redis ?? null} />
        <Item label="Signals stream" ok={status?.signals_consumer ?? null} />
        <dt>Instruments</dt>
        <dd>{status?.symbols ?? "—"}</dd>
        <dt>WS clients</dt>
        <dd>{status?.websocket_clients ?? "—"}</dd>
        <dt>Data age</dt>
        <dd className={lag != null && lag > 5 ? "z-alert" : ""}>{lag == null ? "—" : `${lag.toFixed(1)} s`}</dd>
        <dt>Messages received</dt>
        <dd>{messages.toLocaleString()}</dd>
      </dl>
    </section>
  );
}

function Item({ label, ok }: { label: string; ok: boolean | null }) {
  return (
    <>
      <dt>{label}</dt>
      <dd>
        <span className={`pill ${ok == null ? "" : ok ? "ok" : "bad"}`}>{ok == null ? "unknown" : ok ? "ok" : "down"}</span>
      </dd>
    </>
  );
}
