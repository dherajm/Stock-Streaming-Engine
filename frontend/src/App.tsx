import { useCallback, useEffect, useMemo, useReducer, useState } from "react";
import { ConnectionIndicator } from "./components/ConnectionIndicator";
import { InstrumentPanel } from "./components/InstrumentPanel";
import { MarketTable } from "./components/MarketTable";
import { SignalFeed } from "./components/SignalFeed";
import { SystemStatus } from "./components/SystemStatus";
import { fetchMarket, fetchSignals } from "./lib/api";
import { initialState, reducer } from "./lib/store";
import type { ServerMessage } from "./lib/types";
import { useMarketSocket } from "./lib/useMarketSocket";

export default function App() {
  const [state, dispatch] = useReducer(reducer, initialState);
  const [selected, setSelected] = useState<string | null>(null);
  const [now, setNow] = useState(Date.now());

  const onMessage = useCallback((msg: ServerMessage) => dispatch({ kind: "server", msg, now: Date.now() }), []);
  const { state: conn, reconnects } = useMarketSocket(onMessage);

  useEffect(() => {
    fetchMarket().then((items) => dispatch({ kind: "snapshot", items })).catch(() => undefined);
    fetchSignals().then((items) => dispatch({ kind: "signals", items })).catch(() => undefined);
    const id = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(id);
  }, []);

  const markets = useMemo(
    () => Object.values(state.markets).sort((a, b) => a.symbol.localeCompare(b.symbol)),
    [state.markets],
  );
  const current = selected ?? markets[0]?.symbol ?? null;
  const lastSignal = state.signals.find((s) => s.symbol === current);

  return (
    <div className="app">
      <header className="topbar">
        <h1>
          Market Stream <span className="muted">real-time volatility monitor</span>
        </h1>
        <ConnectionIndicator state={conn} reconnects={reconnects} />
      </header>
      {state.lastError && <div className="banner">{state.lastError}</div>}
      <main className="layout">
        <div className="main-col">
          <MarketTable markets={markets} selected={current} flashes={state.flashes} now={now} onSelect={setSelected} />
          <InstrumentPanel
            market={current ? state.markets[current] : undefined}
            history={current ? state.history[current] ?? [] : []}
            lastSignal={lastSignal}
          />
        </div>
        <aside className="side-col">
          <SystemStatus messages={state.messages} />
          <SignalFeed signals={state.signals} onSelect={setSelected} />
        </aside>
      </main>
    </div>
  );
}
