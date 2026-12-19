import type { SignalUpdate } from "../lib/types";
import { fmtPrice, fmtTime } from "../lib/format";

export function SignalFeed({ signals, onSelect }: { signals: SignalUpdate[]; onSelect: (s: string) => void }) {
  return (
    <section className="card feed">
      <header className="card-head">
        <h2>Volatility alerts</h2>
        <span className="muted">|z| ≥ 3.0</span>
      </header>
      <ul>
        {signals.map((s) => (
          <li key={s.signal_id} onClick={() => onSelect(s.symbol)}>
            <span className="feed-time">{fmtTime(s.generated_at)}</span>
            <span className="sym">{s.symbol}</span>
            <span className={s.z_score > 0 ? "up" : "down"}>
              z={s.z_score > 0 ? "+" : ""}
              {s.z_score.toFixed(2)}
            </span>
            <span className="muted">@ {fmtPrice(s.price)}</span>
          </li>
        ))}
        {signals.length === 0 && <li className="empty">No alerts yet</li>}
      </ul>
    </section>
  );
}
