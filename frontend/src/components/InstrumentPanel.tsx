import type { HistoryPoint, MarketSnapshot, SignalUpdate } from "../lib/types";
import { fmtInt, fmtNum, fmtPct, fmtPrice, fmtTime, fmtVol, zClass } from "../lib/format";
import { PriceChart } from "./PriceChart";
import { VolatilityChart } from "./VolatilityChart";

interface Props {
  market: MarketSnapshot | undefined;
  history: HistoryPoint[];
  lastSignal: SignalUpdate | undefined;
}

export function InstrumentPanel({ market, history, lastSignal }: Props) {
  if (!market) {
    return (
      <section className="card">
        <p className="empty">Select an instrument to see its charts.</p>
      </section>
    );
  }
  return (
    <section className="card">
      <header className="card-head">
        <h2>{market.symbol}</h2>
        <span className="muted">updated {fmtTime(market.updated_at)}</span>
      </header>
      <div className="stats">
        <Stat label="Price" value={fmtPrice(market.price)} />
        <Stat label="Change" value={fmtPct(market.change_pct)} />
        <Stat label="Volatility (σ of log returns)" value={fmtVol(market.volatility)} />
        <Stat label="Z-score" value={fmtNum(market.z_score)} className={zClass(market.z_score)} />
        <Stat label="Window volume" value={fmtInt(market.rolling_volume)} />
        <Stat
          label="Last signal"
          value={lastSignal ? `${fmtTime(lastSignal.generated_at)} (z=${lastSignal.z_score.toFixed(2)})` : "none"}
        />
      </div>
      <div className="charts">
        <PriceChart data={history} />
        <VolatilityChart data={history} />
      </div>
    </section>
  );
}

function Stat({ label, value, className = "" }: { label: string; value: string; className?: string }) {
  return (
    <div className="stat">
      <div className="stat-label">{label}</div>
      <div className={`stat-value ${className}`}>{value}</div>
    </div>
  );
}
