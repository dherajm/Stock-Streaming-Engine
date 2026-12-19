import type { MarketSnapshot } from "../lib/types";
import { fmtInt, fmtNum, fmtPct, fmtPrice, fmtVol, zClass } from "../lib/format";

interface Props {
  markets: MarketSnapshot[];
  selected: string | null;
  flashes: Record<string, number>;
  now: number;
  onSelect: (symbol: string) => void;
}

export function MarketTable({ markets, selected, flashes, now, onSelect }: Props) {
  return (
    <section className="card">
      <header className="card-head">
        <h2>Markets</h2>
        <span className="muted">{markets.length} instruments</span>
      </header>
      <table className="market-table">
        <thead>
          <tr>
            <th>Symbol</th>
            <th className="num">Price</th>
            <th className="num">Change</th>
            <th className="num">Last qty</th>
            <th className="num">Volume (window)</th>
            <th className="num">Volatility</th>
            <th className="num">Z-score</th>
            <th>Signal</th>
          </tr>
        </thead>
        <tbody>
          {markets.map((m) => {
            const flashing = flashes[m.symbol] !== undefined && now - flashes[m.symbol] < 10000;
            const dir = m.change_pct == null ? "" : m.change_pct > 0 ? "up" : m.change_pct < 0 ? "down" : "";
            return (
              <tr
                key={m.symbol}
                className={`${selected === m.symbol ? "selected" : ""} ${flashing ? "flash" : ""}`}
                onClick={() => onSelect(m.symbol)}
              >
                <td className="sym">{m.symbol}</td>
                <td className={`num ${dir}`}>{fmtPrice(m.price)}</td>
                <td className={`num ${dir}`}>{fmtPct(m.change_pct)}</td>
                <td className="num">{fmtInt(m.quantity)}</td>
                <td className="num">{fmtInt(m.rolling_volume)}</td>
                <td className="num">{fmtVol(m.volatility)}</td>
                <td className={`num ${zClass(m.z_score)}`}>{fmtNum(m.z_score)}</td>
                <td>{flashing ? <span className="badge alert">SPIKE</span> : <span className="badge">normal</span>}</td>
              </tr>
            );
          })}
          {markets.length === 0 && (
            <tr>
              <td colSpan={8} className="empty">Waiting for market data…</td>
            </tr>
          )}
        </tbody>
      </table>
    </section>
  );
}
