import { Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis, CartesianGrid } from "recharts";
import type { HistoryPoint } from "../lib/types";

const tick = (t: number) => new Date(t).toLocaleTimeString(undefined, { hour12: false });

export function PriceChart({ data }: { data: HistoryPoint[] }) {
  return (
    <div className="chart">
      <h3>Price</h3>
      <ResponsiveContainer width="100%" height={220}>
        <LineChart data={data} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
          <CartesianGrid stroke="var(--grid)" vertical={false} />
          <XAxis dataKey="t" tickFormatter={tick} stroke="var(--muted)" fontSize={11} minTickGap={40} />
          <YAxis domain={["auto", "auto"]} stroke="var(--muted)" fontSize={11} width={64} />
          <Tooltip
            labelFormatter={(t) => tick(Number(t))}
            contentStyle={{ background: "var(--panel)", border: "1px solid var(--border)" }}
          />
          <Line type="monotone" dataKey="price" stroke="var(--accent)" dot={false} strokeWidth={1.6} isAnimationActive={false} />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}
