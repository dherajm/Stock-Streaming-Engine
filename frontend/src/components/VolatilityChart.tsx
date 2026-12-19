import { CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { HistoryPoint } from "../lib/types";

const tick = (t: number) => new Date(t).toLocaleTimeString(undefined, { hour12: false });

export function VolatilityChart({ data, threshold = 3 }: { data: HistoryPoint[]; threshold?: number }) {
  return (
    <div className="chart">
      <h3>Z-score &amp; rolling volatility</h3>
      <ResponsiveContainer width="100%" height={220}>
        <LineChart data={data} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
          <CartesianGrid stroke="var(--grid)" vertical={false} />
          <XAxis dataKey="t" tickFormatter={tick} stroke="var(--muted)" fontSize={11} minTickGap={40} />
          <YAxis yAxisId="z" stroke="var(--muted)" fontSize={11} width={40} domain={[-6, 6]} allowDataOverflow />
          <YAxis
            yAxisId="v"
            orientation="right"
            stroke="var(--muted)"
            fontSize={11}
            width={64}
            tickFormatter={(v: number) => `${(v * 100).toFixed(3)}%`}
          />
          <Tooltip
            labelFormatter={(t) => tick(Number(t))}
            contentStyle={{ background: "var(--panel)", border: "1px solid var(--border)" }}
          />
          <ReferenceLine yAxisId="z" y={threshold} stroke="var(--danger)" strokeDasharray="4 4" />
          <ReferenceLine yAxisId="z" y={-threshold} stroke="var(--danger)" strokeDasharray="4 4" />
          <Line yAxisId="z" type="monotone" dataKey="z" name="z-score" stroke="var(--warn)" dot={false} isAnimationActive={false} connectNulls />
          <Line yAxisId="v" type="monotone" dataKey="volatility" name="volatility" stroke="var(--accent-2)" dot={false} isAnimationActive={false} connectNulls />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}
