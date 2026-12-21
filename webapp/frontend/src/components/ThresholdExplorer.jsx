import { useMemo, useState } from "react";
import {
  CartesianGrid,
  Line,
  LineChart,
  ReferenceDot,
  ReferenceLine,
  ResponsiveContainer,
  Scatter,
  ScatterChart,
  Tooltip,
  XAxis,
  YAxis,
  ZAxis,
} from "recharts";
import { ChartTip, fmt, Legend, useApi } from "../lib.jsx";

/** Metrics at every threshold k/1000 from the validation score histogram (day 6). */
function sweep(bins, secondsPerRow) {
  const n = bins.length;
  let tp = 0;
  let fp = 0;
  const positives = bins.reduce((s, b) => s + b[1], 0);
  const rows = bins.reduce((s, b) => s + b[0] + b[1], 0);
  const machineHours = (rows * secondsPerRow) / 3600;
  const out = new Array(n + 1);
  for (let k = n; k >= 0; k--) {
    if (k < n) {
      fp += bins[k][0];
      tp += bins[k][1];
    }
    const precision = tp + fp ? tp / (tp + fp) : null;
    const recall = positives ? tp / positives : 0;
    const f1 = precision && recall ? (2 * precision * recall) / (precision + recall) : 0;
    out[k] = { threshold: k / n, precision, recall, f1, falseAlerts: fp / machineHours, alertRate: (tp + fp) / rows, tp, fp };
  }
  return { points: out, positives, rows };
}

export function ThresholdExplorer({ champion }) {
  const hist = useApi("/api/model/histogram");
  const [threshold, setThreshold] = useState(null);
  const data = useMemo(() => (hist.data ? sweep(hist.data.bins, hist.data.seconds_per_row) : null), [hist.data]);
  const f1Threshold = Number(champion?.threshold || 0.9);
  const opThreshold = Number(champion?.operating_threshold || 0.938);
  const t = threshold ?? f1Threshold;
  if (!data) return <div className="card empty">{hist.error ? "Histogramme MLflow indisponible." : "Chargement de l'histogramme des scores…"}</div>;
  const at = data.points[Math.round(t * 1000)];
  const curve = data.points.filter((p, i) => i >= 500 && i % 5 === 0 && p.precision != null);
  const pr = data.points.filter((p, i) => i % 10 === 0 && p.precision != null).map((p) => ({ x: p.recall, y: p.precision, t: p.threshold }));
  const best = data.points.reduce((b, p) => (p.f1 > b.f1 ? p : b), data.points[0]);
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2>Explorer le seuil d'alerte</h2>
          <p>champion sur la validation (jour 6, {fmt.compact(data.rows)} mesures) · fais glisser le curseur</p>
        </div>
        <div className="seg">
          <button className={Math.abs(t - f1Threshold) < 1e-9 ? "on" : ""} onClick={() => setThreshold(f1Threshold)}>F1 max · {fmt.dec(f1Threshold, 2)}</button>
          <button className={Math.abs(t - opThreshold) < 1e-9 ? "on" : ""} onClick={() => setThreshold(opThreshold)}>exploitation · {fmt.dec(opThreshold, 3)}</button>
        </div>
      </div>

      <div className="slider-row">
        <span className="num faint">0,50</span>
        <input type="range" min={500} max={995} step={1} value={Math.round(t * 1000)} onChange={(e) => setThreshold(Number(e.target.value) / 1000)} />
        <span className="num faint">0,995</span>
        <span className="slider-value num">seuil {fmt.dec(t, 3)}</span>
      </div>

      <div className="grid g-4" style={{ margin: "14px 0 6px" }}>
        <div><div className="kpi-label">Précision</div><div className="kpi-value">{fmt.pct(at.precision, 1)}</div><div className="kpi-note">alertes justifiées</div></div>
        <div><div className="kpi-label">Rappel</div><div className="kpi-value">{fmt.pct(at.recall, 1)}</div><div className="kpi-note">surcharges annoncées</div></div>
        <div><div className="kpi-label">F1</div><div className="kpi-value">{fmt.dec(at.f1, 3)}</div><div className="kpi-note">max {fmt.dec(best.f1, 3)} à {fmt.dec(best.threshold, 3)}</div></div>
        <div><div className="kpi-label">Fausses alertes</div><div className={`kpi-value ${at.falseAlerts <= 2 ? "ok-t" : at.falseAlerts > 6 ? "danger-t" : ""}`}>{fmt.dec(at.falseAlerts, 2)}<small>/ machine-h</small></div><div className="kpi-note">budget d'exploitation : 2</div></div>
      </div>

      <div className="grid g-2">
        <div>
          <ResponsiveContainer width="100%" height={240}>
            <LineChart data={curve} margin={{ left: -10, right: 4 }} onClick={(e) => e?.activeLabel != null && setThreshold(Number(e.activeLabel))}>
              <CartesianGrid vertical={false} />
              <XAxis dataKey="threshold" type="number" domain={[0.5, 1]} tickFormatter={(v) => fmt.dec(v, 2)} />
              <YAxis domain={[0, 1]} tickFormatter={(v) => `${Math.round(v * 100)}`} unit=" %" width={52} />
              <Tooltip content={<ChartTip labelFormat={(v) => `seuil ${fmt.dec(v, 3)}`} valueFormat={(v) => fmt.pct(v, 1)} />} />
              <ReferenceLine x={t} stroke="var(--text)" strokeWidth={1} />
              <ReferenceLine x={opThreshold} stroke="var(--ok)" strokeDasharray="3 3" />
              <Line dataKey="precision" name="précision" stroke="var(--chart-1)" dot={false} strokeWidth={1.8} isAnimationActive={false} />
              <Line dataKey="recall" name="rappel" stroke="var(--chart-2)" dot={false} strokeWidth={1.8} isAnimationActive={false} />
              <Line dataKey="f1" name="F1" stroke="var(--chart-3)" dot={false} strokeWidth={1.8} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
          <Legend items={[["précision", "var(--chart-1)"], ["rappel", "var(--chart-2)"], ["F1", "var(--chart-3)"], ["seuil choisi", "var(--text)"], ["seuil d'exploitation", "var(--ok)", true]]} />
        </div>
        <div>
          <ResponsiveContainer width="100%" height={240}>
            <ScatterChart margin={{ left: -10, right: 8 }}>
              <CartesianGrid />
              <XAxis dataKey="x" type="number" domain={[0, 1]} name="rappel" tickFormatter={(v) => `${Math.round(v * 100)} %`} />
              <YAxis dataKey="y" type="number" domain={[0, 1]} name="précision" tickFormatter={(v) => `${Math.round(v * 100)} %`} width={52} />
              <ZAxis range={[14, 14]} />
              <Tooltip content={({ active, payload }) => active && payload?.length ? (
                <div className="tip"><div className="tip-title">seuil {fmt.dec(payload[0].payload.t, 2)}</div>rappel {fmt.pct(payload[0].payload.x)} · précision {fmt.pct(payload[0].payload.y)}</div>) : null} />
              <Scatter data={pr} fill="var(--chart-4)" line={{ stroke: "var(--chart-4)" }} isAnimationActive={false} />
              <ReferenceDot x={at.recall} y={at.precision} r={6} fill="var(--accent)" stroke="var(--surface)" />
            </ScatterChart>
          </ResponsiveContainer>
          <Legend items={[["courbe précision-rappel", "var(--chart-4)"], ["point du seuil choisi", "var(--accent)"]]} />
        </div>
      </div>
    </div>
  );
}
