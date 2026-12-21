import { useEffect, useRef, useState } from "react";

export function useApi(path, deps = []) {
  const [state, setState] = useState({ data: null, error: null, loading: true });
  useEffect(() => {
    let alive = true;
    fetch(path)
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(`${r.status} ${r.statusText}`))))
      .then((data) => alive && setState({ data, error: null, loading: false }))
      .catch((error) => alive && setState({ data: null, error, loading: false }));
    return () => {
      alive = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);
  return state;
}

/** The live state pushed every 2 s by the API on /ws/live (reconnects on loss). */
export function useLive(machine) {
  const [state, setState] = useState(null);
  const [connected, setConnected] = useState(false);
  const retry = useRef(null);
  useEffect(() => {
    let socket;
    let closed = false;
    const open = () => {
      const scheme = window.location.protocol === "https:" ? "wss" : "ws";
      const query = machine ? `?machine=${encodeURIComponent(machine)}` : "";
      socket = new WebSocket(`${scheme}://${window.location.host}/ws/live${query}`);
      socket.onopen = () => setConnected(true);
      socket.onmessage = (event) => setState(JSON.parse(event.data));
      socket.onclose = () => {
        setConnected(false);
        if (!closed) retry.current = setTimeout(open, 3000);
      };
    };
    open();
    return () => {
      closed = true;
      clearTimeout(retry.current);
      socket && socket.close();
    };
  }, [machine]);
  return { state, connected };
}

const nf = (digits) => new Intl.NumberFormat("fr-FR", { maximumFractionDigits: digits, minimumFractionDigits: digits });

export const fmt = {
  int: (v) => (v == null ? "–" : nf(0).format(v)),
  dec: (v, d = 1) => (v == null ? "–" : nf(d).format(v)),
  pct: (v, d = 1) => (v == null ? "–" : `${nf(d).format(v * 100)} %`),
  pctRaw: (v, d = 1) => (v == null ? "–" : `${nf(d).format(v)} %`),
  compact: (v) =>
    v == null ? "–" : new Intl.NumberFormat("fr-FR", { notation: "compact", maximumFractionDigits: 1 }).format(v),
  sec: (v, d = 1) => (v == null ? "–" : `${nf(d).format(v)} s`),
  clock: (iso) => (iso ? new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`).toLocaleTimeString("fr-FR") : "–"),
  // Trace time: second 0 of the trace is 1970-01-01 00:00 UTC (day 0).
  trace: (iso) => {
    if (!iso) return "–";
    const d = new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`);
    const day = Math.floor(d.getTime() / 86400000);
    return `J${day} ${d.toISOString().slice(11, 19)}`;
  },
  traceHour: (iso) => {
    const d = new Date(iso);
    return `J${Math.floor(d.getTime() / 86400000)} ${d.toISOString().slice(11, 13)}h`;
  },
};

export function Kpi({ label, value, unit, note, tone }) {
  return (
    <div className="card kpi">
      <div className="kpi-label">{label}</div>
      <div className={`kpi-value ${tone ? `${tone}-t` : ""}`}>
        {value}
        {unit && <small>{unit}</small>}
      </div>
      {note && <div className="kpi-note">{note}</div>}
    </div>
  );
}

export function ToolLink({ href, children }) {
  return (
    <a className="btn" href={href} target="_blank" rel="noreferrer">
      {children} <span className="arrow">↗</span>
    </a>
  );
}

export function PageHead({ eyebrow, title, lede, children }) {
  return (
    <div className="page-head">
      <div>
        {eyebrow && <div className="eyebrow">{eyebrow}</div>}
        <h1>{title}</h1>
        {lede && <p className="lede">{lede}</p>}
      </div>
      {children && <div className="head-links">{children}</div>}
    </div>
  );
}

export function Loading({ state }) {
  if (state.error) return <div className="card empty">Impossible de charger les données : {String(state.error.message)}</div>;
  return <div className="card empty">Chargement…</div>;
}

export function ChartTip({ active, payload, label, labelFormat, valueFormat }) {
  if (!active || !payload || !payload.length) return null;
  return (
    <div className="tip">
      <div className="tip-title">{labelFormat ? labelFormat(label) : label}</div>
      {payload.map((p) => (
        <div key={p.dataKey}>
          <span style={{ color: p.color }}>■</span> {p.name} : <span className="num">{valueFormat ? valueFormat(p.value, p) : p.value}</span>
        </div>
      ))}
    </div>
  );
}

export function Legend({ items }) {
  return (
    <div className="legend">
      {items.map(([label, color, dashed]) => (
        <span key={label}>
          <i style={{ background: dashed ? "transparent" : color, borderTop: dashed ? `2px dashed ${color}` : 0 }} />
          {label}
        </span>
      ))}
    </div>
  );
}

export function Logo({ size = 28 }) {
  return (
    <svg width={size} height={size} viewBox="0 0 32 32" aria-hidden="true">
      <rect width="32" height="32" rx="7" fill="var(--accent)" />
      <rect x="7" y="18" width="4" height="7" rx="1" fill="var(--surface)" />
      <rect x="14" y="12" width="4" height="13" rx="1" fill="var(--surface)" />
      <rect x="21" y="7" width="4" height="18" rx="1" fill="var(--surface)" opacity=".55" />
    </svg>
  );
}
