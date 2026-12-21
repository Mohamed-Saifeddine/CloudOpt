import { useEffect, useMemo, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import {
  Area,
  Bar,
  BarChart,
  Brush,
  CartesianGrid,
  Cell,
  ComposedChart,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { ChartTip, fmt, Legend, PageHead, ToolLink, useApi } from "../lib.jsx";

const DAYS = [0, 1, 2, 3, 4, 5, 6, 7];
const ROLE = (d) => (d <= 5 ? "train" : d === 6 ? "validation" : "test");
const LABEL = { cpu: "CPU", mem: "Mémoire" };
const ANIM = { isAnimationActive: true, animationDuration: 350 };

/** Report state in the URL: a filtered view can be shared or reloaded. */
function useFilters() {
  const [params, setParams] = useSearchParams();
  const get = (k) => params.get(k);
  const filters = {
    metric: get("metric") || "cpu",
    days: get("days") ? get("days").split(",").map(Number) : [],
    domain: get("domain") ? Number(get("domain")) : null,
    machine: get("machine"),
    hour: get("hour") != null ? Number(get("hour")) : null,
  };
  const set = (patch) => {
    const next = { ...filters, ...patch };
    const out = {};
    if (next.metric !== "cpu") out.metric = next.metric;
    if (next.days.length) out.days = next.days.join(",");
    if (next.domain != null) out.domain = String(next.domain);
    if (next.machine) out.machine = next.machine;
    if (next.hour != null) out.hour = String(next.hour);
    setParams(out, { replace: true });
  };
  return [filters, set];
}

function useExplore(filters) {
  const [state, setState] = useState({ data: null, loading: true, error: null });
  const query = new URLSearchParams({ metric: filters.metric });
  if (filters.days.length) query.set("days", filters.days.join(","));
  if (filters.domain != null) query.set("domain", filters.domain);
  if (filters.machine) query.set("machine", filters.machine);
  if (filters.hour != null) query.set("hour", filters.hour);
  const key = query.toString();
  useEffect(() => {
    let alive = true;
    setState((s) => ({ ...s, loading: true }));
    fetch(`/api/gold/explore?${key}`)
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(r.statusText))))
      .then((data) => alive && setState({ data, loading: false, error: null }))
      .catch((error) => alive && setState((s) => ({ ...s, loading: false, error })));
    return () => {
      alive = false;
    };
  }, [key]);
  return state;
}

function Search({ onPick }) {
  const [text, setText] = useState("");
  const [open, setOpen] = useState(false);
  const [found, setFound] = useState({ machines: [], domains: [] });
  const box = useRef(null);
  useEffect(() => {
    if (!text.trim()) return setFound({ machines: [], domains: [] });
    const t = setTimeout(() => fetch(`/api/gold/search?q=${encodeURIComponent(text)}`).then((r) => r.json()).then(setFound), 150);
    return () => clearTimeout(t);
  }, [text]);
  useEffect(() => {
    const close = (e) => box.current && !box.current.contains(e.target) && setOpen(false);
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, []);
  const pick = (patch) => {
    onPick(patch);
    setText("");
    setOpen(false);
  };
  return (
    <div className="search" ref={box}>
      <input
        className="input"
        placeholder="Machine ou domaine…"
        value={text}
        onChange={(e) => {
          setText(e.target.value);
          setOpen(true);
        }}
        onFocus={() => setOpen(true)}
      />
      {open && (found.machines.length > 0 || found.domains.length > 0) && (
        <div className="search-menu">
          {found.domains.map((d) => (
            <button key={`d${d}`} onClick={() => pick({ domain: d, machine: null })}>
              <span className="faint">domaine</span> {d}
            </button>
          ))}
          {found.machines.map((m) => (
            <button key={m} onClick={() => pick({ machine: m })}>
              <span className="faint">machine</span> {m}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

function FilterBar({ filters, set, loading }) {
  const chips = [];
  if (filters.days.length) chips.push(["days", `Jours ${filters.days.map((d) => `J${d}`).join(", ")}`, { days: [] }]);
  if (filters.hour != null) chips.push(["hour", `${filters.hour} h`, { hour: null }]);
  if (filters.domain != null) chips.push(["domain", `Domaine ${filters.domain}`, { domain: null }]);
  if (filters.machine) chips.push(["machine", `Machine ${filters.machine}`, { machine: null }]);
  const toggleDay = (d) =>
    set({ days: filters.days.includes(d) ? filters.days.filter((x) => x !== d) : [...filters.days, d].sort((a, b) => a - b) });
  return (
    <div className="filterbar">
      <div className="seg" role="group" aria-label="Mesure">
        {["cpu", "mem"].map((m) => (
          <button key={m} className={filters.metric === m ? "on" : ""} onClick={() => set({ metric: m })}>
            {LABEL[m]}
          </button>
        ))}
      </div>
      <div className="day-chips" role="group" aria-label="Jours">
        {DAYS.map((d) => (
          <button key={d} className={`${filters.days.includes(d) ? "on" : ""} role-${ROLE(d)}`} onClick={() => toggleDay(d)} title={ROLE(d)}>
            J{d}
          </button>
        ))}
      </div>
      <Search onPick={set} />
      <div className="active-filters">
        {chips.map(([k, label, clear]) => (
          <button key={k} className="chip" onClick={() => set(clear)} title="Retirer ce filtre">
            {label} <span>×</span>
          </button>
        ))}
        {chips.length > 0 && (
          <button className="link-btn" onClick={() => set({ days: [], hour: null, domain: null, machine: null })}>
            Tout effacer
          </button>
        )}
        {loading && <span className="faint loading-dot">mise à jour…</span>}
      </div>
    </div>
  );
}

function Spark({ data, dataKey, selected }) {
  return (
    <ResponsiveContainer width="100%" height={34}>
      <BarChart data={data} margin={{ top: 2, bottom: 0, left: 0, right: 0 }}>
        <Bar dataKey={dataKey} {...ANIM} radius={[1, 1, 0, 0]}>
          {data.map((d) => (
            <Cell key={d.trace_day} fill="var(--chart-1)" fillOpacity={!selected.length || selected.includes(d.trace_day) ? 0.9 : 0.25} />
          ))}
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  );
}

function KpiCard({ label, value, unit, data, dataKey, selected }) {
  return (
    <div className="card kpi">
      <div className="kpi-label">{label}</div>
      <div className="kpi-value">
        {value}
        {unit && <small>{unit}</small>}
      </div>
      {data && <Spark data={data} dataKey={dataKey} selected={selected} />}
    </div>
  );
}

function heatColor(value, max) {
  if (value == null) return "var(--surface-2)";
  const t = Math.max(0, Math.min(1, value / (max || 1)));
  return `color-mix(in srgb, var(--chart-2) ${Math.round(8 + t * 92)}%, var(--surface))`;
}

function Heatmap({ cells, filters, set, valueKey, unit }) {
  const [hover, setHover] = useState(null);
  const map = Object.fromEntries(cells.map((c) => [`${c.trace_day}-${c.hour_of_day}`, c]));
  const max = Math.max(...cells.map((c) => c[valueKey] || 0));
  const cw = 34;
  const ch = 24;
  return (
    <div style={{ position: "relative" }}>
      <svg viewBox={`0 0 ${40 + 24 * cw} ${30 + 8 * ch}`} className="heatmap">
        {Array.from({ length: 24 }).map((_, h) =>
          h % 3 === 0 ? (
            <text key={h} x={40 + h * cw + cw / 2} y={14} textAnchor="middle" className="axis">{h}h</text>
          ) : null,
        )}
        {DAYS.map((d) => (
          <g key={d}>
            <text x={30} y={30 + d * ch + ch / 2 + 4} textAnchor="end" className="axis">J{d}</text>
            {Array.from({ length: 24 }).map((_, h) => {
              const c = map[`${d}-${h}`];
              const dim = (filters.days.length && !filters.days.includes(d)) || (filters.hour != null && filters.hour !== h);
              return (
                <rect
                  key={h}
                  x={40 + h * cw + 1}
                  y={22 + d * ch + 1}
                  width={cw - 2}
                  height={ch - 2}
                  rx="2"
                  fill={heatColor(c?.[valueKey], max)}
                  opacity={dim ? 0.3 : 1}
                  className="cell"
                  onMouseEnter={() => setHover({ d, h, c })}
                  onMouseLeave={() => setHover(null)}
                  onClick={() => set(filters.hour === h && filters.days.length === 1 && filters.days[0] === d ? { days: [], hour: null } : { days: [d], hour: h })}
                />
              );
            })}
          </g>
        ))}
      </svg>
      <div className="heat-foot">
        <span className="faint">{hover ? `J${hover.d}, ${hover.h} h : ${fmt.dec(hover.c?.[valueKey], 2)} ${unit} · ${fmt.int(hover.c?.measures)} mesures` : "Survole une case ; clique pour filtrer ce jour et cette heure."}</span>
        <span className="heat-scale">
          <span className="faint">0</span>
          <i style={{ background: `linear-gradient(to right, ${heatColor(0, 1)}, ${heatColor(1, 1)})` }} />
          <span className="faint">{fmt.dec(max, 1)} {unit}</span>
        </span>
      </div>
    </div>
  );
}

export default function Gold() {
  const [filters, set] = useFilters();
  const { data, loading, error } = useExplore(filters);
  const links = useApi("/api/services").data?.links || {};
  const metric = LABEL[filters.metric];
  const hourly = data?.hourly || [];
  const ticks = useMemo(() => hourly.filter((h) => new Date(h.hour_ts).getUTCHours() === 0).map((h) => h.hour_ts), [hourly]);

  if (!data) return <div className="card empty">{error ? `Impossible de charger : ${error.message}` : "Chargement…"}</div>;
  const k = data.kpis;
  const scope = [
    filters.days.length ? `jours ${filters.days.map((d) => `J${d}`).join(", ")}` : "8 jours",
    filters.hour != null ? `${filters.hour} h` : null,
    filters.domain != null ? `domaine ${filters.domain}` : null,
    filters.machine ? `machine ${filters.machine}` : null,
  ].filter(Boolean).join(" · ");

  return (
    <>
      <PageHead
        eyebrow="Rapport interactif · gold.fact_usage_hourly"
        title="Analyse Gold"
        lede="Clique sur un jour, une heure, une case, un domaine ou une machine : tous les visuels se filtrent ensemble. Le filtre actif est dans l'adresse de la page, partageable."
      >
        <ToolLink href={`${links.grafana}/d/cloudopt-gold`}>Grafana Gold</ToolLink>
        <ToolLink href={`${links.superset}/superset/dashboard/cloudopt-gold/`}>Superset</ToolLink>
      </PageHead>

      <FilterBar filters={filters} set={set} loading={loading} />

      <div className={`report ${loading ? "is-loading" : ""}`}>
        <div className="grid g-6">
          <KpiCard label="Mesures" value={fmt.compact(k.measures)} data={data.by_day} dataKey="measures" selected={filters.days} />
          <KpiCard label="Machines" value={fmt.int(k.machines)} data={data.by_day} dataKey="machines" selected={filters.days} />
          <KpiCard label={`${metric} moyen`} value={fmt.dec(k.avg)} unit="%" data={data.by_day} dataKey="avg" selected={filters.days} />
          <KpiCard label={`${metric} p95 horaire`} value={fmt.dec(k.p95)} unit="%" data={data.by_day} dataKey="p95" selected={filters.days} />
          <KpiCard label="Mesures en surcharge" value={fmt.dec(k.overload_pct, 2)} unit="%" data={data.by_day} dataKey="overload_pct" selected={filters.days} />
          <KpiCard label="Heures-machine saturées" value={fmt.int(k.saturated_hours)} data={data.by_day} dataKey="saturated_hours" selected={filters.days} />
        </div>

        <div className="section card">
          <div className="card-head">
            <div>
              <h2>{metric} heure par heure</h2>
              <p>{scope} · glisse la barre du bas pour zoomer · clique un point pour filtrer son jour</p>
            </div>
            <Legend items={[[`${metric} moyen`, "var(--chart-1)"], ["p95 horaire moyen", "var(--chart-2)"], ["surcharge (axe droit)", "var(--danger)"]]} />
          </div>
          <ResponsiveContainer width="100%" height={300}>
            <ComposedChart
              data={hourly}
              margin={{ left: -10, right: 0 }}
              onClick={(e) => e?.activeLabel && set({ days: [Math.floor(new Date(e.activeLabel) / 864e5)] })}
            >
              <CartesianGrid vertical={false} />
              <XAxis dataKey="hour_ts" ticks={ticks} tickFormatter={(v) => `J${Math.floor(new Date(v) / 864e5)}`} />
              <YAxis yAxisId="l" domain={[0, 100]} unit=" %" width={56} />
              <YAxis yAxisId="r" orientation="right" unit=" %" width={52} />
              <Tooltip content={<ChartTip labelFormat={fmt.traceHour} valueFormat={(v) => `${fmt.dec(v, 2)} %`} />} />
              <Area yAxisId="l" dataKey="p95" name="p95 horaire" stroke="var(--chart-2)" fill="var(--chart-2)" fillOpacity={0.12} strokeWidth={1.4} dot={false} {...ANIM} />
              <Line yAxisId="l" dataKey="avg" name={`${metric} moyen`} stroke="var(--chart-1)" strokeWidth={1.8} dot={false} {...ANIM} />
              <Line yAxisId="r" dataKey="overload_pct" name="surcharge" stroke="var(--danger)" strokeWidth={1} dot={false} strokeOpacity={0.8} {...ANIM} />
              {hourly.length > 30 && <Brush dataKey="hour_ts" height={22} travellerWidth={8} stroke="var(--border-strong)" fill="var(--surface-2)" tickFormatter={fmt.traceHour} />}
            </ComposedChart>
          </ResponsiveContainer>
        </div>

        <div className="section grid g-2">
          <div className="card">
            <div className="card-head">
              <div><h2>Par jour</h2><p>clique pour filtrer, Ctrl/Cmd-clic pour en ajouter</p></div>
            </div>
            <ResponsiveContainer width="100%" height={210}>
              <BarChart data={data.by_day} margin={{ left: -10, right: 8 }}>
                <CartesianGrid vertical={false} />
                <XAxis dataKey="trace_day" tickFormatter={(d) => `J${d}`} />
                <YAxis unit=" %" width={52} />
                <Tooltip cursor={{ fill: "var(--surface-2)" }} content={<ChartTip labelFormat={(d) => `Jour ${d} (${ROLE(d)})`} valueFormat={(v) => `${fmt.dec(v, 2)} %`} />} />
                <Bar
                  dataKey="avg"
                  name={`${metric} moyen`}
                  radius={[3, 3, 0, 0]}
                  {...ANIM}
                  onClick={(d, i, e) => {
                    const day = (d.payload || d).trace_day;
                    const multi = e?.ctrlKey || e?.metaKey;
                    if (multi) set({ days: filters.days.includes(day) ? filters.days.filter((x) => x !== day) : [...filters.days, day].sort() });
                    else set({ days: filters.days.length === 1 && filters.days[0] === day ? [] : [day] });
                  }}
                  style={{ cursor: "pointer" }}
                >
                  {data.by_day.map((d) => (
                    <Cell key={d.trace_day} fill={d.trace_day === 7 ? "var(--danger)" : d.trace_day === 6 ? "var(--chart-2)" : "var(--chart-1)"}
                      fillOpacity={!filters.days.length || filters.days.includes(d.trace_day) ? 0.9 : 0.25} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
            <Legend items={[["train (J0-J5)", "var(--chart-1)"], ["validation (J6)", "var(--chart-2)"], ["test (J7)", "var(--danger)"]]} />
          </div>
          <div className="card">
            <div className="card-head">
              <div><h2>Profil horaire</h2><p>{metric} moyen par heure du jour · clique pour filtrer une heure</p></div>
            </div>
            <ResponsiveContainer width="100%" height={210}>
              <BarChart data={data.by_hour} margin={{ left: -10, right: 8 }}>
                <CartesianGrid vertical={false} />
                <XAxis dataKey="hour_of_day" tickFormatter={(h) => `${h}h`} interval={2} />
                <YAxis unit=" %" width={52} />
                <Tooltip cursor={{ fill: "var(--surface-2)" }} content={<ChartTip labelFormat={(h) => `${h} h`} valueFormat={(v) => `${fmt.dec(v, 2)} %`} />} />
                <Bar dataKey="avg" name={`${metric} moyen`} radius={[2, 2, 0, 0]} {...ANIM} style={{ cursor: "pointer" }}
                  onClick={(d) => { const h = (d.payload || d).hour_of_day; set({ hour: filters.hour === h ? null : h }); }}>
                  {data.by_hour.map((d) => (
                    <Cell key={d.hour_of_day} fill="var(--chart-1)" fillOpacity={filters.hour == null || filters.hour === d.hour_of_day ? 0.9 : 0.25} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="section card">
          <div className="card-head">
            <div><h2>Surcharge par jour et par heure</h2><p>% des mesures avec {metric} ≥ 80 % · la journée type change d'un jour à l'autre</p></div>
          </div>
          <Heatmap cells={data.heat} filters={filters} set={set} valueKey="overload_pct" unit="%" />
        </div>

        <div className="section grid g-2" style={{ gridTemplateColumns: "1fr 1.35fr" }}>
          <div className="card">
            <div className="card-head"><div><h2>Domaines de panne</h2><p>les 15 plus en surcharge · clique pour filtrer</p></div></div>
            <ResponsiveContainer width="100%" height={380}>
              <BarChart data={data.domains} layout="vertical" margin={{ left: 0, right: 16 }}>
                <CartesianGrid horizontal={false} />
                <XAxis type="number" unit=" %" />
                <YAxis type="category" dataKey="domain" width={44} tickFormatter={(d) => `${d}`} />
                <Tooltip cursor={{ fill: "var(--surface-2)" }} content={<ChartTip labelFormat={(d) => `Domaine ${d}`} valueFormat={(v, p) => `${fmt.dec(v, 2)} % · ${p.payload.machines} machines`} />} />
                <Bar dataKey="overload_pct" name="surcharge" radius={[0, 3, 3, 0]} {...ANIM} style={{ cursor: "pointer" }}
                  onClick={(d) => { const dom = (d.payload || d).domain; set({ domain: filters.domain === dom ? null : dom, machine: null }); }}>
                  {data.domains.map((d) => (
                    <Cell key={d.domain} fill="var(--chart-2)" fillOpacity={filters.domain == null || filters.domain === d.domain ? 0.9 : 0.25} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
          <div className="card">
            <div className="card-head"><div><h2>Machines</h2><p>les 15 plus en surcharge dans la sélection · clique une ligne pour le détail</p></div></div>
            <div className="table-wrap">
              <table className="data clickable">
                <thead>
                  <tr><th>Machine</th><th className="r">Domaine</th><th className="r">{metric} moyen</th><th className="r">p95</th><th style={{ width: "36%" }}>Surcharge</th></tr>
                </thead>
                <tbody>
                  {data.machines.map((m) => {
                    const top = data.machines[0]?.overload_pct || 1;
                    return (
                      <tr key={m.machine_id} className={filters.machine === m.machine_id ? "hl" : ""}
                        onClick={() => set({ machine: filters.machine === m.machine_id ? null : m.machine_id })}>
                        <td className="num">{m.machine_id}</td>
                        <td className="r num">{m.domain}</td>
                        <td className="r num">{fmt.dec(m.avg)} %</td>
                        <td className="r num">{fmt.dec(m.p95, 0)} %</td>
                        <td>
                          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                            <div className="bar" style={{ flex: 1 }}><i style={{ width: `${(m.overload_pct / top) * 100}%`, background: "var(--chart-2)" }} /></div>
                            <span className="num" style={{ width: 54, textAlign: "right" }}>{fmt.dec(m.overload_pct, 1)} %</span>
                          </div>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>
        </div>

        {filters.machine && data.machine_detail && (
          <div className="section card">
            <div className="card-head">
              <div>
                <h2>Machine {filters.machine}</h2>
                <p>{metric} heure par heure · {fmt.int(k.machine_hours)} heures mesurées · surcharge {fmt.dec(k.overload_pct, 2)} %</p>
              </div>
              <button className="btn" onClick={() => set({ machine: null })}>Fermer</button>
            </div>
            <ResponsiveContainer width="100%" height={230}>
              <LineChart data={data.machine_detail} margin={{ left: -10, right: 8 }}>
                <CartesianGrid vertical={false} />
                <XAxis dataKey="hour_ts" tickFormatter={fmt.traceHour} minTickGap={60} />
                <YAxis domain={[0, 100]} unit=" %" width={56} />
                <Tooltip content={<ChartTip labelFormat={fmt.traceHour} valueFormat={(v) => `${fmt.dec(v, 1)} %`} />} />
                <Line dataKey="p95" name="p95" stroke="var(--chart-2)" dot={false} strokeWidth={1.4} {...ANIM} />
                <Line dataKey="avg" name="moyenne" stroke="var(--chart-1)" dot={false} strokeWidth={1.8} {...ANIM} />
              </LineChart>
            </ResponsiveContainer>
            <Legend items={[["moyenne horaire", "var(--chart-1)"], ["p95 horaire", "var(--chart-2)"]]} />
          </div>
        )}
      </div>
    </>
  );
}
