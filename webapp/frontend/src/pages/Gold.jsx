import { Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { ChartTip, fmt, Legend, Loading, PageHead, ToolLink, useApi } from "../lib.jsx";

const C = { a: "var(--chart-1)", b: "var(--chart-2)", c: "var(--chart-3)", d: "var(--chart-4)" };

export default function Gold() {
  const state = useApi("/api/gold");
  if (!state.data) return <Loading state={state} />;
  const { hourly, profile, days, machines, domains, links } = state.data;
  const hourTicks = hourly.filter((h, i) => i % 24 === 0).map((h) => h.hour_ts);
  return (
    <>
      <PageHead
        eyebrow="Couche Gold · gold.fact_usage_hourly, gold.usage_cube"
        title="Analyse Gold"
        lede="Charge des 4 023 machines sur les 8 jours de la trace. Les moyennes sont pondérées par le nombre de mesures ; les centiles sont exacts, calculés sur les mesures brutes."
      >
        <ToolLink href={`${links.grafana}/d/cloudopt-gold`}>Grafana Gold</ToolLink>
        <ToolLink href={`${links.superset}/superset/dashboard/cloudopt-gold/`}>Superset</ToolLink>
      </PageHead>

      <div className="card">
        <div className="card-head">
          <h2>CPU par heure de trace</h2>
          <p>moyenne et p95 moyen des machines</p>
        </div>
        <ResponsiveContainer width="100%" height={260}>
          <LineChart data={hourly} margin={{ left: -10, right: 8 }}>
            <CartesianGrid vertical={false} />
            <XAxis dataKey="hour_ts" ticks={hourTicks} tickFormatter={(v) => `J${Math.floor(new Date(v) / 864e5)}`} />
            <YAxis domain={[0, 100]} unit=" %" width={56} />
            <Tooltip content={<ChartTip labelFormat={fmt.traceHour} valueFormat={(v) => `${fmt.dec(v)} %`} />} />
            <Line dataKey="cpu_p95" name="CPU p95" stroke={C.b} dot={false} strokeWidth={1.6} isAnimationActive={false} />
            <Line dataKey="cpu_avg" name="CPU moyen" stroke={C.a} dot={false} strokeWidth={1.6} isAnimationActive={false} />
          </LineChart>
        </ResponsiveContainer>
        <Legend items={[["CPU moyen", C.a], ["CPU p95 (moyenne des machines)", C.b]]} />
      </div>

      <div className="section grid g-2">
        <div className="card">
          <div className="card-head">
            <h2>Surcharge CPU par heure</h2>
            <p>% des mesures avec CPU ≥ 80 %</p>
          </div>
          <ResponsiveContainer width="100%" height={200}>
            <LineChart data={hourly} margin={{ left: -10, right: 8 }}>
              <CartesianGrid vertical={false} />
              <XAxis dataKey="hour_ts" ticks={hourTicks} tickFormatter={(v) => `J${Math.floor(new Date(v) / 864e5)}`} />
              <YAxis unit=" %" width={52} />
              <Tooltip content={<ChartTip labelFormat={fmt.traceHour} valueFormat={(v) => `${fmt.dec(v, 2)} %`} />} />
              <Line dataKey="cpu_overload_pct" name="surcharge" stroke={C.b} dot={false} strokeWidth={1.6} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
        <div className="card">
          <div className="card-head">
            <h2>Profil d'une journée</h2>
            <p>CPU moyen par heure du jour, 8 jours cumulés</p>
          </div>
          <ResponsiveContainer width="100%" height={200}>
            <BarChart data={profile} margin={{ left: -10, right: 8 }}>
              <CartesianGrid vertical={false} />
              <XAxis dataKey="hour_of_day" tickFormatter={(v) => `${v}h`} interval={2} />
              <YAxis unit=" %" width={52} />
              <Tooltip content={<ChartTip labelFormat={(v) => `${v} h`} valueFormat={(v) => `${fmt.dec(v)} %`} />} />
              <Bar dataKey="cpu_avg" name="CPU moyen" fill={C.a} isAnimationActive={false} radius={[2, 2, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="section card">
        <div className="card-head">
          <h2>Par jour de trace</h2>
          <p>train : jours 0 à 5 · validation : jour 6 · test : jour 7</p>
        </div>
        <div className="table-wrap">
          <table className="data">
            <thead>
              <tr>
                <th>Jour</th><th>Rôle ML</th><th className="r">Mesures</th><th className="r">Machines</th>
                <th className="r">CPU moyen</th><th className="r">CPU p95</th><th className="r">Surcharge</th>
              </tr>
            </thead>
            <tbody>
              {days.map((d) => (
                <tr key={d.trace_day}>
                  <td className="num">J{d.trace_day}</td>
                  <td>{d.trace_day <= 5 ? <span className="badge">train</span> : d.trace_day === 6 ? <span className="badge warn">validation</span> : <span className="badge danger">test</span>}</td>
                  <td className="r num">{fmt.int(d.measure_count)}</td>
                  <td className="r num">{fmt.int(d.machine_count)}</td>
                  <td className="r num">{fmt.dec(d.cpu_avg)} %</td>
                  <td className="r num">{fmt.dec(d.cpu_p95, 0)} %</td>
                  <td className="r num">{fmt.dec(d.cpu_overload_rate_pct, 2)} %</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <div className="section grid g-2">
        <div className="card">
          <div className="card-head">
            <h2>Machines les plus en surcharge</h2>
            <p>sur les 8 jours</p>
          </div>
          <div className="table-wrap">
            <table className="data">
              <thead>
                <tr><th>Machine</th><th className="r">Domaine</th><th className="r">CPU moyen</th><th className="r">CPU p95</th><th style={{ width: "34%" }}>Surcharge</th></tr>
              </thead>
              <tbody>
                {machines.map((m) => (
                  <tr key={m.machine_id}>
                    <td className="num">{m.machine_id}</td>
                    <td className="r num">{m.failure_domain_1}</td>
                    <td className="r num">{fmt.dec(m.cpu_avg)} %</td>
                    <td className="r num">{fmt.dec(m.cpu_p95, 0)} %</td>
                    <td>
                      <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                        <div className="bar" style={{ flex: 1 }}><i style={{ width: `${m.cpu_overload_rate_pct}%`, background: "var(--chart-2)" }} /></div>
                        <span className="num" style={{ width: 52, textAlign: "right" }}>{fmt.dec(m.cpu_overload_rate_pct)} %</span>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
        <div className="card">
          <div className="card-head">
            <h2>Domaines de panne les plus chargés</h2>
            <p>failure_domain_1</p>
          </div>
          <div className="table-wrap">
            <table className="data">
              <thead>
                <tr><th>Domaine</th><th className="r">Machines</th><th className="r">CPU moyen</th><th className="r">CPU p95</th><th className="r">Surcharge</th></tr>
              </thead>
              <tbody>
                {domains.map((d) => (
                  <tr key={d.failure_domain_1}>
                    <td className="num">{d.failure_domain_1}</td>
                    <td className="r num">{fmt.int(d.machine_count)}</td>
                    <td className="r num">{fmt.dec(d.cpu_avg)} %</td>
                    <td className="r num">{fmt.dec(d.cpu_p95, 0)} %</td>
                    <td className="r num">{fmt.dec(d.cpu_overload_rate_pct, 2)} %</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </>
  );
}
