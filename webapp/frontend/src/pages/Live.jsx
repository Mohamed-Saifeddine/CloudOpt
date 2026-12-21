import { useMemo, useState } from "react";
import { CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { ChartTip, fmt, Kpi, Legend, PageHead, ToolLink, useApi, useLive } from "../lib.jsx";

const W = 1120;
const NODE_W = 156;
const NODE_H = 92;
const Y = 34;

function Flow({ live }) {
  const last = live?.batches?.at(-1);
  const progress = live?.progress?.at(-1);
  const active = live?.active;
  const nodes = [
    { id: "machines", t: "Machines", s: "rejeu de la trace", v: progress ? `${fmt.int(progress.input_rows_per_second)}/s` : "–", v2: "mesures JSON" },
    { id: "kafka", t: "Kafka", s: "cloudopt.machine-usage", v: progress ? fmt.compact(progress.kafka_latest_offset) : "–", v2: progress ? `retard ${fmt.int(progress.lag_messages)}` : "messages" },
    { id: "spark", t: "Spark Streaming", s: "micro-batch de 10 s", v: last ? `n° ${last.batch_id}` : "–", v2: last ? `${fmt.sec(last.processing_seconds)} · ${fmt.int(last.input_rows)} mes.` : "" },
    { id: "model", t: `Modèle v${last?.model_version || "–"}`, s: "39 features, GBT", v: last ? fmt.int(last.predicted_rows) : "–", v2: "surcharges prévues" },
    { id: "postgres", t: "PostgreSQL", s: "live.predictions", v: fmt.compact(live?.totals?.predictions), v2: "prédictions" },
    { id: "alerts", t: "Alertes", s: "cloudopt.overload-alerts", v: fmt.int(live?.totals?.alerts), v2: last ? `+${last.alerts} ce batch` : "" },
  ];
  const gap = (W - 40 - nodes.length * NODE_W) / (nodes.length - 1);
  const x = (i) => 20 + i * (NODE_W + gap);
  const edges = [0, 1, 2, 3].map((i) => ({ from: i, to: i + 1, path: `M ${x(i) + NODE_W} ${Y + NODE_H / 2} H ${x(i + 1)}` }));
  const alertPath = `M ${x(3) + NODE_W / 2} ${Y + NODE_H} V ${Y + NODE_H + 34} H ${x(5) + NODE_W / 2} V ${Y + NODE_H}`;
  const rate = progress?.input_rows_per_second || 0;
  const packets = active ? Math.max(2, Math.min(6, Math.round(rate / 80))) : 0;
  return (
    <svg className="flow" viewBox={`0 0 ${W} 190`}>
      {edges.map((e, i) => (
        <g key={i}>
          <path id={`edge-${i}`} className="edge" d={e.path} />
          {Array.from({ length: packets }).map((_, k) => (
            <circle key={k} r="3.2" className="packet">
              <animateMotion dur="1.6s" repeatCount="indefinite" begin={`${(k * 1.6) / packets}s`}>
                <mpath href={`#edge-${i}`} />
              </animateMotion>
            </circle>
          ))}
        </g>
      ))}
      <path id="edge-alert" className="edge" d={alertPath} strokeDasharray="4 4" />
      <text className="edge-label" x={(x(3) + x(5) + NODE_W) / 2} y={Y + NODE_H + 50} textAnchor="middle">
        une alerte par nouvel épisode de surcharge
      </text>
      {active && last?.alerts > 0 &&
        Array.from({ length: Math.min(3, last.alerts) }).map((_, k) => (
          <circle key={k} r="3.6" className="packet alert">
            <animateMotion dur="2.4s" repeatCount="indefinite" begin={`${k * 0.8}s`}>
              <mpath href="#edge-alert" />
            </animateMotion>
          </circle>
        ))}
      {nodes.map((n, i) => (
        <g key={n.id} className={`node ${active ? "hot" : ""}`}>
          <rect x={x(i)} y={Y} width={NODE_W} height={NODE_H} rx="6" />
          <text className="t" x={x(i) + 12} y={Y + 22}>{n.t}</text>
          <text className="s" x={x(i) + 12} y={Y + 39}>{n.s}</text>
          <text className="v" x={x(i) + 12} y={Y + 64}>{n.v}</text>
          <text className="v2" x={x(i) + 12} y={Y + 81}>{n.v2}</text>
        </g>
      ))}
      <text className="tag" x="20" y="20">CHAÎNE EN DIRECT</text>
    </svg>
  );
}

function Follow({ live, machine, setMachine }) {
  const options = useApi("/api/live/machines", [live?.totals?.alerts > 0]);
  const data = (live?.followed || []).map((p) => ({
    t: p.event_ts,
    cpu: p.cpu_util_percent,
    prob: p.overload_probability != null ? p.overload_probability * 100 : null,
    seuil: p.threshold * 100,
  }));
  const list = options.data || [];
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2>Suivre une machine</h2>
          <p>CPU mesuré et probabilité de surcharge calculée par le modèle, 120 dernières mesures</p>
        </div>
        <select className="input" value={machine || ""} onChange={(e) => setMachine(e.target.value || null)}>
          <option value="">Choisir une machine…</option>
          {list.map((m) => <option key={m} value={m}>{m}</option>)}
          {machine && !list.includes(machine) && <option value={machine}>{machine}</option>}
        </select>
      </div>
      {machine && data.length ? (
        <>
          <ResponsiveContainer width="100%" height={230}>
            <LineChart data={data} margin={{ left: -10, right: 8 }}>
              <CartesianGrid vertical={false} />
              <XAxis dataKey="t" tickFormatter={(v) => fmt.trace(v).slice(3, 8)} minTickGap={40} />
              <YAxis domain={[0, 100]} unit=" %" width={56} />
              <Tooltip content={<ChartTip labelFormat={fmt.trace} valueFormat={(v) => `${fmt.dec(v)} %`} />} />
              <ReferenceLine y={80} stroke="var(--faint)" strokeDasharray="2 4" />
              <Line dataKey="cpu" name="CPU" stroke="var(--chart-1)" dot={false} strokeWidth={1.5} isAnimationActive={false} />
              <Line dataKey="prob" name="probabilité" stroke="var(--chart-2)" dot={false} strokeWidth={1.5} isAnimationActive={false} />
              <Line dataKey="seuil" name="seuil d'alerte" stroke="var(--danger)" dot={false} strokeWidth={1} strokeDasharray="5 4" isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
          <Legend items={[["CPU mesuré", "var(--chart-1)"], ["probabilité de surcharge dans 5 min", "var(--chart-2)"], ["seuil d'alerte", "var(--danger)", true], ["80 % de CPU", "var(--faint)", true]]} />
        </>
      ) : (
        <div className="empty">Choisis une machine : les plus alertées sont en tête de liste.</div>
      )}
    </div>
  );
}

export default function Live() {
  const [machine, setMachine] = useState(null);
  const { state: live, connected } = useLive(machine);
  const links = useApi("/api/services").data?.links || {};
  const last = live?.batches?.at(-1);
  const progress = live?.progress?.at(-1);
  const series = useMemo(() => {
    const byBatch = Object.fromEntries((live?.progress || []).map((p) => [p.batch_id, p]));
    return (live?.batches || []).map((b) => ({
      t: b.processed_at,
      arrivee: byBatch[b.batch_id]?.input_rows_per_second,
      traitement: byBatch[b.batch_id]?.processed_rows_per_second,
      duree: b.processing_seconds,
      latence: b.mean_latency_seconds,
    }));
  }, [live]);
  const status = !connected ? (
    <span className="badge">connexion…</span>
  ) : live?.active ? (
    <span className="badge ok"><span className="dot pulse" /> flux actif</span>
  ) : (
    <span className="badge warn"><span className="dot" /> flux à l'arrêt</span>
  );
  const q = live?.quality;
  return (
    <>
      <PageHead
        eyebrow="Kafka → Spark Structured Streaming → modèle → PostgreSQL · mise à jour toutes les 2 s"
        title="Temps réel"
        lede="Les mesures des machines arrivent dans Kafka ; toutes les 10 s, Spark lit les nouvelles, calcule les features avec le code de Gold, applique le modèle champion et publie les alertes."
      >
        {status}
        <ToolLink href={`${links.kafka_ui || "#"}/ui/clusters/cloudopt/all-topics/cloudopt.machine-usage/messages`}>Kafka UI</ToolLink>
        <ToolLink href={`${links.grafana || "#"}/d/cloudopt-live`}>Grafana Live</ToolLink>
      </PageHead>

      <div className="card">
        <Flow live={live} />
        {live && !live.active && (
          <div className="empty" style={{ paddingTop: 4 }}>
            Aucun micro-batch depuis {fmt.int(live.seconds_since_last_batch)} s. Pour relancer une démo :
            <pre>
              {"docker compose --profile stream up -d kafka kafka-ui\n" +
                "docker compose exec -d notebook python src/pipelines/06c_stream_predict.py --idle-stop-seconds 900\n" +
                "docker compose exec notebook python src/pipelines/06b_replay_to_kafka.py --speed 10 --minutes 60"}
            </pre>
          </div>
        )}
      </div>

      <div className="section grid g-6">
        <Kpi label="Mesures entrantes" value={fmt.int(progress?.input_rows_per_second)} unit="/s" note="débit Kafka" />
        <Kpi label="Retard de Spark" value={fmt.int(progress?.lag_messages)} unit="msg" note="dans Kafka, pas encore lus" tone={progress?.lag_messages > 10000 ? "warn" : undefined} />
        <Kpi label="Durée d'un batch" value={fmt.dec(last?.processing_seconds)} unit="s" note="sous 10 s : Spark suit" tone={last?.processing_seconds > 10 ? "danger" : undefined} />
        <Kpi label="Kafka → résultat" value={fmt.dec(last?.mean_latency_seconds)} unit="s" note="latence moyenne" />
        <Kpi label="Précision (≈15 min)" value={fmt.pct(q?.precision, 0)} note="vérité connue 5 min après" />
        <Kpi label="Rappel (≈15 min)" value={fmt.pct(q?.recall, 0)} note={`${fmt.compact(q?.checked)} prédictions vérifiées`} />
      </div>

      <div className="section grid g-2">
        <div className="card">
          <div className="card-head"><h2>Débit</h2><p>arrivée dans Kafka et traitement par Spark, mesures/s</p></div>
          <ResponsiveContainer width="100%" height={190}>
            <LineChart data={series} margin={{ left: -6, right: 8 }}>
              <CartesianGrid vertical={false} />
              <XAxis dataKey="t" tickFormatter={fmt.clock} minTickGap={50} />
              <YAxis width={50} />
              <Tooltip content={<ChartTip labelFormat={fmt.clock} valueFormat={(v) => fmt.int(v)} />} />
              <Line dataKey="arrivee" name="arrivée" stroke="var(--chart-1)" dot={false} strokeWidth={1.6} isAnimationActive={false} />
              <Line dataKey="traitement" name="traitement" stroke="var(--chart-3)" dot={false} strokeWidth={1.6} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
          <Legend items={[["arrivée (Kafka)", "var(--chart-1)"], ["capacité de traitement (Spark)", "var(--chart-3)"]]} />
        </div>
        <div className="card">
          <div className="card-head"><h2>Micro-batches</h2><p>durée de traitement et latence Kafka → résultat, secondes</p></div>
          <ResponsiveContainer width="100%" height={190}>
            <LineChart data={series} margin={{ left: -6, right: 8 }}>
              <CartesianGrid vertical={false} />
              <XAxis dataKey="t" tickFormatter={fmt.clock} minTickGap={50} />
              <YAxis width={50} />
              <Tooltip content={<ChartTip labelFormat={fmt.clock} valueFormat={(v) => fmt.sec(v)} />} />
              <ReferenceLine y={10} stroke="var(--faint)" strokeDasharray="2 4" />
              <Line dataKey="duree" name="traitement" stroke="var(--chart-2)" dot={false} strokeWidth={1.6} isAnimationActive={false} />
              <Line dataKey="latence" name="latence" stroke="var(--chart-1)" dot={false} strokeWidth={1.6} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
          <Legend items={[["durée du batch", "var(--chart-2)"], ["latence moyenne", "var(--chart-1)"], ["intervalle de 10 s", "var(--faint)", true]]} />
        </div>
      </div>

      <div className="section grid g-2" style={{ gridTemplateColumns: "1.45fr 1fr" }}>
        <div className="card">
          <div className="card-head">
            <h2>Dernières mesures traitées</h2>
            <p>batch n° {last?.batch_id ?? "–"} · de l'arrivée dans Kafka au résultat</p>
          </div>
          <div className="table-wrap">
            <table className="data">
              <thead>
                <tr><th>Machine</th><th>Temps de trace</th><th className="r">CPU</th><th className="r">Probabilité</th><th>Reçu Kafka</th><th>Résultat</th><th className="r">Délai</th></tr>
              </thead>
              <tbody>
                {(live?.measures || []).map((m) => {
                  const delay = (new Date(`${m.scored_at}Z`) - new Date(`${m.kafka_ts}Z`)) / 1000;
                  return (
                    <tr key={`${m.machine_id}-${m.event_ts}`} className={`new ${m.predicted_overload ? "hl" : ""}`}>
                      <td className="num"><a href="#follow" onClick={() => setMachine(m.machine_id)}>{m.machine_id}</a></td>
                      <td className="num muted">{fmt.trace(m.event_ts)}</td>
                      <td className="r num">{m.cpu_util_percent} %</td>
                      <td className={`r num ${m.overload_probability >= m.threshold ? "danger-t" : ""}`}>{fmt.dec(m.overload_probability, 3)}</td>
                      <td className="num muted">{fmt.clock(m.kafka_ts)}</td>
                      <td className="num muted">{fmt.clock(m.scored_at)}</td>
                      <td className="r num">{fmt.sec(delay)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
        <div className="card">
          <div className="card-head"><h2>Alertes publiées</h2><p>topic cloudopt.overload-alerts</p></div>
          <div className="table-wrap">
            <table className="data">
              <thead><tr><th>Publiée</th><th>Machine</th><th className="r">CPU</th><th className="r">Prob.</th></tr></thead>
              <tbody>
                {(live?.alerts || []).map((a) => (
                  <tr key={`${a.machine_id}-${a.event_ts}`} className="new">
                    <td className="num muted">{fmt.clock(a.scored_at)}</td>
                    <td className="num"><a href="#follow" onClick={() => setMachine(a.machine_id)}>{a.machine_id}</a></td>
                    <td className="r num">{a.cpu_util_percent} %</td>
                    <td className="r num danger-t">{fmt.dec(a.overload_probability, 3)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <div className="section" id="follow">
        <Follow live={live} machine={machine} setMachine={setMachine} />
      </div>
    </>
  );
}
