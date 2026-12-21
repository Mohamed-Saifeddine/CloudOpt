import { Link } from "react-router-dom";
import { fmt, Kpi, Loading, PageHead, ToolLink, useApi } from "../lib.jsx";

function Architecture() {
  const batch = [
    ["Trace Alibaba", "CSV 2018"],
    ["Bronze", "Delta brut"],
    ["Silver", "nettoyé"],
    ["Qualité", "Great Expectations"],
    ["Gold", "agrégats, features"],
    ["MLlib + MLflow", "modèle champion"],
  ];
  const live = [
    ["Machines", "mesures 10 s"],
    ["Kafka", "transport"],
    ["Spark Streaming", "features + modèle"],
    ["PostgreSQL", "prédictions"],
    ["Alertes", "Kafka, Grafana, site"],
  ];
  const W = 1080;
  const row = (items, y, tag) => {
    const w = 150;
    const gap = (W - 40 - items.length * w) / (items.length - 1);
    return (
      <g>
        <text className="tag" x="20" y={y - 12}>{tag}</text>
        {items.map(([t, s], i) => {
          const x = 20 + i * (w + gap);
          return (
            <g key={t} className="node">
              <rect x={x} y={y} width={w} height="52" rx="6" />
              <text className="t" x={x + 12} y={y + 22}>{t}</text>
              <text className="s" x={x + 12} y={y + 40}>{s}</text>
              {i < items.length - 1 && (
                <path className="edge" d={`M ${x + w} ${y + 26} H ${x + w + gap - 6}`} markerEnd="url(#arrow)" />
              )}
            </g>
          );
        })}
      </g>
    );
  };
  return (
    <svg className="flow" viewBox={`0 0 ${W} 230`}>
      <defs>
        <marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
          <path d="M0 0 L8 4 L0 8" fill="none" stroke="var(--faint)" strokeWidth="1.3" />
        </marker>
      </defs>
      {row(batch, 30, "BATCH · AIRFLOW")}
      {row(live, 150, "TEMPS RÉEL")}
      <path className="edge" d="M 1000 82 V 112 H 470 V 150" strokeDasharray="4 4" markerEnd="url(#arrow)" />
      <text className="edge-label" x="560" y="106">le même modèle et le même code de features</text>
    </svg>
  );
}

export default function Home() {
  const state = useApi("/api/overview");
  const services = useApi("/api/services");
  if (!state.data) return <Loading state={state} />;
  const { gold, rows, champion, links } = state.data;
  const liveAt = services.data?.last_batch_at;
  return (
    <>
      <PageHead
        eyebrow="Alibaba Cluster Trace 2018 · 4 023 machines · 8 jours"
        title="CloudOpt"
        lede="Plateforme de surveillance prédictive des ressources cloud. Elle nettoie et agrège le trace d'un datacenter, prévoit cinq minutes à l'avance qu'une machine va dépasser 80 % de CPU, et le fait en temps réel sur le flux des mesures."
      >
        <ToolLink href={links.grafana}>Grafana</ToolLink>
        <ToolLink href={links.superset}>Superset</ToolLink>
      </PageHead>

      <div className="grid g-4">
        <Kpi label="Mesures traitées" value={fmt.compact(gold?.measure_count)} note={`${fmt.int(rows.removed)} lignes invalides retirées`} />
        <Kpi label="CPU moyen" value={fmt.dec(gold?.cpu_avg)} unit="%" note={`p95 : ${fmt.dec(gold?.cpu_p95, 0)} %`} />
        <Kpi label="Mesures en surcharge CPU" value={fmt.dec(gold?.cpu_overload_rate_pct, 2)} unit="%" note="CPU ≥ 80 %" />
        <Kpi
          label="Modèle en production"
          value={champion ? `v${champion.version}` : "–"}
          note={champion ? `tour ${champion.round}, seuil ${champion.threshold}` : "MLflow injoignable"}
        />
      </div>

      <div className="section">
        <div className="card">
          <div className="card-head">
            <h2>Architecture</h2>
            <p>Lakehouse Delta sur MinIO, orchestré par Airflow ; flux Kafka traité par Spark Structured Streaming.</p>
          </div>
          <Architecture />
        </div>
      </div>

      <div className="section grid g-3">
        <Link to="/analyse" className="card" style={{ color: "inherit", textDecoration: "none" }}>
          <div className="eyebrow">02</div>
          <h2>Analyse Gold</h2>
          <p className="muted" style={{ marginTop: 6 }}>
            Charge CPU et mémoire heure par heure sur 8 jours, profil journalier, machines et domaines de panne les plus
            chargés.
          </p>
        </Link>
        <Link to="/temps-reel" className="card" style={{ color: "inherit", textDecoration: "none" }}>
          <div className="eyebrow">03</div>
          <h2>Temps réel</h2>
          <p className="muted" style={{ marginTop: 6 }}>
            La chaîne Machines → Kafka → Spark → modèle → alertes en direct, mesure par mesure.{" "}
            {liveAt ? <span>Dernier micro-batch à {fmt.clock(liveAt)}.</span> : null}
          </p>
        </Link>
        <Link to="/modele" className="card" style={{ color: "inherit", textDecoration: "none" }}>
          <div className="eyebrow">04</div>
          <h2>Modèle</h2>
          <p className="muted" style={{ marginTop: 6 }}>
            Les candidats comparés, le champion, son évaluation sur un jour jamais vu et le seuil d'exploitation.
          </p>
        </Link>
      </div>

      <div className="section card">
        <div className="card-head">
          <h2>Du brut au modèle</h2>
          <Link to="/pipeline">Détail du pipeline →</Link>
        </div>
        <div className="grid g-4">
          <div><div className="kpi-label">Bronze</div><div className="num">{fmt.int(rows.bronze)}</div></div>
          <div><div className="kpi-label">Silver</div><div className="num">{fmt.int(rows.silver)}</div></div>
          <div><div className="kpi-label">Gold (features)</div><div className="num">{fmt.int(rows.gold_features)}</div></div>
          <div><div className="kpi-label">Seuil d'exploitation</div><div className="num">{champion?.operating_threshold || "–"}</div></div>
        </div>
      </div>
    </>
  );
}
