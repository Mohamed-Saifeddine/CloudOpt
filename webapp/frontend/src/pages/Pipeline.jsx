import { fmt, Loading, PageHead, ToolLink, useApi } from "../lib.jsx";

const TASK_NAMES = {
  bronze_ingest: "Ingestion Bronze",
  build_silver: "Construction Silver",
  check_silver_quality: "Porte qualité",
  build_gold: "Construction Gold",
  load_gold_postgres: "Chargement PostgreSQL",
  prepare_training_sample: "Échantillon d'entraînement",
  train_compare_models: "Entraînement et comparaison",
  evaluate_test: "Évaluation sur le test",
  promote_champion: "Promotion du champion",
};

function State({ value }) {
  if (value === "success") return <span className="badge ok">réussie</span>;
  if (value === "skipped") return <span className="badge">désactivée</span>;
  if (value === "failed") return <span className="badge danger">échec</span>;
  return <span className="badge warn">{value}</span>;
}

export default function Pipeline() {
  const state = useApi("/api/pipeline");
  if (!state.data) return <Loading state={state} />;
  const { stages, quality, gold, airflow, ci, links } = state.data;
  const runs = [...airflow].reverse();
  return (
    <>
      <PageHead
        eyebrow="Architecture médaillon · Delta Lake sur MinIO · Airflow · GitHub Actions"
        title="Pipeline de données"
        lede="Chaque couche est contrôlée avant la suivante : Silver recompte Bronze, la porte qualité bloque Gold en cas d'erreur critique, Gold recompte chaque ligne Silver."
      >
        <ToolLink href={links.airflow}>Airflow</ToolLink>
        <ToolLink href={links.minio}>MinIO</ToolLink>
      </PageHead>

      <div className="stages">
        {stages.map((s, i) => (
          <div className="stage" key={s.key}>
            <div className="stage-step">0{i + 1}</div>
            <h3>{s.title}</h3>
            <span className="num">{s.rows != null ? fmt.int(s.rows) : s.ok === true ? "✓" : "—"}</span>
            <p>{s.detail}</p>
          </div>
        ))}
      </div>
      <p className="faint" style={{ fontSize: 12.5, marginTop: 8 }}>Nombre de lignes de machine_usage à chaque couche (PostgreSQL : tables agrégées des tableaux de bord).</p>

      <div className="section grid g-2">
        <div className="card">
          <div className="card-head"><h2>Porte qualité Silver</h2><p>Great Expectations et contrats YAML</p></div>
          <table className="data">
            <thead><tr><th>Table</th><th className="r">Règles</th><th className="r">Échecs critiques</th><th className="r">Avertissements</th><th>Résultat</th></tr></thead>
            <tbody>
              {Object.entries(quality).map(([name, q]) => (
                <tr key={name}>
                  <td className="mono">{name}</td>
                  <td className="r num">{q.evaluated}</td>
                  <td className="r num">{q.failed_critical}</td>
                  <td className="r num">{q.failed_warning}</td>
                  <td>{q.blocking ? <span className="badge danger">bloquant</span> : <span className="badge ok">validée</span>}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="faint" style={{ fontSize: 12.5, marginTop: 10 }}>
            L'avertissement de machine_meta signale 127 événements de statut postérieurs à la fin de la trace : réels, conservés.
          </p>
        </div>
        <div className="card">
          <div className="card-head"><h2>Dernière construction Gold</h2><p>contrôle : chaque ligne Silver est comptée</p></div>
          <div className="grid g-2">
            <div><div className="kpi-label">Durée</div><div className="kpi-value">{fmt.dec((gold?.duration_seconds || 0) / 60, 0)}<small>min</small></div></div>
            <div><div className="kpi-label">Contrôles</div><div className="kpi-value">{gold?.checks?.passed ? <span className="ok-t">réussis</span> : <span className="danger-t">échec</span>}</div></div>
          </div>
          <p className="faint" style={{ fontSize: 12.5, marginTop: 10 }}>Construit le {gold?.generated_at ? new Date(gold.generated_at).toLocaleString("fr-FR") : "–"}.</p>
        </div>
      </div>

      <div className="section card">
        <div className="card-head">
          <h2>Runs Airflow du DAG cloudopt_pipeline</h2>
          <p>chaque tâche lance un conteneur de l'image Spark (DockerOperator), une à la fois</p>
        </div>
        <div className="table-wrap">
          <table className="data">
            <thead>
              <tr>
                <th>Tâche</th>
                {runs.map((r) => <th key={r.dag_run_id}>{r.dag_run_id.replace("manual__", "").slice(0, 16).replace("T", " ")}</th>)}
              </tr>
            </thead>
            <tbody>
              {Object.keys(TASK_NAMES).map((task) => (
                <tr key={task}>
                  <td>{TASK_NAMES[task]} <span className="faint mono">{task}</span></td>
                  {runs.map((r) => {
                    const t = r.tasks.find((x) => x.task_id === task);
                    return (
                      <td key={r.dag_run_id}>
                        {t ? <><State value={t.state} /> {t.state === "success" && <span className="num muted" style={{ marginLeft: 6 }}>{t.duration >= 90 ? `${fmt.dec(t.duration / 60, 0)} min` : `${fmt.int(t.duration)} s`}</span>}</> : "–"}
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {ci && (
        <div className="section card">
          <div className="card-head"><h2>Intégration continue</h2><p>GitHub Actions · .github/workflows/quality.yml</p></div>
          <table className="data">
            <tbody>
              {Object.entries(ci.steps).map(([step, result]) => (
                <tr key={step}><td>{step}</td><td className="muted">{result}</td></tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}
