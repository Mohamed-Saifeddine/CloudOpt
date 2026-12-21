import { ThresholdExplorer } from "../components/ThresholdExplorer.jsx";
import { fmt, Kpi, Loading, PageHead, ToolLink, useApi } from "../lib.jsx";

const NAMES = {
  baseline_cpu_current: "Règle CPU ≥ 70 %",
  baseline_recent_max: "Règle CPU max 5 min ≥ 75 %",
  baseline_cpu_trend: "Règle tendance",
  logistic_regression: "Régression logistique",
  random_forest: "Forêt aléatoire",
  random_forest_deep: "Forêt aléatoire profonde",
  gbt: "GBT",
  gbt_deep: "GBT profond",
  gbt_slow: "GBT lent (200 itérations)",
};

export default function Model() {
  const state = useApi("/api/model");
  if (!state.data) return <Loading state={state} />;
  const { champion, candidates, test, operating, features, stream, links } = state.data;
  // The rules do not depend on the training sample: identical in both rounds, shown once.
  const ranked = candidates.filter((c) => !(c.type === "rule" && c.round !== "baseline")).sort((a, b) => b.f1 - a.f1);
  const best = ranked[0]?.f1 || 1;
  const r2 = test.r2;
  return (
    <>
      <PageHead
        eyebrow="MLlib · MLflow · registre cloudopt-cpu-overload"
        title="Modèle de prédiction de surcharge"
        lede="Cible : le CPU d'une machine atteint 80 % dans les cinq minutes. Entraînement sur les jours 0 à 5, choix du modèle et du seuil sur le jour 6, évaluation unique sur le jour 7, jamais vu."
      >
        <ToolLink href={`${links.mlflow}/#/models/cloudopt-cpu-overload`}>Registre MLflow</ToolLink>
        <ToolLink href={`${links.mlflow}/#/experiments/1/runs?workflowType=machine_learning`}>Runs MLflow</ToolLink>
      </PageHead>

      <div className="grid g-4">
        <Kpi label="Champion" value={champion ? `v${champion.version}` : "–"} note={champion ? `GBT lent, tour ${champion.round}` : "MLflow injoignable"} />
        <Kpi label="F1 sur le test (jour 7)" value={fmt.dec(r2?.model.test.f1, 3)} note={`règle CPU ≥ 70 % : ${fmt.dec(r2?.reference_rule.test.f1, 3)}`} />
        <Kpi label="PR-AUC sur le test" value={fmt.dec(r2?.model.test.pr_auc, 3)} note={`règle : ${fmt.dec(r2?.reference_rule.test.pr_auc, 3)}`} />
        <Kpi label="Seuils" value={champion ? `${fmt.dec(Number(champion.threshold), 2)} / ${fmt.dec(Number(champion.operating_threshold), 3)}` : "–"} note="F1 max / exploitation (≤ 2 fausses alertes/h)" />
      </div>

      <div className="section">
        <ThresholdExplorer champion={champion} />
      </div>

      <div className="section card">
        <div className="card-head">
          <h2>Candidats comparés sur la validation (jour 6)</h2>
          <p>chaque modèle à son seuil choisi au meilleur F1 · {ranked.length} candidats (les règles ne dépendent pas du tour)</p>
        </div>
        <div className="table-wrap">
          <table className="data">
            <thead>
              <tr>
                <th>Candidat</th><th>Tour</th><th>Type</th><th className="r">Seuil</th><th className="r">Précision</th>
                <th className="r">Rappel</th><th className="r">PR-AUC</th><th className="r">Fausses alertes/h</th><th style={{ width: "22%" }}>F1</th>
              </tr>
            </thead>
            <tbody>
              {ranked.map((c) => {
                const isChampion = c.round === champion?.round && c.name === "gbt_slow";
                return (
                  <tr key={`${c.round}-${c.name}`} className={isChampion ? "hl" : ""}>
                    <td>{NAMES[c.name] || c.name} {isChampion && <span className="badge accent" style={{ marginLeft: 6 }}>champion</span>}</td>
                    <td>{c.type === "rule" ? <span className="faint">–</span> : <span className="badge">{c.round}</span>}</td>
                    <td className="muted">{c.type === "rule" ? "règle" : "modèle"}</td>
                    <td className="r num">{fmt.dec(c.threshold, 2)}</td>
                    <td className="r num">{fmt.dec(c.precision, 3)}</td>
                    <td className="r num">{fmt.dec(c.recall, 3)}</td>
                    <td className="r num">{fmt.dec(c.pr_auc, 3)}</td>
                    <td className="r num">{fmt.dec(c.false_alerts, 2)}</td>
                    <td>
                      <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                        <div className="bar" style={{ flex: 1 }}>
                          <i style={{ width: `${(c.f1 / best) * 100}%`, background: c.type === "rule" ? "var(--chart-4)" : "var(--chart-1)" }} />
                        </div>
                        <span className="num" style={{ width: 44, textAlign: "right" }}>{fmt.dec(c.f1, 3)}</span>
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>

      <div className="section grid g-2" style={{ gridTemplateColumns: "1.5fr 1fr" }}>
        <div className="card">
          <div className="card-head"><h2>Évaluation finale</h2><p>seuil figé sur la validation, test lu une seule fois</p></div>
          <div className="table-wrap">
            <table className="data">
              <thead><tr><th>Tour</th><th>Candidat</th><th>Jour</th><th className="r">Précision</th><th className="r">Rappel</th><th className="r">F1</th><th className="r">PR-AUC</th></tr></thead>
              <tbody>
                {["baseline", "r2"].flatMap((round) =>
                  test[round]
                    ? ["model", "reference_rule"].flatMap((kind) =>
                        ["validation", "test"].map((split) => {
                          const m = test[round][kind][split];
                          return (
                            <tr key={`${round}${kind}${split}`}>
                              <td><span className="badge">{round}</span></td>
                              <td>{NAMES[test[round][kind].name] || test[round][kind].name}</td>
                              <td className="muted">{split === "test" ? "J7 (test)" : "J6 (validation)"}</td>
                              <td className="r num">{fmt.dec(m.precision, 3)}</td>
                              <td className="r num">{fmt.dec(m.recall, 3)}</td>
                              <td className="r num">{fmt.dec(m.f1, 3)}</td>
                              <td className="r num">{fmt.dec(m.pr_auc, 3)}</td>
                            </tr>
                          );
                        }),
                      )
                    : [],
                )}
              </tbody>
            </table>
          </div>
          <p className="faint" style={{ marginTop: 10, fontSize: 12.5 }}>
            Le jour 7 compte 7,8 % de surcharges contre 2,4 % le jour 6 : à seuil égal, la précision y est plus haute.
            On compare donc modèle et règle sur le même jour.
          </p>
        </div>
        <div className="card">
          <div className="card-head"><h2>Ce qui compte pour le modèle</h2><p>importance des features du champion</p></div>
          {features.map((f) => (
            <div key={f.name} style={{ display: "grid", gridTemplateColumns: "150px 1fr 54px", gap: 10, alignItems: "center", padding: "5px 0" }}>
              <span className="mono">{f.name}</span>
              <div className="bar"><i style={{ width: `${(f.weight / features[0].weight) * 100}%` }} /></div>
              <span className="num" style={{ textAlign: "right" }}>{fmt.pct(f.weight, 1)}</span>
            </div>
          ))}
        </div>
      </div>

      {operating && (
        <div className="section card">
          <div className="card-head">
            <h2>Seuil d'exploitation</h2>
            <p>budget : {operating.budget_false_alerts_per_machine_hour} fausses alertes par machine-heure, choisi sur la validation</p>
          </div>
          <div className="table-wrap">
            <table className="data">
              <thead><tr><th>Jour</th><th>Seuil</th><th className="r">Précision</th><th className="r">Rappel</th><th className="r">F1</th><th className="r">Fausses alertes / machine-heure</th></tr></thead>
              <tbody>
                {["validation", "test"].flatMap((split) =>
                  ["f1_threshold", "operating_threshold"].map((k) => {
                    const m = operating[split][k];
                    return (
                      <tr key={split + k} className={k === "operating_threshold" ? "hl" : ""}>
                        <td className="muted">{split === "test" ? "J7 (test)" : "J6 (validation)"}</td>
                        <td className="num">{fmt.dec(m.threshold, 3)} <span className="faint">{k === "f1_threshold" ? "F1 max" : "exploitation"}</span></td>
                        <td className="r num">{fmt.dec(m.precision, 3)}</td>
                        <td className="r num">{fmt.dec(m.recall, 3)}</td>
                        <td className="r num">{fmt.dec(m.f1, 3)}</td>
                        <td className="r num">{fmt.dec(m.false_alerts_per_machine_hour, 2)}</td>
                      </tr>
                    );
                  }),
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {stream && (
        <div className="section callout">
          <strong>En production (streaming)</strong> : sur {fmt.int(stream.rows_scored)} mesures rejouées, les features et les
          probabilités calculées en temps réel sont identiques à celles du batch (écart maximal{" "}
          <span className="num">{stream.parity.max_probability_diff}</span>). Précision {fmt.pct(stream.quality.precision, 1)},
          rappel {fmt.pct(stream.quality.recall, 1)} face au futur réel.
        </div>
      )}
    </>
  );
}
