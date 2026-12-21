import "@fontsource/ibm-plex-sans/400.css";
import "@fontsource/ibm-plex-sans/500.css";
import "@fontsource/ibm-plex-sans/600.css";
import "@fontsource/ibm-plex-sans/700.css";
import "@fontsource/ibm-plex-mono/400.css";
import "@fontsource/ibm-plex-mono/500.css";
import "./styles.css";

import { StrictMode, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter, NavLink, Route, Routes } from "react-router-dom";

import { Logo, useApi } from "./lib.jsx";
import Home from "./pages/Home.jsx";
import Gold from "./pages/Gold.jsx";
import Live from "./pages/Live.jsx";
import Model from "./pages/Model.jsx";
import Pipeline from "./pages/Pipeline.jsx";

const PAGES = [
  ["/", "Accueil", Home],
  ["/analyse", "Analyse Gold", Gold],
  ["/temps-reel", "Temps réel", Live],
  ["/modele", "Modèle", Model],
  ["/pipeline", "Pipeline", Pipeline],
];

const TOOLS = [
  ["grafana", "Grafana"],
  ["superset", "Superset"],
  ["mlflow", "MLflow"],
  ["airflow", "Airflow"],
  ["kafka_ui", "Kafka UI"],
  ["minio", "MinIO"],
];

function useTheme() {
  const [theme, setTheme] = useState(() => localStorage.getItem("cloudopt-theme") || "light");
  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("cloudopt-theme", theme);
  }, [theme]);
  return [theme, setTheme];
}

function Sidebar() {
  const [theme, setTheme] = useTheme();
  const services = useApi("/api/services");
  const status = services.data?.services || {};
  const links = services.data?.links || {};
  return (
    <aside className="sidebar">
      <div className="brand">
        <Logo />
        <div>
          <div className="brand-name">
            Cloud<span>Opt</span>
          </div>
          <div className="brand-sub">Capacité et surcharge cloud</div>
        </div>
      </div>
      <nav className="nav">
        {PAGES.map(([path, label], i) => (
          <NavLink key={path} to={path} end={path === "/"}>
            <span className="nav-index">0{i + 1}</span>
            {label}
          </NavLink>
        ))}
      </nav>
      <div className="sidebar-section">Outils de la plateforme</div>
      <div className="tools">
        {TOOLS.map(([key, label]) => (
          <a key={key} href={links[key] || "#"} target="_blank" rel="noreferrer">
            <span>{label}</span>
            <span className={status[key] === "up" ? "ok-t" : "faint"} title={status[key] === "up" ? "en ligne" : "arrêté"}>
              <span className="dot" />
            </span>
          </a>
        ))}
      </div>
      <div className="sidebar-foot">
        <div className="theme-toggle" role="group" aria-label="Thème">
          <button className={theme === "light" ? "on" : ""} onClick={() => setTheme("light")}>
            Clair
          </button>
          <button className={theme === "dark" ? "on" : ""} onClick={() => setTheme("dark")}>
            Sombre
          </button>
        </div>
      </div>
    </aside>
  );
}

function App() {
  return (
    <BrowserRouter>
      <div className="shell">
        <Sidebar />
        <main className="main">
          <Routes>
            {PAGES.map(([path, , Page]) => (
              <Route key={path} path={path} element={<Page />} />
            ))}
          </Routes>
        </main>
      </div>
    </BrowserRouter>
  );
}

createRoot(document.getElementById("root")).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
