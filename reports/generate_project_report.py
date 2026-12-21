#!/usr/bin/env python3
"""Generate the complete CloudOpt project report (PDF, French): every phase since the start.

    .venv/bin/python reports/generate_project_report.py

Reads the JSON reports written by the pipelines (reports/validation, reports/ml,
reports/streaming, reports/airflow, reports/ci) and the screenshots of
reports/screenshots (scripts/capture_screenshots.py). Every figure in the PDF comes
from those files: nothing is typed by hand except the narrative and the history.
Writes output/pdf/cloudopt_rapport_complet.pdf.
"""

from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from reportlab.graphics.shapes import Drawing, Line, Polygon, Rect, String  # noqa: E402
from reportlab.lib import colors  # noqa: E402
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY  # noqa: E402
from reportlab.lib.pagesizes import A4  # noqa: E402
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet  # noqa: E402
from reportlab.lib.units import cm  # noqa: E402
from reportlab.pdfbase import pdfmetrics  # noqa: E402
from reportlab.pdfbase.ttfonts import TTFont  # noqa: E402
from reportlab.platypus import (  # noqa: E402
    BaseDocTemplate,
    Frame,
    Image,
    KeepTogether,
    NextPageTemplate,
    PageBreak,
    PageTemplate,
    Paragraph,
    Spacer,
    Table,
    TableStyle,
)

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
SHOTS = REPORTS / "screenshots"
CHARTS = ROOT / "output/pdf/charts"
OUTPUT = ROOT / "output/pdf/cloudopt_rapport_complet.pdf"

# EMSI palette: the green of the school's logo, its dark grey, and its orange-red accent.
NAVY = colors.HexColor("#0D5A2C")   # dark green: titles, table headers
BLUE = colors.HexColor("#0B8F3E")   # EMSI green: subtitles, rules
CYAN = colors.HexColor("#8CCBA3")
PALE = colors.HexColor("#EDF6F0")
GOLD = colors.HexColor("#E0522C")
RED = colors.HexColor("#C2412B")
GREEN = colors.HexColor("#0B8F3E")
GREY = colors.HexColor("#4D4D4F")

LOGO = Path(__file__).resolve().parent / "assets/emsi_logo.png"
AUTHORS = ["Mohamed Saifeddine", "Mouad Bakkouch", "Ahmed Yassine Moustaghfire"]
SUPERVISOR = "M. Mdarbi"
ACADEMIC_YEAR = "2026-2027"
# The module's name: set CLOUDOPT_REPORT_MODULE, or edit this default.
MODULE = os.environ.get("CLOUDOPT_REPORT_MODULE", "Processus décisionnel BigData")
TEXT = colors.HexColor("#243447")
MUTED = colors.HexColor("#60758A")
LIGHT = colors.HexColor("#F4F7FA")
PAGE_W, PAGE_H = A4
CONTENT_W = PAGE_W - 3.2 * cm


# --------------------------------------------------------------------------- data


def load(path: str) -> dict | None:
    file = REPORTS / path
    return json.loads(file.read_text()) if file.exists() else None


def n(value, digits: int = 0) -> str:
    """French number: 1 234 567,89."""
    if value is None:
        return "n/d"
    if isinstance(value, (int,)) or (isinstance(value, float) and digits == 0 and value == int(value)):
        return f"{int(value):,}".replace(",", " ")
    return f"{value:,.{digits}f}".replace(",", " ").replace(".", ",")


def f3(value) -> str:
    return "n/d" if value is None else f"{value:.3f}".replace(".", ",")


def pct(value, digits: int = 1) -> str:
    return "n/d" if value is None else f"{100 * value:.{digits}f} %".replace(".", ",")


def git_log() -> list[tuple[str, str, str, str]]:
    out = subprocess.run(["git", "log", "--reverse", "--format=%h|%an|%ad|%s", "--date=short"],
                         cwd=ROOT, capture_output=True, text=True, check=True).stdout
    return [tuple(line.split("|", 3)) for line in out.strip().splitlines()]


# ------------------------------------------------------------------------- styles


def register_fonts() -> str:
    base = Path("/System/Library/Fonts/Supplemental")
    if (base / "Arial.ttf").exists():
        pdfmetrics.registerFont(TTFont("Arial", str(base / "Arial.ttf")))
        pdfmetrics.registerFont(TTFont("Arial-Bold", str(base / "Arial Bold.ttf")))
        pdfmetrics.registerFont(TTFont("Arial-Italic", str(base / "Arial Italic.ttf")))
        pdfmetrics.registerFontFamily("Arial", normal="Arial", bold="Arial-Bold", italic="Arial-Italic",
                                      boldItalic="Arial-Bold")
        return "Arial"
    return "Helvetica"


FONT = register_fonts()
BOLD = f"{FONT}-Bold" if FONT == "Arial" else "Helvetica-Bold"
ITALIC = f"{FONT}-Italic" if FONT == "Arial" else "Helvetica-Oblique"


def styles():
    s = getSampleStyleSheet()
    add = lambda name, **kw: s.add(ParagraphStyle(name=name, **kw))  # noqa: E731
    add("Body", parent=s["BodyText"], fontName=FONT, fontSize=9.4, leading=13.6, textColor=TEXT,
        alignment=TA_JUSTIFY, spaceAfter=6)
    add("Bullet2", parent=s["BodyText"], fontName=FONT, fontSize=9.2, leading=13, textColor=TEXT,
        leftIndent=12, bulletIndent=2, spaceAfter=2)
    add("Cover", parent=s["Title"], fontName=BOLD, fontSize=40, leading=46, textColor=NAVY,
        alignment=TA_CENTER, spaceAfter=0)
    add("CoverKicker", parent=s["BodyText"], fontName=BOLD, fontSize=9.5, leading=12, textColor=BLUE,
        alignment=TA_CENTER)
    add("CoverSub", parent=s["BodyText"], fontName=FONT, fontSize=13, leading=18, textColor=GREY,
        alignment=TA_CENTER)
    add("CoverSmall", parent=s["BodyText"], fontName=FONT, fontSize=8.6, leading=12, textColor=MUTED,
        alignment=TA_CENTER)
    add("CoverLabel", parent=s["BodyText"], fontName=BOLD, fontSize=8.2, leading=11, textColor=BLUE)
    add("CoverValue", parent=s["BodyText"], fontName=FONT, fontSize=10.5, leading=14.5, textColor=GREY)
    add("H1", parent=s["Heading1"], fontName=BOLD, fontSize=17, leading=21, textColor=NAVY, spaceBefore=4,
        spaceAfter=10, borderPadding=(0, 0, 4, 0))
    add("H2", parent=s["Heading2"], fontName=BOLD, fontSize=12.5, leading=16, textColor=BLUE, spaceBefore=8,
        spaceAfter=5)
    add("H3", parent=s["Heading3"], fontName=BOLD, fontSize=10.2, leading=13, textColor=NAVY, spaceBefore=5,
        spaceAfter=3)
    add("Caption", parent=s["BodyText"], fontName=ITALIC, fontSize=7.6, leading=10, textColor=MUTED,
        alignment=TA_CENTER, spaceAfter=8)
    add("Callout", parent=s["BodyText"], fontName=FONT, fontSize=9.4, leading=13.5, textColor=NAVY,
        backColor=PALE, borderColor=PALE, borderWidth=0.8, borderPadding=8, spaceBefore=5, spaceAfter=10)
    add("Cell", parent=s["BodyText"], fontName=FONT, fontSize=7.7, leading=10, textColor=TEXT)
    add("CellB", parent=s["BodyText"], fontName=BOLD, fontSize=7.7, leading=10, textColor=colors.white)
    add("CodeBlock", parent=s["Code"], fontName="Courier", fontSize=7.4, leading=9.6, textColor=NAVY,
        backColor=LIGHT, borderPadding=5, spaceBefore=3, spaceAfter=8)
    return s


S = styles()


def P(text: str, style: str = "Body") -> Paragraph:
    return Paragraph(text, S[style])


def bullets(items: list[str]) -> list[Paragraph]:
    return [Paragraph(item, S["Bullet2"], bulletText="•") for item in items]


def table(rows: list[list], widths: list[float], header: bool = True, font_size: float = 7.7) -> Table:
    wrapped = []
    for r, row in enumerate(rows):
        style = "CellB" if header and r == 0 else "Cell"
        wrapped.append([c if not isinstance(c, str) else Paragraph(c, S[style]) for c in row])
    t = Table(wrapped, colWidths=widths, repeatRows=1 if header else 0, hAlign="LEFT")
    cmds = [
        ("FONTSIZE", (0, 0), (-1, -1), font_size),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#C9D6E1")),
        ("ROWBACKGROUNDS", (0, 1 if header else 0), (-1, -1), [colors.white, LIGHT]),
        ("LEFTPADDING", (0, 0), (-1, -1), 4), ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]
    if header:
        cmds.append(("BACKGROUND", (0, 0), (-1, 0), NAVY))
    t.setStyle(TableStyle(cmds))
    return t


def picture(path: Path, width: float, caption: str, max_height: float = 15 * cm) -> list:
    if not path.exists():
        return [P(f"<i>(Capture absente : {path.relative_to(ROOT)})</i>", "Caption")]
    from reportlab.lib.utils import ImageReader

    w, h = ImageReader(str(path)).getSize()
    height = width * h / w
    if height > max_height:
        width, height = width * max_height / height, max_height
    return [KeepTogether([Image(str(path), width=width, height=height), P(caption, "Caption")])]


def page_decor(canvas, doc):
    canvas.saveState()
    top = PAGE_H - 1.0 * cm
    canvas.setFillColor(BLUE)
    canvas.rect(1.6 * cm, top, 0.9 * cm, 0.12 * cm, fill=1, stroke=0)
    canvas.setStrokeColor(colors.HexColor("#D9E2DC"))
    canvas.setLineWidth(0.5)
    canvas.line(2.6 * cm, top + 0.06 * cm, PAGE_W - 1.6 * cm, top + 0.06 * cm)
    canvas.setFont(BOLD, 7.5)
    canvas.setFillColor(NAVY)
    canvas.drawString(1.6 * cm, top + 0.3 * cm, "CloudOpt")
    canvas.setFont(FONT, 7.5)
    canvas.setFillColor(MUTED)
    canvas.drawString(1.6 * cm + pdfmetrics.stringWidth("CloudOpt ", BOLD, 7.5), top + 0.3 * cm, "· Rapport de projet")
    canvas.drawRightString(PAGE_W - 1.6 * cm, top + 0.3 * cm, f"EMSI · Année universitaire {ACADEMIC_YEAR}")
    canvas.setStrokeColor(colors.HexColor("#D9E2DC"))
    canvas.line(1.6 * cm, 1.35 * cm, PAGE_W - 1.6 * cm, 1.35 * cm)
    canvas.drawString(1.6 * cm, 0.9 * cm, " · ".join(AUTHORS))
    canvas.setFont(BOLD, 7.5)
    canvas.setFillColor(NAVY)
    canvas.drawRightString(PAGE_W - 1.6 * cm, 0.9 * cm, f"{doc.page}")
    canvas.restoreState()


def cover_decor(canvas, doc):
    canvas.saveState()
    canvas.setFillColor(BLUE)
    canvas.rect(0, 0, PAGE_W, 1.5 * cm, fill=1, stroke=0)
    canvas.setFillColor(NAVY)
    canvas.rect(0, 1.5 * cm, PAGE_W, 0.18 * cm, fill=1, stroke=0)
    canvas.setFillColor(GOLD)
    canvas.rect(PAGE_W - 3.2 * cm, 1.5 * cm, 1.6 * cm, 0.18 * cm, fill=1, stroke=0)
    canvas.setFont(FONT, 8.5)
    canvas.setFillColor(colors.white)
    canvas.drawString(1.6 * cm, 0.62 * cm, "École Marocaine des Sciences de l'Ingénieur · Membre de Honoris United Universities")
    canvas.drawRightString(PAGE_W - 1.6 * cm, 0.62 * cm, f"Année universitaire {ACADEMIC_YEAR}")
    canvas.restoreState()


# ----------------------------------------------------------------------- drawings


def architecture() -> Drawing:
    d = Drawing(CONTENT_W, 300)

    def box(x, y, w, h, title, sub, fill, fg=colors.white):
        d.add(Rect(x, y, w, h, rx=5, ry=5, fillColor=fill, strokeColor=fill))
        d.add(String(x + w / 2, y + h - 13, title, fontName=BOLD, fontSize=8.2, fillColor=fg, textAnchor="middle"))
        for i, line in enumerate(sub.split("\n")):
            d.add(String(x + w / 2, y + h - 25 - 9 * i, line, fontName=FONT, fontSize=6.4, fillColor=fg,
                         textAnchor="middle"))

    def arrow(x1, y1, x2, y2, color=MUTED):
        d.add(Line(x1, y1, x2, y2, strokeColor=color, strokeWidth=1.1))
        import math

        a = math.atan2(y2 - y1, x2 - x1)
        p = [x2, y2, x2 - 6 * math.cos(a - 0.4), y2 - 6 * math.sin(a - 0.4),
             x2 - 6 * math.cos(a + 0.4), y2 - 6 * math.sin(a + 0.4)]
        d.add(Polygon(p, fillColor=color, strokeColor=color))

    # Batch lane
    d.add(String(4, 288, "Batch (Spark + Delta Lake sur MinIO), orchestré par Airflow", fontName=BOLD,
                 fontSize=8, fillColor=NAVY))
    y = 222
    lanes = [
        (0, "Trace Alibaba", "CSV 1,7 Go\nSHA-256 vérifié", MUTED),
        (74, "Bronze", "Delta brut\n247 M lignes", colors.HexColor("#8C6239")),
        (148, "Silver", "nettoyé, typé\ncontinuité", colors.HexColor("#7F8C8D")),
        (222, "Qualité", "Great Expect.\n+ contrats YAML", RED),
        (296, "Gold", "fait horaire, cube\nfeatures ML", colors.HexColor("#B8860B")),
    ]
    for x, title, sub, color in lanes:
        box(x, y, 64, 50, title, sub, color)
    for x in (64, 138, 212, 286):
        arrow(x, y + 25, x + 10, y + 25)
    box(390, y + 22, 120, 34, "PostgreSQL gold", "fact + cube (dashboards)", BLUE)
    box(390, y - 30, 120, 34, "MLlib + MLflow", "registre, alias @champion", colors.HexColor("#5B2C6F"))
    arrow(360, y + 32, 390, y + 39)
    arrow(360, y + 14, 390, y - 13)
    box(270, y - 70, 74, 34, "Superset", "Grafana", GREEN)
    arrow(400, y + 22, 344, y - 40)
    # Streaming lane
    d.add(String(4, 128, "Temps réel (phase 6)", fontName=BOLD, fontSize=8, fillColor=NAVY))
    y2 = 60
    box(0, y2, 80, 52, "Rejeu 06b", "jour 7, 300 machines\nvitesse x30", MUTED)
    box(100, y2, 80, 52, "Kafka", "cloudopt.machine-\nusage (3 part.)", colors.HexColor("#231F20"))
    box(200, y2, 110, 52, "Spark Structured", "Streaming 06c\nfeatures Gold +\nmodèle @champion", BLUE)
    box(330, y2, 80, 52, "PostgreSQL live", "predictions, alerts\nstream_batches", BLUE)
    box(430, y2, 80, 52, "Grafana Live", "+ topic Kafka\noverload-alerts", GREEN)
    for x1, x2 in ((80, 100), (180, 200), (310, 330), (410, 430)):
        arrow(x1, y2 + 26, x2, y2 + 26)
    arrow(450, y - 30, 255, y2 + 52, colors.HexColor("#5B2C6F"))
    d.add(String(372, 150, "modèle @champion chargé", fontName=ITALIC, fontSize=6.5,
                 fillColor=colors.HexColor("#5B2C6F")))
    d.add(String(372, 141, "depuis le registre MLflow", fontName=ITALIC, fontSize=6.5,
                 fillColor=colors.HexColor("#5B2C6F")))
    d.add(String(4, 30, "Transverse : Docker Compose (17 services, profils batch/stream/viz), MinIO (S3), "
                 "GitHub Actions (CI), tests pytest sur données synthétiques", fontName=FONT, fontSize=7,
                 fillColor=MUTED))
    return d


def chart_models(rounds: dict[str, dict], path: Path) -> Path:
    """Validation F1 and PR-AUC of every candidate, by round."""
    labels, f1, prauc, colors_ = [], [], [], []
    palette = {"baseline": "#9AA7A0", "r2": "#0B8F3E"}
    for name, results in rounds.items():
        for key, cand in results["candidates"].items():
            labels.append(f"{key}\n({name})")
            f1.append(cand["validation"]["f1"])
            prauc.append(cand["validation"]["pr_auc"])
            colors_.append(palette.get(name, "#8CCBA3"))
    order = sorted(range(len(labels)), key=lambda i: f1[i])
    fig, axes = plt.subplots(1, 2, figsize=(10, 0.36 * len(labels) + 1.2), sharey=True)
    for ax, values, title in ((axes[0], f1, "F1 (validation, jour 6)"), (axes[1], prauc, "PR-AUC (validation)")):
        ax.barh([labels[i] for i in order], [values[i] for i in order], color=[colors_[i] for i in order])
        for y, i in enumerate(order):
            ax.text(values[i] + 0.005, y, f"{values[i]:.3f}", va="center", fontsize=7)
        ax.set_title(title, fontsize=9)
        ax.set_xlim(0, max(values) * 1.18)
        ax.tick_params(labelsize=7)
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path, dpi=200)
    plt.close(fig)
    return path


def chart_test(evals: dict[str, dict], path: Path) -> Path:
    names, rows = [], []
    for label, ev in evals.items():
        for kind in ("model", "reference_rule"):
            part = ev[kind]
            names.append(f"{label}\n{part['name']}")
            rows.append(part["test"])
    metrics = ["precision", "recall", "f1", "pr_auc"]
    fig, ax = plt.subplots(figsize=(10, 3.4))
    width = 0.8 / len(names)
    palette = ["#0D5A2C", "#A9D3B8", "#0B8F3E", "#C9E6D3", "#E0522C", "#F3C2B3"]
    for i, (name, row) in enumerate(zip(names, rows)):
        xs = [m + i * width for m in range(len(metrics))]
        ax.bar(xs, [row[m] for m in metrics], width, label=name.replace("\n", " : "), color=palette[i % 6])
        for x, m in zip(xs, metrics):
            ax.text(x, row[m] + 0.01, f"{row[m]:.2f}", ha="center", fontsize=6)
    ax.set_xticks([m + width * (len(names) - 1) / 2 for m in range(len(metrics))])
    ax.set_xticklabels(["Précision", "Rappel", "F1", "PR-AUC"], fontsize=8)
    ax.set_ylim(0, 1.05)
    ax.legend(fontsize=6.5, ncols=2, loc="upper left")
    ax.set_title("Jour de test (jour 7), seuils figés sur la validation", fontsize=9)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path, dpi=200)
    plt.close(fig)
    return path


def chart_rows_by_day(gold: dict, path: Path) -> Path:
    days = sorted(gold["silver_rows_by_day"], key=int)
    values = [gold["silver_rows_by_day"][d] / 1e6 for d in days]
    split = ["train"] * 6 + ["validation", "test"]
    palette = {"train": "#0B8F3E", "validation": "#4D4D4F", "test": "#E0522C"}
    fig, ax = plt.subplots(figsize=(8, 2.6))
    bars = ax.bar([f"J{d}" for d in days], values, color=[palette[s] for s in split])
    for b, v in zip(bars, values):
        ax.text(b.get_x() + b.get_width() / 2, v + 0.4, f"{v:.1f}", ha="center", fontsize=7)
    ax.set_ylabel("millions de lignes", fontsize=8)
    ax.set_title("Lignes Silver par jour de trace et découpage temporel (train / validation / test)", fontsize=9)
    from matplotlib.patches import Patch

    ax.legend(handles=[Patch(color=c, label=k) for k, c in palette.items()], fontsize=7)
    ax.tick_params(labelsize=8)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path, dpi=200)
    plt.close(fig)
    return path


def chart_stream(batches: list[dict], path: Path) -> Path | None:
    if not batches:
        return None
    ids = [b["batch_id"] for b in batches]
    fig, ax1 = plt.subplots(figsize=(9, 2.8))
    ax1.bar(ids, [b["input_rows"] for b in batches], color="#C9E6D3", label="mesures reçues")
    ax1.set_ylabel("mesures / batch", fontsize=8)
    ax2 = ax1.twinx()
    ax2.plot(ids, [b["processing_seconds"] for b in batches], color="#0D5A2C", label="traitement (s)")
    ax2.plot(ids, [b["mean_latency_seconds"] for b in batches], color="#E0522C", label="latence moyenne (s)")
    ax2.set_ylabel("secondes", fontsize=8)
    ax1.set_xlabel("micro-batch", fontsize=8)
    lines = ax1.get_legend_handles_labels()[0] + ax2.get_legend_handles_labels()[0]
    labels = ax1.get_legend_handles_labels()[1] + ax2.get_legend_handles_labels()[1]
    ax1.legend(lines, labels, fontsize=7, loc="upper right")
    ax1.set_title("Streaming : volume, durée de traitement et latence Kafka -> PostgreSQL par micro-batch",
                  fontsize=9)
    for ax in (ax1, ax2):
        ax.tick_params(labelsize=7)
    fig.tight_layout()
    fig.savefig(path, dpi=200)
    plt.close(fig)
    return path


# -------------------------------------------------------------------------- story

TEAM = "l'équipe"
CLAUDE = "Claude"

HISTORY = [
    # (phase, dates, by, what)
    ("0. Exploration", "7-13 déc.", TEAM,
     "Notebooks 01 à 05 (compréhension des données, qualité, Silver, features et cible, analyse Gold), "
     "premiers scripts Silver/Gold en Parquet, contrats YAML, configuration ML, ADR-0001, CI initiale, "
     "rapport PDF de prétraitement."),
    ("Analyse du dépôt", "18 déc.", CLAUDE, "Inventaire du dépôt et plan des phases suivantes."),
    ("1. Infrastructure", "19 déc.", f"{CLAUDE} + {TEAM}",
     "Docker Compose (17 services, profils batch/stream/viz), image Spark 4.2 + Delta 4.5 + S3A, MinIO, "
     "PostgreSQL (une base par service), MLflow 3.18, Kafka KRaft + Debezium, Airflow 3.4, Superset, Grafana. "
     f"{TEAM.capitalize()} : lancement, tests des interfaces, réglage de Docker Desktop."),
    ("2. Bronze", "19 déc.", f"{CLAUDE} + {TEAM}",
     "Téléchargement vérifié (SHA-256) du trace, ingestion Delta brute avec métadonnées de lignage. "
     f"{TEAM.capitalize()} : téléchargement et exécution sur le Mac."),
    ("3. Silver + qualité", "19-20 déc.", f"{CLAUDE} + {TEAM}",
     "Silver Delta par lots de machines, porte qualité Great Expectations + contrats, Data Docs."),
    ("4. Gold + PostgreSQL", "20 déc.", f"{CLAUDE} + {TEAM}",
     "fact_usage_hourly, usage_cube (7 grains), overload_features (247 M lignes), chargement PostgreSQL "
     "transactionnel ; exécutions longues suivies et relancées (--resume) par l'équipe."),
    ("4b. Visualisation", "20 déc.", f"{CLAUDE} + {TEAM}",
     "Tableau de bord Grafana provisionné, tableau de bord Superset créé par l'API (16 graphiques)."),
    ("5. Machine learning", "20 déc.", f"{CLAUDE} + {TEAM}",
     "3 règles + 3 modèles MLlib (baseline), tour r2 (2 % du train, 4 modèles), évaluation unique du test, "
     "registre MLflow, promotion du champion. Décisions de l'équipe : garder la baseline, tour r2, "
     "Spark local[4] / 6 Go, Docker à 12 Go."),
    ("6. Temps réel", "20 déc.", CLAUDE,
     "Rejeu Kafka, Spark Structured Streaming avec les features Gold, prédictions @champion, alertes "
     "PostgreSQL/Kafka, tableau de bord Grafana Live, contrôle de parité."),
    ("7. Airflow", "20 déc.", CLAUDE, "DAG cloudopt_pipeline (9 tâches DockerOperator), porte qualité, promotion."),
    ("8. CI", "20 déc.", CLAUDE, "GitHub Actions : 3 jobs (contrôles statiques, tests Spark, DAG Airflow)."),
    ("9. Documentation", "20 déc.", CLAUDE, "Ce rapport, généré depuis les rapports JSON du dépôt."),
    ("11. Site web", "20 déc.", f"{CLAUDE} + {TEAM}",
     "Site React + API FastAPI (5 pages, temps réel par WebSocket, thème clair/sombre). L'équipe : demande, "
     "choix de React, exigences de design (nom CloudOpt visible, sobre)."),
    ("10. Améliorations", "20 déc.", f"{CLAUDE} + {TEAM}",
     "Seuil d'exploitation (≤ 2 fausses alertes / machine-heure), run Airflow complet Silver -> Gold -> PostgreSQL, "
     "performance glissante en direct dans Grafana, actions GitHub sur Node 24. L'équipe : choix des améliorations, "
     "décision de ne pas réentraîner dans ce run, commits et pushes."),
]

ISSUES = [
    ("Infra", "Image minio/minio introuvable sur Docker Hub",
     "MinIO a retiré son image en 2025 et archivé l'édition communautaire",
     "Build communautaire pgsty/minio (même serveur, AGPLv3), version épinglée"),
    ("Infra", "Images Debezium absentes de Docker Hub", "Debezium ne publie plus que sur quay.io",
     "Image Kafka Connect construite depuis apache/kafka 4.4.0 + archive Maven Central (SHA-1 vérifié)"),
    ("Infra", "Port 5000 occupé sur macOS", "AirPlay écoute sur 5000",
     "MLflow publié sur le port 5001, ajouté aux --allowed-hosts de MLflow"),
    ("Infra", "Conflits de jars dans l'image Spark", "doublons de bibliothèques entre PySpark et Ivy",
     "install_jars.py : saute les jars déjà livrés par PySpark, aligne Jackson"),
    ("Qualité", "La JVM du notebook meurt en validant 247 M lignes dans GX",
     "GX matérialise les lignes ; 2 Go de tas",
     "Spark calcule un profil exact (compteurs de violations par jour) ; GX valide le profil"),
    ("Gold", "OutOfMemoryError dans percentile_approx",
     "un tampon par groupe sur le tas de la JVM",
     "Centile exact lu dans un histogramme (valeur -> nombre), agrégat ordinaire qui déborde sur disque"),
    ("Gold", "OutOfMemoryError dans les fenêtres des features",
     "au-delà de 4 096 lignes Spark écrit la fenêtre sur disque et ouvre un lecteur par fenêtre",
     "Seuil de débordement des fenêtres relevé (une fenêtre fait au plus ~8 850 lignes)"),
    ("Gold", "Job tué, « Answer from Java side is empty »",
     "job lancé deux fois : deux JVM de 2 Go ne tiennent pas",
     "Une seule JVM à la fois (vérification docker top), relance avec --resume"),
    ("Gold", "Job « bloqué » pendant des heures", "veille du Mac : Docker est mis en pause",
     "caffeinate -dims pendant les exécutions longues ; le job reprend seul"),
    ("Gold", "Reprise après arrêt coûteuse", "reconstruction complète",
     "--resume : ne refait que les jours dont le nombre de lignes ne correspond pas à Silver"),
    ("ML", "OutOfMemoryError à la lecture de Gold (tableau large)",
     "G1 range les tampons Parquet de plusieurs Mo en objets « humongous », tas fragmenté",
     "Collecteur ParallelGC, spark.memory.fraction 0,4, lots Parquet de 1 024 lignes"),
    ("ML", "Processus Spark tué de l'extérieur", "Docker Desktop à 8 Go pour un driver de 4 Go + services",
     "Docker Desktop passé à 12 Go, puis Spark local[4] / 6 Go"),
    ("ML", "Évaluation de 30 M lignes par jour", "collecte ou cache impossibles en mémoire",
     "Une agrégation : histogramme de 1 000 cases par classe ; toutes les métriques en sont tirées"),
    ("Streaming", "OutOfMemoryError en testant le streaming (plan Spark)",
     "la lignée de l'historique grossit à chaque micro-batch",
     "Historique relu depuis Parquet à chaque batch (deux emplacements alternés) : lignée courte"),
    ("Streaming", "Le job s'arrête : UnknownTopicOrPartitionException",
     "la source Kafka de Spark échoue si le topic n'existe pas encore (créé par le rejeu)",
     "06c crée lui-même les topics du flux et des alertes au démarrage"),
    ("Streaming", "Micro-batches de plus d'une minute",
     "build_spark_session impose 400 partitions de shuffle (réglage batch), écrasant le réglage du job",
     "CLOUDOPT_SHUFFLE_PARTITIONS=8 pour le streaming : 3 à 5 s par batch"),
    ("Streaming", "Deux jobs de streaming en même temps pendant un redémarrage",
     "pkill absent de l'image : l'ancien job n'avait pas été arrêté",
     "Arrêt par PID via /proc, puis relance unique avec --reset ; sorties recomptées (430 502 = messages envoyés)"),
    ("Streaming", "Job arrêté : « Unable to clear output directory » sur l'état",
     "l'état était réécrit dans l'un de deux dossiers alternés ; une reprise pouvait viser le dossier lu",
     "Un dossier par batch, le pointeur garde l'état précédent : un batch rejoué relit l'état d'avant lui (test)"),
    ("Streaming", "Fausse alerte de parité au début du rejeu",
     "Gold voit les minutes d'avant le rejeu, le flux non",
     "Parité contrôlée sur les lignes dont les 30 min sont entièrement streamées ; "
     "alerte seulement si l'historique couvre 90 %"),
]


def build_story(data: dict) -> list:
    story: list = []
    bronze, silver, quality, gold, pg = (data[k] for k in ("bronze", "silver", "quality", "gold", "pg"))

    # ---- cover
    from reportlab.lib.utils import ImageReader

    lw, lh = ImageReader(str(LOGO)).getSize()
    logo_w = 8.2 * cm
    people = Table(
        [[P("RÉALISÉ PAR", "CoverLabel"), P("ENCADRÉ PAR", "CoverLabel")],
         [P("<br/>".join(AUTHORS), "CoverValue"), P(f"Prof : {SUPERVISOR}", "CoverValue")],
         [Spacer(1, 6), ""],
         [P("MODULE", "CoverLabel"), P("ANNÉE UNIVERSITAIRE", "CoverLabel")],
         [P(MODULE, "CoverValue"), P(ACADEMIC_YEAR, "CoverValue")]],
        colWidths=[8.2 * cm, 6.4 * cm], hAlign="CENTER")
    people.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 10), ("RIGHTPADDING", (0, 0), (-1, -1), 6),
        ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
        ("LINEBEFORE", (0, 0), (0, 1), 1.6, BLUE), ("LINEBEFORE", (1, 0), (1, 1), 1.6, BLUE),
        ("LINEBEFORE", (0, 3), (0, 4), 1.6, BLUE), ("LINEBEFORE", (1, 3), (1, 4), 1.6, BLUE),
    ]))
    story += [Spacer(1, 0.4 * cm), Image(str(LOGO), width=logo_w, height=logo_w * lh / lw), Spacer(1, 2.6 * cm),
              P("RAPPORT DE PROJET · BIG DATA", "CoverKicker"), Spacer(1, 0.35 * cm),
              P("CloudOpt", "Cover"), Spacer(1, 0.3 * cm),
              P("Plateforme Big Data de surveillance prédictive<br/>et d'optimisation des ressources cloud", "CoverSub"),
              Spacer(1, 0.45 * cm),
              P("Alibaba Cluster Trace 2018 · PySpark · Delta Lake · MinIO · PostgreSQL · MLflow · Kafka · "
                "Airflow · Grafana · Superset · React", "CoverSmall"),
              Spacer(1, 2.4 * cm), people, Spacer(1, 1.6 * cm),
              P(f"Document généré le {datetime.now(timezone.utc).strftime('%d/%m/%Y')} à partir des rapports du dépôt",
                "CoverSmall"),
              NextPageTemplate("body"), PageBreak()]

    # ---- summary
    story.append(P("1. Résumé", "H1"))
    story.append(P(
        "CloudOpt traite le trace Alibaba 2018 (4 034 machines, 8 jours, une mesure toutes les 10 secondes) "
        "pour <b>prévoir, cinq minutes à l'avance, qu'une machine va atteindre 80 % de CPU</b>, et pour fournir "
        "des tableaux de bord de capacité. Le projet suit une architecture médaillon (Bronze, Silver, Gold) en "
        "Delta Lake sur MinIO, avec une porte de qualité, un registre de modèles MLflow, un service de "
        "prédiction en temps réel alimenté par Kafka, une orchestration Airflow et une intégration continue."))
    champion = data.get("promotion") or {}
    test_b = data.get("test_baseline") or {}
    test_r2 = data.get("test_r2") or {}
    stream = data.get("stream") or {}
    key = [["Indicateur", "Valeur"],
           ["Lignes machine_usage (Bronze)", n(bronze["tables"]["machine_usage"]["rows"])],
           ["Lignes Silver (retirées)", f"{n(silver['tables']['machine_usage']['silver_rows'])} "
                                       f"({n(silver['tables']['machine_usage']['removed_rows_total'])})"],
           ["Porte qualité Silver", "réussie" if quality["passed"] else "échec"],
           ["Lignes Gold overload_features", n(gold["tables"]["overload_features"]["rows"])],
           ["Tables PostgreSQL gold (lignes)", f"fact_usage_hourly {n(pg['tables']['fact_usage_hourly']['postgres_rows'])}, "
                                               f"usage_cube {n(pg['tables']['usage_cube']['postgres_rows'])}"]]
    if test_b:
        key.append(["Baseline : GBT, test (jour 7)", f"F1 {f3(test_b['model']['test']['f1'])}, "
                    f"PR-AUC {f3(test_b['model']['test']['pr_auc'])} (règle CPU ≥ 70 % : F1 "
                    f"{f3(test_b['reference_rule']['test']['f1'])})"])
    if test_r2:
        key.append([f"Tour r2 : {test_r2['model']['name']}, test", f"F1 {f3(test_r2['model']['test']['f1'])}, "
                    f"PR-AUC {f3(test_r2['model']['test']['pr_auc'])}"])
    if champion:
        key.append(["Modèle @champion", f"version {champion['champion_after']} (GBT lent, tour r2)"])
    op = data.get("operating")
    if op:
        key.append(["Seuil d'exploitation (budget 2 fausses alertes / machine-h)",
                    f"{op['operating_threshold']:.3f} : fausses alertes validation "
                    f"{n(op['validation']['f1_threshold']['false_alerts_per_machine_hour'], 2)} -> "
                    f"{n(op['validation']['operating_threshold']['false_alerts_per_machine_hour'], 2)}"])
    if stream:
        key.append(["Streaming : parité avec le batch", "exacte" if stream["parity"]["passed"] else "écart"])
        key.append(["Streaming : latence Kafka -> PostgreSQL (régime établi)",
                    f"{n(stream['latency'].get('steady_mean_latency_seconds'), 1)} s"])
    story.append(table(key, [7 * cm, CONTENT_W - 7 * cm]))
    story.append(Spacer(1, 6))
    story.append(P("Ce rapport couvre le travail de l'équipe (exploration, décisions, exécutions sur le Mac) et "
                   "celui de Claude (code, tests, documentation), phase par phase. Tous les chiffres sont lus "
                   "dans les rapports JSON produits par les pipelines (<font face='Courier'>reports/</font>).",
                   "Callout"))

    # ---- architecture
    story += [PageBreak(), P("2. Architecture", "H1"), architecture(),
              P("Figure 1 : flux batch et temps réel de CloudOpt.", "Caption")]
    story.append(P("Les données ne quittent jamais la machine : tout tourne dans Docker Desktop (12 Go). MinIO "
                   "porte le lakehouse (buckets <font face='Courier'>cloudopt-bronze</font>, <font face='Courier'>"
                   "-silver</font>, <font face='Courier'>-gold</font>) et les artefacts MLflow ; PostgreSQL porte "
                   "les métadonnées des outils et les tables servies aux tableaux de bord (schémas "
                   "<font face='Courier'>gold</font> et <font face='Courier'>live</font>)."))
    services = [["Service", "Profil", "Rôle", "Version"],
                ["MinIO (pgsty/minio)", "cœur", "stockage objet S3 du lakehouse et des artefacts", "2026-08-04"],
                ["PostgreSQL", "cœur", "airflow, mlflow, superset, cloudopt (gold, live)", "17.12"],
                ["MLflow", "cœur", "suivi d'expériences, registre de modèles", "3.18.2"],
                ["JupyterLab + Spark", "cœur", "image cloudopt/spark : PySpark, Delta, S3A, JDBC, Kafka", "4.2.0 / 4.5.0"],
                ["Spark master/worker", "batch, stream", "cluster Spark optionnel", "4.2.0"],
                ["Airflow", "batch", "orchestration (LocalExecutor, DockerOperator)", "3.4.1"],
                ["Kafka (KRaft) + Kafka UI", "stream", "flux de mesures et d'alertes", "4.4.0"],
                ["Kafka Connect + Debezium", "stream", "capture de changements PostgreSQL", "3.8.0"],
                ["Superset", "viz", "tableau de bord analytique", "6.1.0"],
                ["Grafana", "viz", "tableaux de bord Gold et Live", "13.4.0"]]
    story.append(table(services, [4 * cm, 2.1 * cm, 7.6 * cm, CONTENT_W - 13.7 * cm]))

    # ---- who did what
    story += [PageBreak(), P("3. Déroulé du projet et répartition du travail", "H1")]
    story.append(P(f"Le tableau suit l'ordre chronologique. « L'équipe » désigne les membres du projet "
                   f"({', '.join(AUTHORS)}) ; "
                   "« Claude » l'assistant qui a écrit le code des phases 1 à 9, les tests et la documentation, "
                   "et qui a diagnostiqué les incidents. L'équipe a pris les décisions (baseline, tour r2, "
                   "ressources), lancé et surveillé les exécutions longues sur le Mac et validé chaque phase."))
    story.append(table([["Phase", "Dates", "Par", "Contenu"]] + [list(h) for h in HISTORY],
                       [3.1 * cm, 2 * cm, 2.6 * cm, CONTENT_W - 7.7 * cm]))
    story.append(P("Historique Git", "H3"))
    commits = [["Commit", "Date", "Message"]] + [[c[0], c[2], c[3]] for c in data["git"]]
    story.append(table(commits, [1.8 * cm, 2.2 * cm, CONTENT_W - 4 * cm]))

    # ---- phase 0
    story += [PageBreak(), P("4. Phase 0 : exploration des données (équipe)", "H1")]
    story.append(P("Cinq notebooks ont fixé les règles reprises ensuite dans le code : schémas officiels du trace, "
                   "suppression des seules lignes sans identifiant, sans horodatage ou hors bornes, conservation "
                   "des valeurs manquantes avec des indicateurs, segments de continuité (écart de 10 s attendu), "
                   "features de 30 minutes et cible à 5 minutes, découpage temporel par jour (train 0-5, "
                   "validation 6, test 7) pour éviter toute fuite. Les contrats YAML "
                   "(<font face='Courier'>contracts/</font>) et <font face='Courier'>config/modeling.yaml</font> "
                   "(features autorisées, motifs interdits <font face='Courier'>^future_</font>, "
                   "<font face='Courier'>^will_</font>) datent de cette phase."))
    story += bullets(["01_data_understanding, 02_data_quality_and_cleaning : profil, anomalies (disque -1/101, "
                      "mem_gps et mkpi manquants les jours 6-7).",
                      "03_silver_preprocessing, 04_feature_engineering_and_target, 05_gold_dataset_analysis.",
                      "ADR-0001 : MLlib + MLflow + PostgreSQL + MinIO plutôt que fichiers locaux ou SQLite."])

    # ---- phase 1
    story.append(P("5. Phase 1 : infrastructure Docker", "H1"))
    story.append(P("Une image unique <font face='Courier'>cloudopt/spark</font> (Python 3.12, Java 21, PySpark 4.2.0, "
                   "Delta 4.5.0, hadoop-aws 3.5.0, pilote JDBC PostgreSQL, connecteur Kafka) sert au notebook, au "
                   "cluster Spark, aux tâches Airflow et au streaming : un seul environnement d'exécution. Les jars "
                   "sont résolus au build et copiés sans doublon. Les profils Compose évitent de lancer les 17 "
                   "services à la fois."))
    # ---- phase 2
    mu = bronze["tables"]["machine_usage"]
    mm = bronze["tables"]["machine_meta"]
    story.append(P("6. Phase 2 : Bronze (Delta brut)", "H1"))
    story.append(P("Le script de téléchargement reprend l'URL officielle et vérifie les sommes SHA-256 publiées ; "
                   "l'ingestion écrit les CSV tels quels en Delta, avec <font face='Courier'>_ingested_at</font>, "
                   "<font face='Courier'>_source_file</font>, <font face='Courier'>_ingest_run_id</font> et "
                   "<font face='Courier'>_corrupt_record</font>. Aucune ligne n'est filtrée."))
    story.append(table([["Table", "Lignes", "Lignes corrompues", "machine_id NULL", "Version Delta"],
                        ["machine_usage", n(mu["rows"]), n(mu["corrupt_rows"]), n(mu["null_machine_id_rows"]),
                         str(mu["delta_version"])],
                        ["machine_meta", n(mm["rows"]), n(mm["corrupt_rows"]), n(mm["null_machine_id_rows"]),
                         str(mm["delta_version"])]],
                       [3.5 * cm, 3.2 * cm, 3.2 * cm, 3.2 * cm, CONTENT_W - 13.1 * cm]))

    # ---- phase 3
    su = silver["tables"]["machine_usage"]
    story += [P("7. Phase 3 : Silver et porte qualité", "H1")]
    story.append(P(f"Silver lit une version Delta figée de Bronze et retire {n(su['removed_rows_total'])} lignes "
                   f"sur {n(su['bronze_rows'])} (CPU hors 0-100 ou NULL). {n(su['disk_set_to_null'])} valeurs de "
                   f"disque invalides passent à NULL avec un indicateur ; rien n'est imputé. Le script s'arrête si "
                   f"Bronze moins les lignes retirées ne donne pas Silver. machine_usage est construite par "
                   f"{su['machine_batches']} lots de machines (résultat identique à un passage, vérifié par les "
                   f"tests)."))
    removed = su["removed_rows"]
    story.append(table([["Règle de retrait", "Lignes"]] + [[k, n(v)] for k, v in removed.items()],
                       [8 * cm, 3 * cm]))
    story.append(Spacer(1, 6))
    rows = [["Table", "Règles évaluées", "Échecs critiques", "Avertissements", "Bloquant"]]
    for name, t in quality["tables"].items():
        rows.append([name, str(t["evaluated"]), str(t["failed_critical"]), str(t["failed_warning"]),
                     "oui" if t["blocking"] else "non"])
    story.append(table(rows, [4.5 * cm, 3 * cm, 3 * cm, 3 * cm, CONTENT_W - 13.5 * cm]))
    story.append(P("Great Expectations valide machine_meta ligne à ligne et, pour machine_usage (247 M lignes), un "
                   "profil exact calculé par Spark jour par jour : chaque compteur de violation doit valoir 0. "
                   "Le seul avertissement concerne 127 événements de statut postérieurs à 691 200 s, réels, "
                   "conservés.", "Body"))
    story += picture(SHOTS / "gx_data_docs.png", CONTENT_W * 0.9, "Figure 2 : Data Docs Great Expectations, historique des validations de Silver (les échecs viennent "
                     "d'essais antérieurs aux corrections ; la validation la plus récente, en haut, est réussie).",
                     9 * cm)

    # ---- phase 4
    story += [PageBreak(), P("8. Phase 4 : Gold, PostgreSQL et tableaux de bord", "H1")]
    story.append(P(f"Trois tables Delta, contrôlées en fin de job (chaque ligne Silver est comptée) : "
                   f"<b>fact_usage_hourly</b> ({n(gold['tables']['fact_usage_hourly']['rows'])} lignes, machine x "
                   f"heure), <b>usage_cube</b> (7 grains) et <b>overload_features</b> "
                   f"({n(gold['tables']['overload_features']['rows'])} lignes, une par ligne Silver, 30 features, "
                   f"cible à 5 minutes, colonne d'éligibilité). Durée de la dernière construction : "
                   f"{n(gold['duration_seconds'] / 60, 0)} min (reprise)."))
    chart = chart_rows_by_day(gold, CHARTS / "rows_by_day.png")
    story += picture(chart, CONTENT_W, "Figure 3 : volume par jour et découpage temporel du jeu de features.")
    story.append(P(f"Le chargement PostgreSQL passe par une table de travail échangée dans une transaction, puis "
                   f"recompte : {n(pg['tables']['fact_usage_hourly']['postgres_rows'])} et "
                   f"{n(pg['tables']['usage_cube']['postgres_rows'])} lignes, égales à Delta."))
    story += picture(SHOTS / "grafana_gold.png", CONTENT_W, "Figure 4 : Grafana, tableau de bord « CloudOpt Gold ».",
                     11 * cm)
    story += picture(SHOTS / "superset_gold.png", CONTENT_W, "Figure 5 : Superset, tableau de bord cloudopt-gold.",
                     11 * cm)
    return story


def build_story_ml_onwards(data: dict) -> list:
    story: list = []
    val_b, val_r2 = data.get("val_baseline"), data.get("val_r2")
    test_b, test_r2 = data.get("test_baseline"), data.get("test_r2")
    promo = data.get("promotion")

    # ---- phase 5
    story += [PageBreak(), P("9. Phase 5 : prédiction de surcharge CPU (MLlib + MLflow)", "H1")]
    story.append(P("Cible : <font face='Courier'>will_cpu_overload_next_5m</font>, le CPU atteint 80 % dans les cinq "
                   "minutes. Seules les lignes éligibles servent (historique et futur couverts à 90 %). Les modèles "
                   "sont ajustés sur un échantillon aléatoire du train (jours 0-5), le seuil de décision est choisi "
                   "sur la validation entière (jour 6, ~32 M lignes) au meilleur F1, et le test (jour 7) n'est "
                   "évalué qu'une fois, au seuil figé, pour le modèle retenu et la meilleure règle. Le déséquilibre "
                   "(~3 % de positifs) est corrigé par des poids de classe. Le pré-traitement (médiane, encodage "
                   "one-hot) est ajusté sur le train seulement."))
    if val_b:
        rows = [["Tour", "Échantillon train", "Positifs", "Candidats"]]
        for label, v in (("baseline", val_b), ("r2", val_r2)):
            if v:
                rows.append([label, f"{n(v['sample']['rows'])} lignes ({pct(v['sample']['fraction'], 1)})",
                             n(v["sample"]["positives"]), ", ".join(v["candidates"])])
        story.append(table(rows, [2 * cm, 4.2 * cm, 2.2 * cm, CONTENT_W - 8.4 * cm]))
        rounds = {"baseline": val_b, **({"r2": val_r2} if val_r2 else {})}
        story += picture(chart_models(rounds, CHARTS / "models_validation.png"), CONTENT_W,
                         "Figure 6 : F1 et PR-AUC de validation de tous les candidats (gris : baseline, vert : r2).",
                         12 * cm)
        rows = [["Tour", "Candidat", "Seuil", "Précision", "Rappel", "F1", "PR-AUC", "Fausses alertes / machine-h"]]
        for label, v in rounds.items():
            for key, c in sorted(v["candidates"].items(), key=lambda kv: -kv[1]["validation"]["f1"]):
                m = c["validation"]
                rows.append([label, key, f"{c.get('threshold', 0.5):.2f}", f3(m["precision"]), f3(m["recall"]),
                             f3(m["f1"]), f3(m["pr_auc"]), n(m["false_alerts_per_machine_hour"], 2)])
        story.append(table(rows, [1.6 * cm, 3.6 * cm, 1.2 * cm, 1.7 * cm, 1.6 * cm, 1.4 * cm, 1.6 * cm,
                                  CONTENT_W - 12.7 * cm]))
    if test_b:
        story.append(P("Évaluation finale sur le test", "H2"))
        evals = {"baseline": test_b, **({"r2": test_r2} if test_r2 else {})}
        rows = [["Tour", "Candidat", "Split", "Précision", "Rappel", "F1", "PR-AUC", "Fausses alertes / machine-h"]]
        for label, ev in evals.items():
            for kind in ("model", "reference_rule"):
                part = ev[kind]
                for split in ("validation", "test"):
                    m = part[split]
                    rows.append([label, part["name"], split, f3(m["precision"]), f3(m["recall"]), f3(m["f1"]),
                                 f3(m["pr_auc"]), n(m["false_alerts_per_machine_hour"], 2)])
        story.append(table(rows, [1.6 * cm, 3.6 * cm, 1.8 * cm, 1.7 * cm, 1.5 * cm, 1.4 * cm, 1.6 * cm,
                                  CONTENT_W - 13.2 * cm]))
        story += picture(chart_test(evals, CHARTS / "test.png"), CONTENT_W,
                         "Figure 7 : modèles retenus et règle de référence sur le jour de test.")
        story.append(P("Le jour 7 compte 7,8 % de surcharges contre 2,4 % le jour 6 : à seuil égal, la précision "
                       "y est mécaniquement plus haute. La comparaison pertinente est donc modèle contre règle sur "
                       "le même jour, et le choix du champion se fait sur la validation.", "Body"))
    if promo and promo.get("last_promotion"):
        lp = promo["last_promotion"]
        cb, ca = lp["from"], lp["to"]
        story.append(P("Promotion du champion", "H2"))
        story.append(table([["Version", "Tour", "Rôle", "F1 val.", "PR-AUC val.", "F1 test", "PR-AUC test"],
                            [str(cb["version"]), cb["round"], "ancien @champion", f3(cb["metrics"]["val_f1"]),
                             f3(cb["metrics"]["val_pr_auc"]), f3(cb["metrics"]["test_f1"]),
                             f3(cb["metrics"]["test_pr_auc"])],
                            [str(ca["version"]), ca["round"], "nouveau @champion", f3(ca["metrics"]["val_f1"]),
                             f3(ca["metrics"]["val_pr_auc"]), f3(ca["metrics"]["test_f1"]),
                             f3(ca["metrics"]["test_pr_auc"])]],
                           [1.6 * cm, 1.8 * cm, 3 * cm, 2 * cm, 2.2 * cm, 2 * cm, CONTENT_W - 12.6 * cm]))
        story.append(P(f"Décision de 05c_promote_champion.py le {lp['promoted_at'][:16].replace('T', ' ')} UTC "
                       f"(critère : F1 de validation, puis PR-AUC ; le test n'intervient pas) : la version "
                       f"{ca['version']} du tour r2 (GBT lent, 200 itérations) devient @champion ; la version "
                       f"{cb['version']} reste accessible sous @previous_champion. Une relance (par exemple depuis "
                       f"Airflow) ne change rien : « {promo['decision']} ».", "Callout"))
    op = data.get("operating")
    if op:
        story.append(P("Seuil d'exploitation : budget de fausses alertes", "H2"))
        story.append(P(f"Le seuil du champion ({op['f1_threshold']:.2f}) maximise le F1 mais laisse environ 4 fausses "
                       f"alertes par machine-heure. 05d_operating_threshold.py choisit, sur la validation seulement, le "
                       f"seuil le plus bas qui tient un budget de {op['budget_false_alerts_per_machine_hour']:g} fausses "
                       f"alertes par machine-heure, donc le meilleur rappel sous ce budget, puis lit le test une fois à "
                       f"ce seuil figé. Il est rangé sur la version du modèle (tag operating_threshold) et le streaming "
                       f"l'utilise avec --threshold-tag operating_threshold."))
        rows = [["Jour", "Seuil", "Précision", "Rappel", "F1", "Fausses alertes / machine-h"]]
        for split in ("validation", "test"):
            for label, kind in (("f1_threshold", "F1 max"), ("operating_threshold", "budget")):
                m = op[split][label]
                rows.append([split, f"{m['threshold']:.3f} ({kind})", f3(m["precision"]), f3(m["recall"]),
                             f3(m["f1"]), n(m["false_alerts_per_machine_hour"], 2)])
        story.append(table(rows, [2.2 * cm, 3.2 * cm, 2.2 * cm, 2 * cm, 2 * cm, CONTENT_W - 11.6 * cm]))
        story.append(P("Le F1 ne bouge presque pas et les fausses alertes sont divisées par deux. Le jour 7 a trois fois "
                       "plus de surcharges que le jour 6 : le budget tenu en validation y donne 3,5 fausses alertes.",
                       "Body"))
    story += picture(SHOTS / "mlflow_runs.png", CONTENT_W, "Figure 8 : MLflow, runs de la baseline et du tour r2.",
                     10 * cm)
    story += picture(SHOTS / "mlflow_model.png", CONTENT_W, "Figure 9 : MLflow, registre cloudopt-cpu-overload.",
                     8 * cm)

    # ---- phase 6
    stream = data.get("stream")
    story += [PageBreak(), P("10. Phase 6 : prédiction en temps réel (Kafka + Structured Streaming)", "H1")]
    story.append(P("La trace étant historique, le jour 7 (jamais vu à l'entraînement) est rejoué dans Kafka dans "
                   "l'ordre du temps et à vitesse réglable, une mesure par message, clé = machine (l'ordre d'une "
                   "machine est garanti dans sa partition). Le job Spark Structured Streaming traite un micro-batch "
                   "toutes les 10 s : il ajoute aux nouvelles mesures les 30 dernières minutes de chaque machine "
                   "(état conservé en Parquet entre deux batches), calcule les features avec <b>la fonction même "
                   "qui a construit Gold</b>, note les lignes avec le modèle @champion chargé depuis le registre "
                   "MLflow et écrit prédictions, alertes et métriques de batch dans PostgreSQL, ainsi que les "
                   "alertes dans le topic Kafka <font face='Courier'>cloudopt.overload-alerts</font>."))
    story += bullets([
        "Parité entraînement/service : aucune feature n'est réécrite pour le flux ; le test "
        "<font face='Courier'>test_streamed_features_equal_gold_features</font> le prouve sur des données "
        "synthétiques, 06d_evaluate_stream.py sur les données réelles.",
        "Préchauffage : une machine sans 90 % de son historique de 30 min est notée mais jamais alertée, comme à "
        "l'entraînement.",
        "Alertes par épisode : une alerte s'ouvre si la dernière prédiction positive de la machine date de plus de "
        "5 minutes (sinon le modèle alerterait toutes les 10 s).",
        "Exactement une fois par batch : offsets Kafka dans le checkpoint ; un batch rejoué supprime d'abord ses "
        "lignes (batch_id).",
    ])
    if stream:
        q, a, lat, par = stream["quality"], stream["alerts"], stream["latency"], stream["parity"]
        rows = [["Mesure", "Valeur"],
                ["Mesures notées en streaming", n(stream["rows_scored"])],
                ["dont préchauffage (historique < 90 %)", n(stream["rows_in_warmup"])],
                ["Lignes contrôlées en parité", n(par["rows"])],
                ["Écart max probabilité streaming / batch", f"{par['max_probability_diff']:.2e}"],
                ["Écart max des features contrôlées", ", ".join(
                    f"{k[4:-5]} {par[k]:.1e}" for k in par if k.startswith("max_") and k.endswith("_diff")
                    and k != "max_probability_diff")],
                ["Parité", "réussie" if par["passed"] else "échec"],
                ["Précision / rappel / F1 (vs. futur réel)", f"{f3(q['precision'])} / {f3(q['recall'])} / {f3(q['f1'])}"],
                ["Fausses alertes par machine-heure", n(q["false_alerts_per_machine_hour"], 2)],
                ["Alertes ouvertes (machines)", f"{n(a['alerts'])} ({n(a['machines'])})"],
                ["Alertes suivies d'une vraie surcharge sous 5 min", f"{n(a['followed_by_overload'])} "
                                                                       f"({pct(a['alert_precision'])})"],
                ["Micro-batches", n(lat["batches"])],
                ["Traitement moyen / max d'un batch", f"{n(lat['mean_processing_seconds'], 1)} s / "
                                                       f"{n(lat['max_processing_seconds'], 1)} s"],
                ["Latence Kafka -> PostgreSQL en régime établi (moyenne / max)",
                 f"{n(lat.get('steady_mean_latency_seconds'), 1)} s / {n(lat.get('steady_max_latency_seconds'), 1)} s "
                 f"({n(lat.get('steady_batches'))} batches)"],
                ["Latence moyenne, tous batches (rattrapage compris)", f"{n(lat['mean_latency_seconds'], 1)} s"]]
        story.append(table(rows, [8 * cm, CONTENT_W - 8 * cm]))
        chart = chart_stream(data.get("batches") or [], CHARTS / "stream.png")
        if chart:
            story += picture(chart, CONTENT_W, "Figure 10 : micro-batches du rejeu. Les six premiers lisent un "
                             "arriéré (job relancé pendant le rejeu, 60 000 messages au plus par batch) ; ensuite le "
                             "flux est suivi en temps réel.")
    story += picture(SHOTS / "grafana_live.png", CONTENT_W, "Figure 11 : Grafana, tableau de bord « CloudOpt Live ».",
                     12 * cm)
    story.append(P("Performance glissante en direct : la vérité est connue 5 minutes après chaque prédiction. Grafana "
                   "relit le flux lui-même (le CPU a-t-il atteint 80 % dans les 5 minutes suivantes ?) et affiche "
                   "précision et rappel toutes les 10 s. Sur le rejeu : 68,9 % et 91,6 %, contre 68,6 % et 91,6 % pour "
                   "le contrôle complet 06d (qui utilise la cible Gold exacte).", "Body"))
    story += picture(SHOTS / "grafana_live_perf.png", CONTENT_W,
                     "Figure 11 bis : Grafana Live, rangée « Performance en direct ».", 11 * cm)
    story += picture(SHOTS / "kafka_ui.png", CONTENT_W, "Figure 12 : Kafka UI, topics du flux et des alertes.", 8 * cm)

    # ---- phase 7
    airflow = data.get("airflow")
    story += [PageBreak(), P("11. Phase 7 : orchestration Airflow", "H1")]
    story.append(P("Le DAG <font face='Courier'>cloudopt_pipeline</font> enchaîne neuf tâches : bronze_ingest, "
                   "build_silver, check_silver_quality (porte qualité), build_gold, load_gold_postgres, "
                   "prepare_training_sample, train_compare_models, evaluate_test, promote_champion. Chaque tâche est "
                   "un DockerOperator qui lance un conteneur de l'image cloudopt/spark avec le dépôt monté : même "
                   "code et mêmes jars qu'à la main, sans Spark dans l'image Airflow. Une tâche à la fois (mémoire), "
                   "étapes activables par paramètre (une étape désactivée est « skipped » et la suite continue), "
                   "secrets passés en environnement privé, scripts idempotents pour les reprises."))
    if airflow:
        rows = [["Tâche", "État", "Durée"]]
        for t in airflow["tasks"]:
            rows.append([t["task_id"], t["state"], f"{n(t['duration'] or 0, 0)} s"])
        story.append(P(f"Exécution vérifiée : run <font face='Courier'>{airflow['dag_run_id']}</font>, état "
                       f"<b>{airflow['state']}</b>, paramètres {airflow['conf']}.", "Body"))
        story.append(table(rows, [6 * cm, 3 * cm, 3 * cm]))
        story.append(P("Ce run vérifie l'orchestration réelle (conteneurs lancés par le DAG, porte qualité sur tout "
                       "Silver, rechargement PostgreSQL, promotion idempotente) sans refaire les étapes de plusieurs "
                       "heures, déjà exécutées à la main avec les mêmes scripts (Silver, Gold, entraînement r2).",
                       "Body"))
    full = data.get("airflow_full")
    if full:
        story.append(P("Run complet", "H2"))
        story.append(P(f"Run <font face='Courier'>{full['dag_run_id']}</font> : état <b>{full['state']}</b>, de "
                       f"{full['started'][11:16]} à {full['ended'][11:16]} UTC. Silver est reconstruit en entier, validé "
                       f"par la porte qualité, Gold est reconstruit en entier (contrôles réussis : chaque ligne Silver "
                       f"comptée), puis rechargé dans PostgreSQL et recompté. {full['note']}", "Body"))
        rows = [["Tâche", "État", "Durée"]]
        for t in full["tasks"]:
            rows.append([t["task_id"], t["state"], f"{n((t['duration'] or 0) / 60, 1)} min"])
        story.append(table(rows, [6 * cm, 3 * cm, 3 * cm]))
    story += picture(SHOTS / "airflow_graph.png", CONTENT_W, "Figure 13 : Airflow, vue grille des deux runs (vert : réussi, rose : désactivé ou sauté).",
                     10 * cm)

    # ---- phase 8
    ci = data.get("ci")
    story += [PageBreak(), P("12. Phase 8 : intégration continue (GitHub Actions)", "H1")]
    story.append(P("<font face='Courier'>.github/workflows/quality.yml</font> s'exécute à chaque push et pull "
                   "request sur main, sans données réelles ni stack Docker :"))
    story.append(table([
        ["Job", "Vérifie"],
        ["static", "compilation, ruff (erreurs de syntaxe, noms indéfinis, imports et variables inutilisés), "
                   "contrats YAML et configuration ML, notebooks, suites GX, tableaux de bord Grafana, "
                   "docker-compose (tous profils)"],
        ["tests", "suite pytest complète (Spark 4.2 + Java 21, Great Expectations) sur données synthétiques : "
                  "Bronze, Silver, qualité, Gold, features, absence de fuite, splits, ML, streaming ; rapport JUnit"],
        ["airflow-dag", "import du DAG avec Airflow 3.4.1 (contraintes officielles), ordre des tâches, règles"],
    ], [2.6 * cm, CONTENT_W - 2.6 * cm]))
    if ci:
        story.append(P("Vérification locale des mêmes étapes", "H3"))
        story.append(table([["Étape", "Résultat"]] + [[k, v] for k, v in ci["steps"].items()],
                           [6 * cm, CONTENT_W - 6 * cm]))
        if ci.get("github_run"):
            story.append(P(f"Exécution GitHub Actions : {ci['github_run']}", "Body"))

    # ---- website
    story += [PageBreak(), P("13. Site web CloudOpt (React)", "H1")]
    story.append(P("Un site React, servi avec son API FastAPI par le conteneur webapp (http://localhost:8090), "
                   "présente la plateforme à côté de Grafana et Superset, qui restent les outils d'analyse. Cinq "
                   "pages : Accueil, Analyse Gold, Temps réel, Modèle et Pipeline. La page Temps réel reçoit l'état du "
                   "flux toutes les 2 secondes par WebSocket : la chaîne Machines → Kafka → Spark → modèle → "
                   "PostgreSQL → alertes s'anime avec le débit réel, et affiche le retard de Spark (lu dans la "
                   "progression Spark, table live.kafka_progress), la durée des batches, la latence, la précision et "
                   "le rappel glissants, les dernières mesures suivies de Kafka au résultat et une machine au choix. "
                   "Thème clair ou sombre au choix, polices et données servies en local."))
    story += picture(SHOTS / "web_live_light.png", CONTENT_W, "Figure 14 : site CloudOpt, page Temps réel (thème clair).",
                     15.5 * cm)
    story.append(P("Les pages Analyse Gold et Modèle sont des rapports interactifs, dans l'esprit de Power BI. Sur Analyse "
                   "Gold, des filtres (CPU ou mémoire, jours, domaine de panne, machine) et un clic sur n'importe quel "
                   "visuel (barre d'un jour, heure, case de la carte de chaleur jour × heure, domaine, machine) filtrent "
                   "tous les autres ; les KPI se recalculent, la série horaire se zoome, une machine s'ouvre en détail. "
                   "Sur Modèle, un curseur déplace le seuil d'alerte : précision, rappel, F1 et fausses alertes sont "
                   "recalculés en direct depuis l'histogramme des scores de validation du champion (1 000 cases par "
                   "classe, artefact MLflow), et retrouvent exactement les chiffres du pipeline (F1 0,536 à 0,90 ; "
                   "1,99 fausse alerte par machine-heure à 0,938)."))
    story += picture(SHOTS / "web_gold_interactive_dark.png", CONTENT_W,
                     "Figure 15 : Analyse Gold filtrée sur le jour 7 et le domaine 111 (thème sombre).", 15 * cm)
    story += picture(SHOTS / "web_model_threshold_light.png", CONTENT_W,
                     "Figure 16 : explorateur du seuil d'alerte, au seuil d'exploitation 0,938.", 11 * cm)

    # ---- issues
    story += [PageBreak(), P("14. Problèmes rencontrés et corrections", "H1")]
    story.append(table([["Phase", "Symptôme", "Cause", "Correction"]] + [list(i) for i in ISSUES],
                       [1.6 * cm, 4.4 * cm, 4.6 * cm, CONTENT_W - 10.6 * cm]))

    # ---- limits
    story += [P("15. Limites et suites possibles", "H1")]
    story += bullets([
        "Les modèles sont ajustés sur un échantillon (0,5 % puis 2 % du train) faute de mémoire : un cluster "
        "Spark plus grand permettrait d'utiliser tout le train.",
        "Le streaming rejoue une trace historique ; en production, les agents des machines publieraient "
        "directement dans Kafka. Les messages en retard de plus de 30 minutes ne recalculent pas les features "
        "déjà émises.",
        "Le seuil d'exploitation tient un budget de fausses alertes fixé à 2 par machine-heure ; un coût métier "
        "(prix d'une fausse alerte contre une surcharge manquée) permettrait de fixer ce budget plus finement.",
        "Debezium est installé mais non utilisé par le pipeline : les alertes sont publiées directement dans "
        "Kafka par le job de streaming.",
        "Le DAG est déclenché à la main (jeu fixe) ; avec des données continues, une planification quotidienne "
        "et un capteur sur l'arrivée des fichiers suffiraient.",
    ])

    # ---- appendix
    story += [P("16. Annexe : reproduire", "H1")]
    story.append(Paragraph(
        "cp .env.example .env && docker compose up -d<br/>"
        "docker compose exec notebook python src/pipelines/bronze_ingest.py<br/>"
        "docker compose exec notebook python src/pipelines/03_build_silver.py<br/>"
        "docker compose exec notebook python src/pipelines/03b_check_silver_quality.py<br/>"
        "docker compose exec notebook python src/pipelines/04_build_gold.py<br/>"
        "docker compose exec notebook python src/pipelines/04b_load_gold_postgres.py<br/>"
        "docker compose exec notebook python src/pipelines/05a_prepare_training_sample.py --round r2<br/>"
        "docker compose exec notebook python src/pipelines/05_train_compare_models.py --round r2<br/>"
        "docker compose exec notebook python src/pipelines/05b_evaluate_test.py --round r2<br/>"
        "docker compose exec notebook python src/pipelines/05c_promote_champion.py --round r2<br/>"
        "docker compose --profile stream up -d kafka kafka-ui<br/>"
        "docker compose exec notebook python src/pipelines/06a_prepare_replay.py<br/>"
        "docker compose exec -d notebook python src/pipelines/06c_stream_predict.py --reset<br/>"
        "docker compose exec notebook python src/pipelines/06b_replay_to_kafka.py --speed 30 --minutes 240<br/>"
        "docker compose exec notebook python src/pipelines/06d_evaluate_stream.py<br/>"
        "docker compose --profile batch up -d  # Airflow : DAG cloudopt_pipeline<br/>"
        "docker compose --profile viz up -d webapp  # site CloudOpt : http://localhost:8090", S["CodeBlock"]))
    story.append(P("Documentation détaillée : docs/infrastructure.md, bronze.md, silver_quality.md, gold.md, "
                   "visualisation.md, ml.md, streaming.md, airflow.md, ci.md, webapp.md.", "Body"))
    return story


def collect() -> dict:
    data = {
        "bronze": load("validation/02_bronze_ingestion.json"),
        "silver": load("validation/03_silver_build.json"),
        "quality": load("validation/03b_silver_quality.json"),
        "gold": load("validation/04_gold_build.json"),
        "pg": load("validation/04b_gold_postgres.json"),
        "val_baseline": load("ml/05_validation_results.json"),
        "val_r2": load("ml/r2/05_validation_results.json"),
        "test_baseline": load("ml/05b_test_evaluation.json"),
        "test_r2": load("ml/r2/05b_test_evaluation.json"),
        "promotion": load("ml/05c_promotion.json"),
        "stream": load("streaming/06d_stream_evaluation.json"),
        "batches": (load("streaming/06c_batches.json") or {}).get("batches"),
        "airflow": load("airflow/dag_run.json"),
        "airflow_full": load("airflow/dag_run_full.json"),
        "operating": load("ml/05d_operating_threshold.json"),
        "ci": load("ci/local_ci.json"),
        "git": git_log(),
    }
    missing = [k for k in ("bronze", "silver", "quality", "gold", "pg") if data[k] is None]
    if missing:
        raise SystemExit(f"Missing pipeline reports: {missing}")
    return data


def main() -> None:
    data = collect()
    CHARTS.mkdir(parents=True, exist_ok=True)
    doc = BaseDocTemplate(str(OUTPUT), pagesize=A4, leftMargin=1.6 * cm, rightMargin=1.6 * cm,
                          topMargin=1.5 * cm, bottomMargin=1.8 * cm, title="CloudOpt : rapport complet",
                          author="Équipe CloudOpt")
    frame = Frame(doc.leftMargin, doc.bottomMargin, doc.width, doc.height, id="f")
    doc.addPageTemplates([PageTemplate(id="cover", frames=[frame], onPage=cover_decor),
                          PageTemplate(id="body", frames=[frame], onPage=page_decor)])
    story = build_story(data) + build_story_ml_onwards(data)
    doc.build(story)
    print(f"Wrote {OUTPUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
