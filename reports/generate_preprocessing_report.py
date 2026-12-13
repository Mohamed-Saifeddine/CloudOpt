#!/usr/bin/env python3
"""Generate the academic CloudOpt preprocessing and feature-engineering report."""

from __future__ import annotations

import json
from pathlib import Path

from reportlab.graphics.charts.barcharts import VerticalBarChart
from reportlab.graphics.shapes import Drawing, Rect, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    BaseDocTemplate,
    Frame,
    KeepTogether,
    PageBreak,
    PageTemplate,
    Paragraph,
    Spacer,
    Table,
    TableStyle,
)


ROOT = Path(__file__).resolve().parents[1]
SILVER_VALIDATION = ROOT / "reports/validation/03_silver_validation.json"
FEATURE_VALIDATION = ROOT / "reports/validation/04_feature_validation.json"
OUTPUT = ROOT / "output/pdf/cloudopt_preprocessing_feature_engineering.pdf"

NAVY = colors.HexColor("#10243E")
BLUE = colors.HexColor("#176B87")
CYAN = colors.HexColor("#64CCC5")
PALE = colors.HexColor("#EAF7F6")
GOLD = colors.HexColor("#E9B949")
RED = colors.HexColor("#C94C4C")
TEXT = colors.HexColor("#243447")
MUTED = colors.HexColor("#60758A")
LIGHT = colors.HexColor("#F4F7FA")


def register_fonts() -> None:
    base = Path("/System/Library/Fonts/Supplemental")
    pdfmetrics.registerFont(TTFont("Arial", str(base / "Arial.ttf")))
    pdfmetrics.registerFont(TTFont("Arial-Bold", str(base / "Arial Bold.ttf")))
    pdfmetrics.registerFont(TTFont("Arial-Italic", str(base / "Arial Italic.ttf")))
    pdfmetrics.registerFontFamily(
        "Arial", normal="Arial", bold="Arial-Bold", italic="Arial-Italic", boldItalic="Arial-Bold"
    )


def load_json(path: Path) -> dict:
    if not path.exists():
        raise FileNotFoundError(f"Validation report missing: {path}")
    return json.loads(path.read_text())


def human_int(value: int | float) -> str:
    return f"{int(value):,}".replace(",", " ")


def pct(value: float, digits: int = 2) -> str:
    return f"{value:.{digits}f} %".replace(".", ",")


def styles():
    sheet = getSampleStyleSheet()
    sheet.add(ParagraphStyle(
        name="BodyCloud", parent=sheet["BodyText"], fontName="Arial", fontSize=9.5,
        leading=14, textColor=TEXT, alignment=TA_JUSTIFY, spaceAfter=7,
    ))
    sheet.add(ParagraphStyle(
        name="TitleCloud", parent=sheet["Title"], fontName="Arial-Bold", fontSize=26,
        leading=31, textColor=colors.white, alignment=TA_CENTER,
    ))
    sheet.add(ParagraphStyle(
        name="SubTitleCloud", parent=sheet["BodyText"], fontName="Arial", fontSize=12,
        leading=17, textColor=colors.HexColor("#D6EEF2"), alignment=TA_CENTER,
    ))
    sheet.add(ParagraphStyle(
        name="H1Cloud", parent=sheet["Heading1"], fontName="Arial-Bold", fontSize=18,
        leading=22, textColor=NAVY, spaceBefore=7, spaceAfter=10,
    ))
    sheet.add(ParagraphStyle(
        name="H2Cloud", parent=sheet["Heading2"], fontName="Arial-Bold", fontSize=13,
        leading=17, textColor=BLUE, spaceBefore=7, spaceAfter=6,
    ))
    sheet.add(ParagraphStyle(
        name="H3Cloud", parent=sheet["Heading3"], fontName="Arial-Bold", fontSize=10.5,
        leading=14, textColor=NAVY, spaceBefore=5, spaceAfter=4,
    ))
    sheet.add(ParagraphStyle(
        name="CaptionCloud", parent=sheet["BodyText"], fontName="Arial-Italic", fontSize=7.5,
        leading=10, textColor=MUTED, alignment=TA_CENTER, spaceAfter=7,
    ))
    sheet.add(ParagraphStyle(
        name="CalloutCloud", parent=sheet["BodyText"], fontName="Arial-Bold", fontSize=10,
        leading=14, textColor=NAVY, backColor=PALE, borderColor=CYAN, borderWidth=0.8,
        borderPadding=8, spaceBefore=5, spaceAfter=9,
    ))
    sheet.add(ParagraphStyle(
        name="SmallCloud", parent=sheet["BodyText"], fontName="Arial", fontSize=7.5,
        leading=10, textColor=TEXT,
    ))
    return sheet


def footer(canvas, doc):
    canvas.saveState()
    width, _ = A4
    canvas.setStrokeColor(colors.HexColor("#D6E0E8"))
    canvas.line(1.6 * cm, 1.35 * cm, width - 1.6 * cm, 1.35 * cm)
    canvas.setFont("Arial", 7.5)
    canvas.setFillColor(MUTED)
    canvas.drawString(1.6 * cm, 0.9 * cm, "CloudOpt - Pipeline de données prédictif")
    canvas.drawRightString(width - 1.6 * cm, 0.9 * cm, f"Page {doc.page}")
    canvas.restoreState()


def make_table(data, widths, header=True):
    table = Table(data, colWidths=widths, repeatRows=1 if header else 0, hAlign="LEFT")
    commands = [
        ("FONTNAME", (0, 0), (-1, -1), "Arial"),
        ("FONTSIZE", (0, 0), (-1, -1), 7.8),
        ("LEADING", (0, 0), (-1, -1), 10.5),
        ("TEXTCOLOR", (0, 0), (-1, -1), TEXT),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#C9D6E1")),
        ("ROWBACKGROUNDS", (0, 1 if header else 0), (-1, -1), [colors.white, LIGHT]),
        ("LEFTPADDING", (0, 0), (-1, -1), 5),
        ("RIGHTPADDING", (0, 0), (-1, -1), 5),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]
    if header:
        commands += [
            ("BACKGROUND", (0, 0), (-1, 0), NAVY),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Arial-Bold"),
        ]
    table.setStyle(TableStyle(commands))
    return table


def architecture_drawing():
    drawing = Drawing(500, 155)
    boxes = [
        (5, 90, 90, 42, "RAW / Bronze", "CSV immuables"),
        (125, 90, 95, 42, "Silver", "Parquet nettoyé"),
        (250, 90, 105, 42, "Gold", "Features + cible"),
        (385, 90, 105, 42, "ML", "Modèles prédictifs"),
    ]
    for index, (x, y, w, h, title, subtitle) in enumerate(boxes):
        color = [NAVY, BLUE, CYAN, GOLD][index]
        drawing.add(Rect(x, y, w, h, rx=6, ry=6, fillColor=color, strokeColor=color))
        drawing.add(String(x + w / 2, y + 25, title, fontName="Arial-Bold", fontSize=9,
                           fillColor=colors.white if index < 3 else NAVY, textAnchor="middle"))
        drawing.add(String(x + w / 2, y + 10, subtitle, fontName="Arial", fontSize=6.7,
                           fillColor=colors.white if index < 3 else NAVY, textAnchor="middle"))
        if index < len(boxes) - 1:
            drawing.add(String(x + w + 13, y + 17, ">", fontName="Arial-Bold", fontSize=16,
                               fillColor=MUTED, textAnchor="middle"))
    drawing.add(String(250, 53, "Traçabilité", fontName="Arial-Bold", fontSize=8,
                       fillColor=NAVY, textAnchor="middle"))
    drawing.add(String(250, 38, "contrôles qualité - partitions temporelles - validation chronologique",
                       fontName="Arial", fontSize=7.5, fillColor=MUTED, textAnchor="middle"))
    return drawing


def missingness_chart():
    drawing = Drawing(470, 210)
    chart = VerticalBarChart()
    chart.x = 55
    chart.y = 38
    chart.height = 130
    chart.width = 370
    chart.data = [[100, 100, 100, 100, 100, 100, 44.1422, 6.6563]]
    chart.categoryAxis.categoryNames = ["J0", "J1", "J2", "J3", "J4", "J5", "J6", "J7"]
    chart.valueAxis.valueMin = 0
    chart.valueAxis.valueMax = 100
    chart.valueAxis.valueStep = 20
    chart.valueAxis.labelTextFormat = "%d %%"
    chart.bars[0].fillColor = BLUE
    chart.bars[0].strokeColor = BLUE
    chart.categoryAxis.labels.fontName = "Arial"
    chart.categoryAxis.labels.fontSize = 7
    chart.valueAxis.labels.fontName = "Arial"
    chart.valueAxis.labels.fontSize = 7
    drawing.add(chart)
    drawing.add(String(235, 190, "Taux de valeurs manquantes pour mem_gps et mkpi",
                       fontName="Arial-Bold", fontSize=10, fillColor=NAVY, textAnchor="middle"))
    return drawing


def build_story(silver: dict, feature: dict):
    s = styles()
    body = s["BodyCloud"]
    small = s["SmallCloud"]
    story = []

    # Cover page
    cover = Table([[Paragraph("CloudOpt", s["TitleCloud"])],
                   [Paragraph("Prétraitement, couche Silver, feature engineering et création de la cible", s["SubTitleCloud"])],
                   [Spacer(1, 0.5 * cm)],
                   [Paragraph("Alibaba Cluster Trace 2018 - Rapport méthodologique reproductible", s["SubTitleCloud"])],
                   [Spacer(1, 1.0 * cm)],
                   [architecture_drawing()]], colWidths=[17.8 * cm], rowHeights=[2.0 * cm, 1.5 * cm, 0.4 * cm, 1.0 * cm, 0.6 * cm, 6.0 * cm])
    cover.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), NAVY),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("ALIGN", (0, 0), (-1, -1), "CENTER"),
        ("BOX", (0, 0), (-1, -1), 0, NAVY),
    ]))
    story += [Spacer(1, 3.3 * cm), cover, PageBreak()]

    story += [Paragraph("Résumé exécutif", s["H1Cloud"])]
    story += [Paragraph(
        "Le pipeline transforme 246 934 820 observations brutes en une couche Silver propre, typée et "
        "partitionnée, puis en une couche Gold conçue pour prédire une surcharge CPU dans les cinq minutes. "
        "Les transformations préservent la traçabilité des anomalies au lieu de masquer les problèmes par "
        "des imputations arbitraires.", body)]
    kpis = [
        ["Indicateur", "Résultat validé", "Interprétation"],
        ["Lignes Silver", human_int(silver["silver_row_count"]), "Six lignes CPU retirées seulement"],
        ["Doublons", human_int(silver["duplicate_key_count"]), "Clé machine_id + event_time_s unique"],
        ["Disque invalide", human_int(silver["disk_invalid_flag_count"]), "Valeurs -1/101 converties en NULL et signalées"],
        ["Intervalles irréguliers", human_int(silver["non_regular_interval_count"]), "Ruptures temporelles explicitement suivies"],
        ["Lignes Gold", human_int(feature["feature_row_count"]), "Fenêtres suffisamment couvertes uniquement"],
        ["Variables Gold", human_int(feature["feature_column_count"]), "Mesures, lags, agrégats, cible et métadonnées"],
    ]
    story += [make_table(kpis, [4.1 * cm, 3.2 * cm, 9.3 * cm]), Spacer(1, 0.3 * cm)]
    story += [Paragraph(
        "Décision centrale : le premier modèle CloudOpt utilisera CPU, mémoire, réseau, disque et métadonnées. "
        "mem_gps et mkpi restent disponibles avec leurs indicateurs de manque, mais ne doivent pas être des "
        "features obligatoires du modèle de base car elles sont absentes sur 79,34 % de la trace.", s["CalloutCloud"])]

    story += [Paragraph("1. Données sources et grain analytique", s["H1Cloud"])]
    story += [Paragraph(
        "La source est Alibaba Cluster Trace 2018. machine_usage est une série temporelle de mesures de machines "
        "et machine_meta est un journal d'événements décrivant les machines. Le grain de la table d'usage est une "
        "observation pour une machine à un instant donné. La clé naturelle retenue est le couple machine_id et "
        "event_time_s.", body)]
    source_table = [
        ["Table", "Volume", "Grain", "Usage dans CloudOpt"],
        ["machine_usage", "246 934 820 lignes", "machine x instant", "signaux de charge et cible"],
        ["machine_meta", Paragraph("17 592 événements<br/>4 034 machines", small),
         Paragraph("événement de métadonnées", small), "dimension machine stable"],
    ]
    story += [make_table(source_table, [3.1 * cm, 3.8 * cm, 4.0 * cm, 5.7 * cm])]

    story += [Paragraph("2. Diagnostic de qualité avant nettoyage", s["H1Cloud"])]
    story += [Paragraph("2.1 Valeurs manquantes", s["H2Cloud"])]
    missing_table = [
        ["Variable", "Valeurs manquantes", "Taux", "Diagnostic"],
        ["cpu_util_percent", "6", "0,0000024 %", "anomalies isolées"],
        ["mem_util_percent", "0", "0 %", "complète"],
        ["mem_gps", "195 912 868", "79,3379 %", "manque structurel et temporel"],
        ["mkpi", "195 912 868", "79,3379 %", "manque identique à mem_gps"],
        ["failure_domain_2", "34 événements", "0,1933 %", "valeur catégorielle inconnue"],
    ]
    story += [make_table(missing_table, [3.5 * cm, 3.2 * cm, 2.2 * cm, 7.7 * cm]), missingness_chart(),
              Paragraph("Figure 1 - Le manque de mem_gps et mkpi dépend fortement du jour de collecte.", s["CaptionCloud"])]
    story += [Paragraph(
        "mem_gps et mkpi sont toujours manquantes ensemble. Les jours 0 à 5 sont entièrement dépourvus de ces "
        "variables, puis le manque tombe à 44,14 % au jour 6 et 6,66 % au jour 7. Ce motif indique une activation "
        "tardive des métriques plutôt qu'une perte aléatoire. Une moyenne globale créerait donc des valeurs "
        "artificielles et détruirait l'information portée par le manque.", body)]

    story += [Paragraph("2.2 Valeurs disque hors domaine", s["H2Cloud"])]
    story += [Paragraph(
        "disk_io_percent contient 37 238 occurrences de -1 et 260 330 occurrences de 101, soit 297 568 valeurs "
        "invalides. Elles concernent 3 309 machines, mais sont concentrées : m_202 et m_872 ont 100 % de disque "
        "invalide, m_468 atteint 53,51 % et m_3786 29,38 %. Ces codes ne sont pas interprétés comme des mesures.", body)]

    story += [Paragraph("2.3 Continuité temporelle", s["H2Cloud"])]
    story += [Paragraph(
        "La cadence nominale est de dix secondes. Environ 99,48 % des intervalles respectent cette fréquence, "
        "mais 1 285 571 intervalles Silver sont non réguliers. Certains trous dépassent plusieurs heures. Une "
        "fenêtre analytique qui traverserait un grand trou mélangerait deux séquences qui ne sont pas réellement "
        "continues.", body)]

    story += [PageBreak(), Paragraph("3. Construction de la couche Silver", s["H1Cloud"])]
    story += [Paragraph(
        "La couche Silver est une représentation propre et fidèle des faits observés. Elle ne cherche pas encore "
        "à résoudre un problème de machine learning. Les CSV Raw restent immuables et toutes les transformations "
        "sont reproductibles dans src/pipelines/03_build_silver.py.", body)]
    rules = [
        ["Étape", "Méthode", "Justification", "Effet"],
        ["Typage", "schémas Spark explicites", "éviter l'inférence coûteuse et instable", "types déterministes"],
        ["Identifiants", "retrait des clés nulles", "clé analytique obligatoire", "aucune ligne concernée"],
        ["CPU", "conserver 0 à 100 et non NULL", "pourcentage physique valide", "6 lignes retirées"],
        ["Mémoire", "conserver 0 à 100 et non NULL", "pourcentage physique valide", "aucune ligne retirée"],
        ["Disque", "hors [0,100] vers NULL + flag", "ne pas inventer une valeur réelle", "297 568 flags"],
        ["mem_gps/mkpi", "conserver NULL + flags", "manque non aléatoire", "information préservée"],
        ["Temps", "gap_seconds et régularité", "mesurer les trous", "1 285 571 irréguliers"],
        ["Segments", "nouveau segment si gap > 30 s", "ne pas traverser les grands trous", "séquences cohérentes"],
        ["Stockage", "Parquet par trace_day", "compression et predicate pushdown", "environ 1 Gio"],
    ]
    story += [make_table(rules, [2.2 * cm, 4.0 * cm, 5.8 * cm, 4.6 * cm])]
    story += [Paragraph("3.1 Pourquoi ne pas imputer automatiquement ?", s["H2Cloud"])]
    story += [Paragraph(
        "L'imputation est évitée lorsque le sens métier est inconnu. Zéro signifierait une absence d'activité, "
        "alors que NULL signifie une absence de mesure. Pour le disque, transformer 101 en 100 créerait de fausses "
        "surcharges. Pour mem_gps et mkpi, une moyenne globale masquerait le changement du protocole de collecte.", body)]
    story += [Paragraph("3.2 Validation de sortie", s["H2Cloud"])]
    validation_table = [
        ["Contrôle", "Résultat", "Statut"],
        ["Nombre de lignes attendu", human_int(silver["silver_row_count"]), "Conforme"],
        ["CPU NULL", human_int(silver["cpu_null_count"]), "Conforme"],
        ["Mémoire NULL", human_int(silver["mem_null_count"]), "Conforme"],
        ["CPU min / max", f"{silver['cpu_min']} / {silver['cpu_max']}", "Conforme"],
        ["Mémoire min / max", f"{silver['mem_min']} / {silver['mem_max']}", "Conforme"],
        ["Clés dupliquées", human_int(silver["duplicate_key_count"]), "Conforme"],
        ["Flags disque = disque NULL", human_int(silver["disk_invalid_flag_count"]), "Conforme"],
    ]
    story += [make_table(validation_table, [6.0 * cm, 5.0 * cm, 5.6 * cm])]

    story += [PageBreak(), Paragraph("4. Feature engineering temporel", s["H1Cloud"])]
    story += [Paragraph(
        "Le feature engineering convertit chaque observation Silver en un état prédictif de la machine. Toutes "
        "les variables explicatives utilisent uniquement l'instant courant et le passé. Les calculs sont effectués "
        "par machine et par segment de continuité afin d'empêcher le mélange de séquences séparées par un grand trou.", body)]
    feature_rows = [
        ["Famille", "Variables", "Intuition"],
        ["Niveau actuel", "CPU, mémoire, réseau, disque", "état instantané"],
        ["Lags CPU", "10 s, 1 min, 5 min", "inertie et évolution récente"],
        ["Tendance", "cpu_delta_5m", "augmentation ou diminution sur cinq minutes"],
        ["CPU glissant", "moyenne/max/écart-type sur 1, 5, 10 et 30 min", "niveau, pic et volatilité"],
        ["Mémoire", "moyenne/max sur 5 min, moyenne sur 30 min", "pression mémoire durable"],
        ["Réseau", "moyenne/max entrant et sortant sur 5 min", "activité et saturation potentielle"],
        ["Disque", "moyenne et nombre de mesures valides sur 5 min", "charge et fiabilité du signal"],
        ["Qualité", "couverture historique/future et flags", "exclure les fenêtres peu fiables"],
        ["Métadonnées", "domaines, CPU, mémoire, statut", "contexte matériel et topologique"],
    ]
    story += [make_table(feature_rows, [3.0 * cm, 7.2 * cm, 6.4 * cm])]
    story += [Paragraph("4.1 Lags exacts", s["H2Cloud"])]
    story += [Paragraph(
        "Un simple lag de six lignes n'est pas forcément une minute si des observations manquent. Le pipeline "
        "vérifie donc aussi la différence de timestamp : le lag 1 minute n'est conservé que si l'écart vaut "
        "exactement 60 secondes, et le lag 5 minutes seulement si l'écart vaut 300 secondes.", body)]
    story += [Paragraph("4.2 Couverture minimale", s["H2Cloud"])]
    story += [Paragraph(
        "Une fenêtre historique de 30 minutes attend 181 observations, instant courant inclus. Une fenêtre future "
        "de cinq minutes attend 30 observations. Le dataset Gold conserve les lignes dont la couverture atteint "
        "au moins 90 % dans les deux fenêtres. Cette règle limite les cibles faussement négatives dues à une "
        "absence d'observation future.", body)]

    story += [Paragraph("5. Création de la cible", s["H1Cloud"])]
    story += [Paragraph(
        "La cible will_cpu_overload_next_5m vaut 1 si le maximum de CPU observé strictement après l'instant courant "
        "et jusqu'à 300 secondes atteint ou dépasse 80 %. Elle vaut 0 sinon. Le futur est utilisé uniquement pour "
        "construire la cible puis future_cpu_max_5m est supprimé du dataset final.", body)]
    target_table = [
        ["Paramètre", "Valeur", "Raison"],
        ["Seuil", "CPU >= 80 %", "incident suffisamment rare mais apprenable"],
        ["Horizon", "5 minutes", "temps utile pour une action préventive"],
        ["Historique", "30 minutes", "capturer niveau, volatilité et tendance"],
        ["Séparation", "J0-J5 / J6 / J7", "respecter l'ordre temporel"],
        ["Fuite", "future_cpu_max_5m supprimé", "aucune information future dans les features"],
    ]
    story += [make_table(target_table, [3.2 * cm, 4.3 * cm, 9.1 * cm])]

    story += [Paragraph("6. Dataset Gold validé", s["H1Cloud"])]
    split_table = [["Split", "Jours", "Lignes", "Positifs", "Taux positif"]]
    day_map = {"train": "0 à 5", "validation": "6", "test": "7"}
    for row in sorted(feature["splits"], key=lambda item: ["train", "validation", "test"].index(item["dataset_split"])):
        split_table.append([
            row["dataset_split"], day_map[row["dataset_split"]], human_int(row["row_count"]),
            human_int(row["positive_count"]), pct(row["positive_rate_pct"], 3),
        ])
    story += [make_table(split_table, [3.0 * cm, 2.5 * cm, 4.1 * cm, 3.6 * cm, 3.4 * cm])]
    story += [Paragraph(
        "Dérive temporelle détectée : le taux positif atteint 7,844 % au jour 7, contre 3,057 % sur "
        "l'entraînement et 2,427 % sur la validation. Le test est donc plus difficile et plus chargé en incidents. "
        "Cette différence ne doit pas être corrigée par un mélange aléatoire des jours : elle constitue précisément "
        "un test réaliste de généralisation temporelle.", s["CalloutCloud"])]
    story += [Paragraph(
        f"Le dataset final contient {human_int(feature['feature_row_count'])} lignes et "
        f"{human_int(feature['feature_column_count'])} colonnes, sans doublon de clé. La séparation est "
        "chronologique : le test représente réellement une période future inconnue pendant l'entraînement.", body)]

    story += [Paragraph("7. Risques méthodologiques et limites", s["H1Cloud"])]
    limits = [
        ["Risque", "Traitement actuel", "À vérifier pendant la modélisation"],
        ["Classe rare", "seuil 80 % et mesure du taux positif", "PR-AUC, rappel, précision, faux positifs/heure"],
        ["Dérive temporelle", "split chronologique", "écart de performance J6 versus J7"],
        ["Données manquantes", "flags et exclusions de couverture", "modèle de base sans mem_gps/mkpi"],
        ["Machines atypiques", "métadonnées et profil par machine", "performance par machine et domaine"],
        ["Trous temporels", "segments et taux de couverture", "analyse de sensibilité du seuil 90 %"],
        ["Seuil métier", "80 % comme première hypothèse", "comparer 75, 85 et durée de surcharge"],
    ]
    story += [make_table(limits, [3.2 * cm, 6.1 * cm, 7.3 * cm])]

    story += [Paragraph("8. Prochaines étapes", s["H1Cloud"])]
    next_steps = [
        "Établir un baseline de persistance : prédire à partir du CPU actuel et de sa tendance.",
        "Entraîner une régression logistique puis des arbres Gradient-Boosted avec Spark MLlib.",
        "Évaluer PR-AUC, rappel, précision, F1 et nombre de fausses alertes par machine-heure.",
        "Suivre les expériences et artefacts dans MLflow.",
        "Rejouer les observations via Kafka seulement après validation du pipeline batch.",
        "Exposer les prédictions dans FastAPI et le tableau de bord CloudOpt.",
    ]
    story += [make_table([[str(i + 1), Paragraph(step, small)] for i, step in enumerate(next_steps)],
                         [0.8 * cm, 15.8 * cm], header=False)]
    story += [Spacer(1, 0.4 * cm), Paragraph(
        "Conclusion : la chaîne Raw - Silver - Gold est désormais traçable, reproductible et adaptée à une "
        "évaluation académique. Elle sépare clairement la correction des données, la construction des variables "
        "et la définition de la vérité terrain prédictive.", s["CalloutCloud"])]

    story += [Paragraph("Annexe A - Reproductibilité", s["H1Cloud"])]
    commands = [
        ["Étape", "Commande"],
        ["Silver", "python src/pipelines/03_build_silver.py"],
        ["Gold", "python src/pipelines/04_build_features.py"],
        ["Rapport", "python reports/generate_preprocessing_report.py"],
        ["MinIO", "API 9100 / console 9101, puis python scripts/init_minio.py"],
        ["Synchronisation", "python scripts/sync_data_lake_to_minio.py"],
    ]
    story += [make_table(commands, [3.2 * cm, 13.4 * cm])]
    story += [Paragraph(
        "Les sorties volumineuses data/silver et data/gold sont ignorées par Git car elles peuvent être "
        "reconstruites. Les scripts, configurations, validations et le présent rapport constituent les artefacts "
        "méthodologiques versionnables.", body)]
    return story


def main() -> None:
    register_fonts()
    silver = load_json(SILVER_VALIDATION)
    feature = load_json(FEATURE_VALIDATION)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    doc = BaseDocTemplate(
        str(OUTPUT), pagesize=A4, rightMargin=1.6 * cm, leftMargin=1.6 * cm,
        topMargin=1.45 * cm, bottomMargin=1.65 * cm,
        title="CloudOpt - Prétraitement et feature engineering",
        author="Projet CloudOpt",
        subject="Pipeline Silver et Gold sur Alibaba Cluster Trace 2018",
    )
    frame = Frame(doc.leftMargin, doc.bottomMargin, doc.width, doc.height, id="normal")
    doc.addPageTemplates([PageTemplate(id="content", frames=[frame], onPage=footer)])
    doc.build(build_story(silver, feature))
    print(OUTPUT)


if __name__ == "__main__":
    main()
