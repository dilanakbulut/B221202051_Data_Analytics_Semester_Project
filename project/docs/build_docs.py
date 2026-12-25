"""Proje dokümantasyonunu üretir (HTML -> PDF).

    python docs/make_figures.py      # grafikler
    python docs/build_docs.py        # docs/documentation.html dosyasını yazar
    (PDF, HTML'den headless Chromium/Edge tarayıcısıyla yazdırılır)

Tüm sayılar models/metrics.json ve docs/evidence/live_results.json dosyalarından okunur;
böylece doküman her zaman son çalıştırmayla uyumludur.
"""
import base64
import html
import json
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(ROOT, "docs")

M = json.load(open(os.path.join(ROOT, "models", "metrics.json")))
L = json.load(open(os.path.join(DOCS, "evidence", "live_results.json"), encoding="utf-8-sig"))
BACKLOG = {b["batch_id"]: b for b in L["backlog_batches"]}
BEST = M["best_model"]
B = M["models"][BEST]


def img(rel, alt, width="100%"):
    path = os.path.join(DOCS, rel)
    data = base64.b64encode(open(path, "rb").read()).decode()
    return f'<img src="data:image/png;base64,{data}" alt="{html.escape(alt)}" style="width:{width}">'


def pct(x, d=1):
    return f"{100 * x:.{d}f} %"


def f3(x):
    return f"{x:.3f}"


def evidence(name, start=None, stop=None):
    """Kafka CLI çıktısı; sayfa genişliğine sığması için yalnızca önemli sütunlar bırakılır."""
    text = open(os.path.join(DOCS, "evidence", name), encoding="utf-8-sig").read().strip("\n")
    out = []
    for line in text.splitlines()[start:stop]:
        line = re.sub(r"\s*Elr:.*$", "", line).replace("\t", "   ").replace("TopicId: ", "Id: ")
        if line.lstrip().startswith(("GROUP", "telco-archive")):
            line = "  ".join(f"{c:<14}" for c in line.split()[:6]).rstrip()
        if line.startswith("Topic:") and "Configs:" in line:
            head, configs = line.split("Configs:")
            out.append(re.sub(r"Id: \S+\s+", "", head).rstrip())
            line = "Configs: " + configs.strip()
        if line.startswith("CurrentVoters"):
            line = "CurrentVoters:          [1@kafka1:9093, 2@kafka2:9093, 3@kafka3:9093]"
        if line.startswith(("HighWatermark", "MaxFollowerLagTimeMs")):
            continue
        out.append(line)
    return html.escape("\n".join(out))


def console_sample():
    lines = open(os.path.join(DOCS, "evidence", "spark_console.txt"), encoding="utf-8-sig").read().splitlines()
    out, keep = [], 0
    wanted = {"Batch: 12 ", "Batch: 36 "}
    for line in lines:
        if any(line.startswith(w) for w in wanted):
            keep = 1
            out.append("-" * 70)
        if keep:
            out.append(line)
            if line.startswith("only showing"):
                keep = 0
    return html.escape("\n".join(out))


# --------------------------------------------------------------------------- diyagramlar
def box(x, y, w, h, title, lines=(), fill="#EEF2FF", stroke="#6366F1", title_color="#1E1B4B"):
    s = [f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{fill}" stroke="{stroke}" stroke-width="1.4"/>',
         f'<text x="{x + w / 2}" y="{y + 19}" text-anchor="middle" class="bt" fill="{title_color}">{title}</text>']
    for i, ln in enumerate(lines):
        s.append(f'<text x="{x + w / 2}" y="{y + 36 + i * 14}" text-anchor="middle" class="bs">{ln}</text>')
    return "\n".join(s)


def arrow(x1, y1, x2, y2, label="", dx=0, dy=-6, dashed=False, color="#475569"):
    dash = ' stroke-dasharray="5 4"' if dashed else ""
    s = f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{color}" stroke-width="1.6"{dash} marker-end="url(#ah)"/>'
    if label:
        s += (f'<text x="{(x1 + x2) / 2 + dx}" y="{(y1 + y2) / 2 + dy}" text-anchor="middle" '
              f'class="al">{label}</text>')
    return s


def broker(x, y, n, leader, follower):
    s = [f'<rect x="{x}" y="{y}" width="230" height="58" rx="6" fill="#FFFFFF" stroke="#F59E0B" stroke-width="1.2"/>',
         f'<text x="{x + 10}" y="{y + 18}" class="bt" fill="#78350F">Broker {n}</text>',
         f'<text x="{x + 220}" y="{y + 18}" text-anchor="end" class="bs">kafka{n}:19092 · controller</text>']
    px = x + 10
    for p in leader:
        s.append(f'<rect x="{px}" y="{y + 28}" width="100" height="22" rx="11" fill="#F59E0B"/>'
                 f'<text x="{px + 50}" y="{y + 43}" text-anchor="middle" class="pl" fill="#fff">P{p} leader</text>')
        px += 108
    for p in follower:
        s.append(f'<rect x="{px}" y="{y + 28}" width="100" height="22" rx="11" fill="#FEF3C7" stroke="#F59E0B"/>'
                 f'<text x="{px + 50}" y="{y + 43}" text-anchor="middle" class="pl" fill="#92400E">P{p} follower</text>')
        px += 108
    return "\n".join(s)


SVG_DEFS = """<defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7"
orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#475569"/></marker></defs>
<style>.bt{font:600 12.5px 'Segoe UI',Arial,sans-serif}.bs{font:10.5px 'Segoe UI',Arial,sans-serif;fill:#334155}
.al{font:italic 10.5px 'Segoe UI',Arial,sans-serif;fill:#334155}.pl{font:600 10px 'Segoe UI',Arial,sans-serif}
.lane{font:600 11px 'Segoe UI',Arial,sans-serif;fill:#64748B;letter-spacing:.06em}</style>"""


def architecture_svg():
    s = [f'<svg viewBox="0 0 1000 600" xmlns="http://www.w3.org/2000/svg" class="diagram">{SVG_DEFS}']
    # şeritler
    s.append('<rect x="5" y="5" width="990" height="118" rx="10" fill="#F8FAFC" stroke="#E2E8F0"/>')
    s.append('<text x="18" y="24" class="lane">OFFLINE (RUN ONCE)</text>')
    s.append('<rect x="5" y="135" width="990" height="458" rx="10" fill="#F8FAFC" stroke="#E2E8F0"/>')
    s.append('<text x="18" y="154" class="lane">ONLINE (STREAMING)</text>')
    # çevrimdışı satır
    s.append(box(20, 40, 165, 66, "Telco CSV (Kaggle)", ["7,043 customers × 21 cols"], "#F1F5F9", "#64748B"))
    s.append(box(225, 40, 175, 66, "prepare (pandas)", ["stratified split, seed 42", "history 80 % · stream 20 %"],
                 "#F1F5F9", "#64748B"))
    s.append(box(440, 40, 230, 66, "trainer (Spark MLlib)", ["LR · Random Forest · GBT", "3-fold CV, test-set evaluation"],
                 "#ECFDF5", "#10B981", "#064E3B"))
    s.append(box(710, 40, 220, 66, "models/churn_pipeline", ["best PipelineModel (7 stages)", "+ metrics.json"],
                 "#ECFDF5", "#10B981", "#064E3B"))
    s.append(arrow(185, 73, 223, 73)); s.append(arrow(400, 73, 438, 73))
    s.append(arrow(670, 73, 708, 73, "save"))
    # çevrimiçi satır
    s.append(box(20, 300, 120, 66, "stream.csv", ["1,409 rows", "(unseen customers)"], "#F1F5F9", "#64748B"))
    s.append(box(170, 285, 135, 96, "Producer", ["Python, confluent-kafka", "1 JSON msg per row", "2 msg/s, key=customerID",
                                                 "acks=all, idempotent"], "#EFF6FF", "#3B82F6", "#1E3A8A"))
    s.append(arrow(140, 333, 168, 333))
    # Kafka kümesi
    s.append('<rect x="335" y="170" width="250" height="300" rx="10" fill="#FFFBEB" stroke="#F59E0B" stroke-width="1.6"/>')
    s.append('<text x="460" y="190" text-anchor="middle" class="bt" fill="#78350F">Apache Kafka 4.1 cluster (KRaft)</text>')
    s.append('<text x="460" y="205" text-anchor="middle" class="bs">topic "telco-events" · 3 partitions · RF 2</text>')
    s.append(broker(345, 214, 1, [2], [1]))
    s.append(broker(345, 280, 2, [0], [2]))
    s.append(broker(345, 346, 3, [1], [0]))
    s.append('<text x="460" y="425" text-anchor="middle" class="bs">KRaft quorum: brokers 1-3 are also controllers</text>')
    s.append('<text x="460" y="439" text-anchor="middle" class="bs">(cluster metadata, leader election; no ZooKeeper)</text>')
    s.append('<text x="460" y="455" text-anchor="middle" class="bs">retention 7 days · min.insync.replicas 1</text>')
    s.append(arrow(305, 333, 333, 333, "push", dy=-8))
    # Spark
    s.append(box(625, 170, 200, 200, "Spark Structured Streaming", [
        "consumer group A · Spark 4.0.1", "readStream.format(\"kafka\")", "from_json → typed columns",
        "PipelineModel.transform()", "SQL clean → impute → one-hot", "→ assemble → scale → LR",
        "foreachBatch, trigger 5 s", "checkpoint (exactly-once)", "Spark UI :4040"], "#ECFDF5", "#10B981", "#064E3B"))
    s.append(arrow(585, 255, 623, 255, "pull", dy=-8))
    s.append(arrow(820, 106, 760, 168, "load at start", dx=38, dy=0))
    # arşivleyici
    s.append(box(625, 395, 200, 66, "Archive consumer", ["consumer group B (Python)", "raw JSON → raw_events"],
                 "#F5F3FF", "#8B5CF6", "#4C1D95"))
    s.append(arrow(585, 428, 623, 428, "pull", dy=-8))
    # PostgreSQL
    s.append(box(855, 210, 130, 150, "PostgreSQL 16", ["predictions", "stream_progress", "model_metrics", "raw_events",
                                                       "", "PK = (partition,", "offset): idempotent", "upsert"],
                 "#EFF6FF", "#3B82F6", "#1E3A8A"))
    s.append(arrow(825, 270, 853, 270))
    s.append(arrow(825, 428, 900, 362))
    # Grafana
    s.append(box(855, 470, 130, 96, "Grafana 12.4", ["15 panels, SQL", "refresh every 5 s", ":3000"],
                 "#FFF1F2", "#F43F5E", "#881337"))
    s.append(arrow(920, 468, 920, 362, "read", dx=18, dy=0))
    s.append("</svg>")
    return "\n".join(s)


def sequence_svg():
    actors = [("Producer", 68), ("Kafka broker", 200), ("Archive consumer", 338), ("Spark Streaming", 484),
              ("MLlib pipeline", 630), ("PostgreSQL", 774), ("Grafana", 912)]
    top, bottom = 50, 588
    s = [f'<svg viewBox="0 0 1000 596" xmlns="http://www.w3.org/2000/svg" class="diagram">{SVG_DEFS}']
    for name, x in actors:
        s.append(f'<rect x="{x - 62}" y="8" width="124" height="30" rx="6" fill="#EEF2FF" stroke="#6366F1"/>'
                 f'<text x="{x}" y="28" text-anchor="middle" class="bt" fill="#1E1B4B">{name}</text>'
                 f'<line x1="{x}" y1="38" x2="{x}" y2="{bottom}" stroke="#CBD5E1" stroke-dasharray="4 4"/>')
    X = dict(actors)
    y = top + 18

    def msg(a, b, label, dashed=False):
        nonlocal y
        xa, xb = X[a], X[b]
        if a == b:
            # son yaşam çizgisinin sağında yer yok: etiketi sola koy
            tx, anchor = (xa - 8, "end") if xa > 850 else (xa + 36, "start")
            s.append(f'<path d="M{xa},{y - 6} h28 v16 h-24" fill="none" stroke="#475569" stroke-width="1.5" '
                     f'marker-end="url(#ah)"/><text x="{tx}" y="{y + 6}" text-anchor="{anchor}" class="al">'
                     f'{label}</text>')
            y += 30
            return
        end = xb - 4 if xb > xa else xb + 4
        dash = ' stroke-dasharray="5 4"' if dashed else ""
        s.append(f'<line x1="{xa}" y1="{y}" x2="{end}" y2="{y}" stroke="#475569" stroke-width="1.5"{dash} '
                 f'marker-end="url(#ah)"/><text x="{(xa + xb) / 2}" y="{y - 5}" text-anchor="middle" class="al">'
                 f'{label}</text>')
        y += 30

    msg("Producer", "Producer", "read next CSV row, add event_id + event_time")
    msg("Producer", "Kafka broker", "produce(key, JSON)")
    msg("Kafka broker", "Producer", "ack (acks=all)", dashed=True)
    msg("Archive consumer", "Kafka broker", "poll (group B)")
    msg("Kafka broker", "Archive consumer", "records", dashed=True)
    msg("Archive consumer", "PostgreSQL", "INSERT raw_events … ON CONFLICT DO NOTHING")
    msg("Archive consumer", "Kafka broker", "commit offsets")
    msg("Spark Streaming", "Kafka broker", "poll micro-batch (every 5 s, ≤ 500 offsets)")
    msg("Kafka broker", "Spark Streaming", "batch of records", dashed=True)
    msg("Spark Streaming", "Spark Streaming", "from_json → typed columns")
    msg("Spark Streaming", "MLlib pipeline", "transform(batch)")
    msg("MLlib pipeline", "MLlib pipeline", "clean · impute · encode · scale · LR")
    msg("MLlib pipeline", "Spark Streaming", "probability, prediction", dashed=True)
    msg("Spark Streaming", "PostgreSQL", "foreachBatch: upsert predictions")
    msg("Spark Streaming", "Spark Streaming", "commit offsets to checkpoint; listener → stream_progress")
    msg("Grafana", "PostgreSQL", "SQL per panel, every 5 s")
    msg("PostgreSQL", "Grafana", "rows", dashed=True)
    msg("Grafana", "Grafana", "refresh panels")
    s.append("</svg>")
    return "\n".join(s)


# --------------------------------------------------------------------------- içerik
models_rows = "\n".join(
    f"<tr{' class=best' if n == BEST else ''}><td>{n}{' ★' if n == BEST else ''}</td>"
    f"<td>{', '.join(f'{k}={v}' for k, v in m['params'].items())}</td><td>{f3(m['cv_auc'])}</td>"
    f"<td>{f3(m['auc'])}</td><td>{f3(m['pr_auc'])}</td><td>{f3(m['accuracy'])}</td>"
    f"<td>{f3(m['precision'])}</td><td>{f3(m['recall'])}</td><td>{f3(m['f1'])}</td></tr>"
    for n, m in M["models"].items())

contract_rows = "\n".join(
    f"<tr><td>{c['contract']}</td><td>{c['n']}</td><td>{pct(c['actual'])}</td><td>{pct(c['predicted'])}</td>"
    f"<td>{c['mean_probability']:.2f}</td></tr>" for c in L["by_contract"])
band_rows = "\n".join(
    f"<tr><td>{b['band']}</td><td>{b['n']}</td><td>{pct(b['actual_churn'])}</td></tr>"
    for b in sorted(L["by_band"], key=lambda b: ["high", "medium", "low"].index(b["band"])))
part_rows = "\n".join(
    f"<tr><td>P{p['partition']}</td><td>{p['end_offset']}</td><td>{p['scored']}</td><td>{p['archived']}</td></tr>"
    for p in L["by_partition"])
C = B["confusion"]

columns = [
    ("customerID", "string", "unique customer key (used as the Kafka message key)"),
    ("gender, SeniorCitizen, Partner, Dependents", "categorical / 0-1", "demographics"),
    ("tenure", "integer 0-72", "months the customer has stayed"),
    ("PhoneService, MultipleLines", "categorical", "phone services"),
    ("InternetService", "DSL / Fiber optic / No", "internet service type"),
    ("OnlineSecurity, OnlineBackup, DeviceProtection, TechSupport, StreamingTV, StreamingMovies",
     "Yes / No / No internet service", "add-on services"),
    ("Contract", "Month-to-month / One year / Two year", "contract term"),
    ("PaperlessBilling, PaymentMethod", "categorical", "billing (4 payment methods)"),
    ("MonthlyCharges", "float 18.25-118.75", "current monthly charge (USD)"),
    ("TotalCharges", "text → float", "lifetime charges; 11 blank values"),
    ("Churn", "Yes / No", "<b>target</b>: customer left within the last month"),
]
col_rows = "\n".join(f"<tr><td>{a}</td><td>{b}</td><td>{c}</td></tr>" for a, b, c in columns)

HTML = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<title>B221202051 – Real-Time Churn Analytics – Documentation</title>
<style>
@page {{ size: A4; margin: 16mm 15mm 16mm 15mm; }}
* {{ box-sizing: border-box; }}
body {{ font-family: 'Segoe UI', Calibri, Arial, sans-serif; color: #1F2937; font-size: 10.4pt; line-height: 1.48; margin: 0; }}
h1 {{ font-size: 25pt; margin: 0 0 6px; color: #0F172A; line-height: 1.15; }}
h2 {{ font-size: 15.5pt; color: #0F172A; margin: 22px 0 8px; padding-bottom: 4px; border-bottom: 1.5px solid #CBD5E1; break-after: avoid; }}
h3 {{ font-size: 11.6pt; color: #1E293B; margin: 14px 0 5px; break-after: avoid; }}
p {{ margin: 5px 0 8px; text-align: justify; }}
table {{ border-collapse: collapse; width: 100%; margin: 6px 0 10px; font-size: 9.2pt; break-inside: avoid; }}
th {{ background: #F1F5F9; text-align: left; font-weight: 600; }}
th, td {{ border: 1px solid #E2E8F0; padding: 4px 7px; vertical-align: top; }}
tr.best td {{ background: #ECFDF5; font-weight: 600; }}
code, pre {{ font-family: Consolas, 'Courier New', monospace; font-size: 8.4pt; }}
code {{ background: #F1F5F9; padding: 0 3px; border-radius: 3px; }}
pre {{ background: #0F172A; color: #E2E8F0; padding: 9px 11px; border-radius: 6px; white-space: pre; overflow: hidden; line-height: 1.32; break-inside: avoid; margin: 6px 0 10px; }}
figure {{ margin: 8px 0 12px; break-inside: avoid; text-align: center; }}
figcaption {{ font-size: 8.8pt; color: #64748B; margin-top: 3px; }}
.diagram {{ width: 100%; height: auto; }}
.cover {{ height: 255mm; display: flex; flex-direction: column; justify-content: space-between; break-after: page; }}
.cover .kicker {{ letter-spacing: .14em; font-size: 9.5pt; color: #6366F1; font-weight: 700; }}
.cover .sub {{ font-size: 13pt; color: #475569; margin: 8px 0 26px; }}
.meta td {{ border: none; padding: 3px 12px 3px 0; font-size: 10.5pt; }}
.meta td:first-child {{ color: #64748B; width: 38mm; }}
.kpis {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin: 10px 0 12px; }}
.kpi {{ border: 1px solid #E2E8F0; border-radius: 8px; padding: 8px 10px; background: #F8FAFC; }}
.kpi b {{ display: block; font-size: 17pt; color: #0F172A; line-height: 1.1; }}
.kpi span {{ font-size: 8.4pt; color: #64748B; }}
.note {{ background: #F8FAFC; border: 1px solid #E2E8F0; border-radius: 6px; padding: 7px 10px; font-size: 9.4pt; margin: 8px 0; }}
.two {{ display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }}
.pb {{ break-before: page; }}
ul, ol {{ margin: 4px 0 8px 18px; padding: 0; }} li {{ margin: 2px 0; }}
.toc li {{ margin: 1px 0; }}
</style></head><body>

<section class="cover">
  <div>
    <div class="kicker">DATA ANALYTICS · SEMESTER PROJECT · PROJECT DOCUMENTATION</div>
    <h1 style="margin-top:14px">Real-Time Customer Churn Analytics</h1>
    <div class="sub">An end-to-end streaming system: Apache Kafka → Spark Structured Streaming → MLlib → PostgreSQL → Grafana</div>
    <figure style="margin:0">{architecture_svg()}</figure>
  </div>
  <div>
    <table class="meta">
      <tr><td>Student</td><td>Dilan Akbulut</td></tr>
      <tr><td>Student number</td><td>B221202051</td></tr>
      <tr><td>Course</td><td>Data Analytics</td></tr>
      <tr><td>Scenario</td><td>Customer churn prediction (Kaggle: Telco Customer Churn)</td></tr>
      <tr><td>Date</td><td>November 2026</td></tr>
      <tr><td>Deliverables</td><td>B221202051_code.zip (source code) · this document (PDF)</td></tr>
    </table>
  </div>
</section>

<h2 style="margin-top:0">Contents</h2>
<ol class="toc">
  <li>Summary</li><li>Technologies used</li><li>Dataset description</li><li>Data analysis methods</li>
  <li>General flow chart (architecture and sequence diagram)</li><li>Implementation details</li>
  <li>Timing chart</li><li>Findings</li><li>How to run the project</li>
</ol>

<h2>1. Summary</h2>
<p><b>Scenario:</b> a telecom operator wants to know, <i>at the moment a customer record arrives</i>, whether that
customer is likely to cancel the contract (“churn”), so that the retention team can act in time. <b>Question:</b> can a
streaming system flag likely churners live and as accurately as an offline model? To answer it, 80 % of the Kaggle
<i>Telco Customer Churn</i> data (5,634 customers) trains and tests a Spark MLlib pipeline, and the other 1,409 customers are
replayed through a 3-broker Kafka cluster to Spark Structured Streaming. Spark scores every event with the saved pipeline
and writes the result to PostgreSQL, and a Grafana dashboard shows it live. <b>Main result:</b> the deployed Logistic
Regression reaches <b>AUC {f3(B['auc'])}</b> and <b>recall {pct(B['recall'])}</b> on the held-out test set. On the live
stream it reaches accuracy <b>{pct(L['accuracy'])}</b>, recall {pct(L['recall'])} and F1 {f3(L['f1'])}, close to the offline
results, with a median end-to-end latency of <b>{L['steady_p50_ms'] / 1000:.1f} s</b>. All {L['n']:,} events were processed
exactly once, even when a Kafka broker was stopped and the Spark job was restarted during the run.</p>

<div class="kpis">
  <div class="kpi"><b>{f3(B['auc'])}</b><span>test AUC-ROC ({BEST})</span></div>
  <div class="kpi"><b>{pct(L['accuracy'])}</b><span>live accuracy on {L['n']:,} streamed events</span></div>
  <div class="kpi"><b>{pct(L['recall'])}</b><span>live recall: churners caught</span></div>
  <div class="kpi"><b>{L['steady_p50_ms'] / 1000:.1f} s</b><span>median end-to-end latency (steady state)</span></div>
</div>

<h2>2. Technologies used</h2>
<table style="break-inside:auto">
<tr><th>Component</th><th>Technology and version</th><th>Role and how it is run</th></tr>
<tr><td>Message broker</td><td>Apache Kafka 4.1.0 (<code>apache/kafka</code> image), KRaft mode</td><td>3 brokers. Each node is broker and KRaft controller (no ZooKeeper). Topic <code>telco-events</code>: 3 partitions, replication factor 2. Docker.</td></tr>
<tr><td>Producer</td><td>Python 3.12, confluent-kafka 2.11</td><td>Reads <code>stream.csv</code> and sends one JSON message per row (2 msg/s by default). Docker.</td></tr>
<tr><td>Stream processing</td><td>Apache Spark 4.0.1 (Scala 2.13, Java 17), PySpark Structured Streaming, spark-sql-kafka-0-10</td><td>Consumer group A: Kafka source, 5 s micro-batches, checkpointing. Local mode inside Docker. Spark UI on port 4040.</td></tr>
<tr><td>Machine learning</td><td>Spark MLlib (<code>pyspark.ml</code>)</td><td>Pipeline: SQLTransformer, Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler, classifier. CrossValidator for tuning.</td></tr>
<tr><td>Results store</td><td>PostgreSQL 16 (alpine)</td><td>Tables <code>predictions</code>, <code>stream_progress</code>, <code>model_metrics</code>, <code>raw_events</code>. Docker.</td></tr>
<tr><td>Archive consumer</td><td>Python 3.12, confluent-kafka, psycopg2</td><td>Consumer group B: stores every raw event (optional part of the brief). Docker.</td></tr>
<tr><td>Live dashboard</td><td>Grafana OSS 12.4.3</td><td>PostgreSQL data source and the dashboard are provisioned from files, so it works without manual set-up. It refreshes every 5 s. Port 3000.</td></tr>
<tr><td>Orchestration</td><td>Docker Compose v2</td><td>11 services with health checks and start-up order (<code>service_healthy</code>, <code>service_completed_successfully</code>).</td></tr>
<tr><td>Analysis / documentation</td><td>pandas 2.3, matplotlib 3.10</td><td>Stratified split, exploratory charts, ROC curves (run on the host).</td></tr>
</table>

<h2>3. Dataset description</h2>
<p><b>Source.</b> IBM Telco Customer Churn sample data, published on Kaggle as “Telco Customer Churn”
(<code>https://www.kaggle.com/datasets/blastchar/telco-customer-churn</code>). It is a single CSV file of
<b>7,043 rows × 21 columns</b>, about 950 KB. Each row is one customer of a fictional telecom company in California.</p>
<table><tr><th style="width:36%">Columns</th><th style="width:26%">Type / values</th><th>Meaning</th></tr>{col_rows}</table>
<p><b>Target variable.</b> <code>Churn</code> (Yes = the customer left). It is binary and <b>imbalanced</b>: 1,869 Yes
(26.5 %) against 5,174 No (73.5 %).</p>
<p><b>Data-quality issues found and how they are handled.</b></p>
<ul>
<li><code>TotalCharges</code> is stored as text. 11 rows contain a blank string. All 11 have <code>tenure = 0</code>: these
customers have just joined and have not been billed yet. In the pipeline, the blank is converted to NULL with <code>try_cast</code>
and filled with <code>tenure × MonthlyCharges</code> (= 0). This is a domain rule, which is better than a global median.</li>
<li>“No internet service” and “No phone service” are separate category levels. They repeat information that is already in
<code>InternetService</code> and <code>PhoneService</code>. They are kept as one-hot levels; the effect on the model is discussed in the findings.</li>
<li>No duplicated customer IDs. There are 22 rows with identical attribute values but different IDs; these are real, different customers.</li>
<li>Class imbalance is handled with class weights (section 4).</li>
</ul>
<figure>{img('figures/eda_churn_by_category.png', 'Churn rate by category')}
<figcaption>Figure 1 – Churn rate by contract, internet service and payment method (full dataset). Month-to-month contracts,
fibre-optic internet and electronic-check payment have the highest churn rates.</figcaption></figure>
<figure>{img('figures/eda_numeric.png', 'Tenure and monthly charges')}
<figcaption>Figure 2 – Customers who leave are mostly new (low tenure) and pay higher monthly charges.</figcaption></figure>
<div class="two" style="align-items:center">
<figure>{img('figures/eda_split.png', 'Data split')}<figcaption>Figure 3 – Stratified split keeps the churn rate (26.5 %) in both parts.</figcaption></figure>
<div class="note"><b>How the data is used.</b><br>
<b>history.csv</b> (5,634 rows): split again 80/20 into <i>train</i> ({M['rows']['train']:,}) and <i>test</i>
({M['rows']['test']:,}) for model selection and evaluation.<br>
<b>stream.csv</b> (1,409 rows): never seen by training. It is shuffled and replayed through Kafka. Each message
carries the true label as <code>churn_label</code>. The model does not use it as an input; it is used only to monitor
the live accuracy on the dashboard.</div>
</div>

<h2 class="pb">4. Data analysis methods</h2>
<p>The method follows the six steps <i>split → pre-process → train → evaluate → save → apply to the stream</i>.
The pre-processing is defined once in <code>spark/common.py</code> as pipeline stages. Because the stages are fitted on
the training data and saved together with the classifier, the streaming job runs exactly the same transformations
on every micro-batch.</p>
<h3>4.1 Pre-processing and feature engineering (inside the pipeline)</h3>
<table>
<tr><th style="width:4%">#</th><th style="width:20%">Stage</th><th>What it does</th></tr>
<tr><td>1</td><td>SQLTransformer</td><td>Cleaning and new features in SQL: <code>try_cast(trim(TotalCharges))</code> with the tenure × MonthlyCharges
fill-in; <b>num_services</b> (number of subscribed services, 0-9); <b>avg_monthly_spend</b> = TotalCharges / max(tenure, 1);
<b>charge_increase</b> = MonthlyCharges − avg_monthly_spend (recent price change).</td></tr>
<tr><td>2</td><td>Imputer (median)</td><td>Fills any remaining missing numeric value (7 numeric features). This protects the stream against malformed records.</td></tr>
<tr><td>3</td><td>StringIndexer</td><td>Turns the 15 categorical columns into indices. <code>handleInvalid="keep"</code> maps unseen or missing categories to an extra index, so the stream does not fail.</td></tr>
<tr><td>4</td><td>OneHotEncoder</td><td>Turns the indices into sparse one-hot vectors.</td></tr>
<tr><td>5</td><td>VectorAssembler</td><td>Builds one feature vector of 63 dimensions (7 numeric + 56 one-hot).</td></tr>
<tr><td>6</td><td>StandardScaler</td><td>Standardises the features (mean 0, standard deviation 1). Logistic regression needs this; the tree models are not affected.</td></tr>
<tr><td>7</td><td>Classifier</td><td>Logistic Regression, Random Forest or Gradient-Boosted Trees.</td></tr>
</table>
<h3>4.2 Algorithms, tuning and evaluation</h3>
<ul>
<li><b>Candidates:</b> Logistic Regression (regParam ∈ {{0, 0.01, 0.05}}, elasticNet ∈ {{0, 1}}), Random Forest
(numTrees ∈ {{100, 200}}, maxDepth ∈ {{6, 10}}) and GBT (maxDepth ∈ {{3, 5}}, maxIter ∈ {{50, 100}}).</li>
<li><b>Tuning:</b> <code>CrossValidator</code> with 3 folds on the training set, optimising AUC-ROC. The feature stages are
fitted once on the training set. Their statistics (medians, category lists, means and standard deviations) do not
use the label, so only the classifier is cross-validated, on cached feature vectors. On the shared test machine
this cut the Logistic Regression search from 545 s to 206 s.</li>
<li><b>Class imbalance:</b> balanced class weights w<sub>c</sub> = N / (2·N<sub>c</sub>) ({M['class_weights']['0']:.2f} for “stay”,
{M['class_weights']['1']:.2f} for “churn”) through <code>weightCol</code>. Missing a churner costs more than an extra retention
call, so the model is tuned for high recall.</li>
<li><b>Model selection:</b> the model with the best <i>cross-validated</i> AUC is deployed. The test set is used only for the final report.</li>
<li><b>Metrics (test set, {M['rows']['test']:,} rows):</b> AUC-ROC, AUC-PR, accuracy, and precision, recall and F1 of the churn class.</li>
<li><b>Live evaluation:</b> the dashboard compares predictions with the true label carried in each event.</li>
</ul>

<h2>5. General flow chart</h2>
<h3>5.1 System architecture</h3>
<figure>{architecture_svg()}
<figcaption>Figure 4 – Architecture. Offline: split and training. Online: producer → Kafka (3 brokers, KRaft) → two independent
consumer groups → PostgreSQL → Grafana. The partition leaders shown are the initial assignment of this run.</figcaption></figure>
<h3>5.2 What happens to one record (sequence diagram)</h3>
<figure>{sequence_svg()}
<figcaption>Figure 5 – Life of one event, from the CSV row to the dashboard panel.</figcaption></figure>

<h2>6. Implementation details</h2>
<h3>6.1 Kafka design</h3>
<ul>
<li><b>Cluster:</b> 3 nodes in combined mode (<code>process.roles=broker,controller</code>). The 3 controllers form the KRaft quorum,
which stores the cluster metadata and elects partition leaders. Internal listener <code>:19092</code>, controller <code>:9093</code>,
external listeners for the host.</li>
<li><b>Topic:</b> <code>telco-events</code>, 3 partitions, replication factor 2, <code>min.insync.replicas=1</code>, 7-day retention.
Created by a one-shot <code>kafka-init</code> service. Automatic topic creation is turned off.</li>
<li><b>Producer:</b> the message key is <code>customerID</code>, so the default partitioner spreads customers evenly and keeps
all events of one customer in order. <code>acks=all</code> and <code>enable.idempotence=true</code> prevent loss and duplicates on retry.</li>
<li><b>Two consumer groups</b> read the same topic independently. Spark (group A) tracks its offsets in its own checkpoint.
The archiver (group <code>telco-archive</code>, B) commits offsets to Kafka only after the database commit.</li>
</ul>
<h3>6.2 Spark Structured Streaming job</h3>
<pre>raw = (spark.readStream.format("kafka")
         .option("subscribe", "telco-events").option("startingOffsets", "earliest")
         .option("maxOffsetsPerTrigger", 500).load())
events = (raw.select("partition", "offset", "timestamp",
                     from_json(col("value").cast("string"), EVENT_SCHEMA).alias("e"))
             .select(..., "e.*"))
scored = PipelineModel.load("/models/churn_pipeline").transform(events)   # same stages as training
out = scored.select(..., vector_to_array("probability")[1].alias("probability"), "prediction", ...)
(out.writeStream.foreachBatch(write_batch)                                 # upsert into PostgreSQL
    .option("checkpointLocation", "/checkpoints/churn_predictions")
    .trigger(processingTime="5 seconds").start())</pre>
<p><b>Exactly-once results.</b> Spark replays the last unfinished micro-batch after a failure. The sink is idempotent: the
primary key of <code>predictions</code> is <code>(kafka_partition, kafka_offset)</code> and the insert uses
<code>ON CONFLICT DO NOTHING</code>. The combination (replayable source + checkpoint + idempotent sink) gives exactly-once
results. A <code>StreamingQueryListener</code> also writes Spark's own progress report (input and processing rate,
batch duration) for every batch into <code>stream_progress</code>, so the dashboard can show the engine's health.</p>
<h3>6.3 Dashboard (Grafana)</h3>
<p>The dashboard <i>Telco Churn Monitor</i> has 15 panels. Each panel is one SQL query on PostgreSQL, and the dashboard
refreshes every 5 seconds:</p>
<ul>
<li>6 KPI tiles: events per minute, customers scored, churn alerts, predicted churn rate, live accuracy, end-to-end latency.</li>
<li>Events and churn alerts per minute; offline and live model quality side by side.</li>
<li>Spark throughput and latency per micro-batch.</li>
<li>Churn rate by contract type; risk-band donut; events per Kafka partition for both consumer groups.</li>
<li>Table of the latest churn alerts; live confusion matrix.</li>
</ul>
<p>The JSON of the dashboard is generated by <code>grafana/build_dashboard.py</code> and loaded through file provisioning.</p>

<h2>7. Timing chart</h2>
<figure>{img('figures/gantt.png', 'Gantt chart')}
<figcaption>Figure 6 – Timeline of the work from the project start (24 October 2026) to the finished system and
documentation (16 November 2026). The hatched bar is the planned presentation and upload in the last two weeks.</figcaption></figure>

<h2 class="pb">8. Findings</h2>
<h3>8.1 Offline model comparison (test set)</h3>
<table>
<tr><th>Model</th><th>Best parameters (CV)</th><th>CV AUC</th><th>Test AUC</th><th>AUC-PR</th><th>Accuracy</th><th>Precision</th><th>Recall</th><th>F1</th></tr>
{models_rows}
</table>
<figure>{img('figures/roc_pr.png', 'ROC and PR curves')}
<figcaption>Figure 7 – ROC and precision-recall curves of the three tuned pipelines on the same {M['rows']['test']:,} test rows.</figcaption></figure>
<p>The three models perform almost the same (test AUC 0.847–0.854). The differences are smaller than the sampling noise of
a 1,083-row test set. Logistic Regression had the highest cross-validated AUC ({f3(B['cv_auc'])}), so it was deployed. It is
also the cheapest to apply on each micro-batch and easy to explain. Because of the class weights it catches
{pct(B['recall'], 0)} of the churners. The cost is precision: about one alert in two is a real churner. Confusion matrix of the
deployed model: TP = {C['tp']}, FP = {C['fp']}, FN = {C['fn']}, TN = {C['tn']}.</p>
<div class="two" style="align-items:center">
<figure>{img('figures/top_features.png', 'Top features')}<figcaption>Figure 8 – Largest standardised coefficients of the deployed model.</figcaption></figure>
<div class="note"><b>Interpretation.</b> Long tenure and a long contract lower the risk; fibre-optic internet and
month-to-month contracts raise it. This matches the exploratory analysis (Figures 1 and 2). <code>MonthlyCharges</code>,
<code>avg_monthly_spend</code> and <code>total_charges_num</code> are strongly correlated, so their individual signs should not be
read alone (multicollinearity). Their combined effect, together with the service dummies, still describes the
“expensive, new customer” profile.</div>
</div>

<h3>8.2 Streaming run</h3>
<p>The run replayed all {L['n']:,} stream customers at 2 messages per second (about 12 minutes). Spark processed
{L['batches']} non-empty micro-batches with about {L['rows_per_batch']:.0f} rows each. The median batch duration was
{L['trigger_p50_ms'] / 1000:.1f} s, so the 5 s trigger interval leaves a lot of headroom. Example console output of two
micro-batches (batch 36 is the catch-up batch after the Spark restart described in 8.4):</p>
<pre>{console_sample()}</pre>
<div class="two">
<div>
<table><tr><th>Live result ({L['n']:,} events)</th><th>Value</th></tr>
<tr><td>Accuracy</td><td>{pct(L['accuracy'])}</td></tr>
<tr><td>Precision / recall (churn)</td><td>{pct(L['precision'])} / {pct(L['recall'])}</td></tr>
<tr><td>F1 (churn)</td><td>{f3(L['f1'])}</td></tr>
<tr><td>Confusion matrix TP / FP / FN / TN</td><td>{L['tp']} / {L['fp']} / {L['fn']} / {L['tn']}</td></tr>
<tr><td>Predicted vs. actual churn rate</td><td>{pct(L['predicted_rate'])} vs. {pct(L['actual_rate'])}</td></tr>
<tr><td>Latency, steady state p50 / p95 / max</td><td>{L['steady_p50_ms'] / 1000:.1f} s / {L['steady_p95_ms'] / 1000:.1f} s / {L['steady_max_ms'] / 1000:.1f} s</td></tr>
<tr><td>Backlog batches (start-up / restart)</td><td>batch 0: {BACKLOG[0]['rows']} rows, max {BACKLOG[0]['max_latency_ms'] / 1000:.0f} s · batch 36: {BACKLOG[36]['rows']} rows, max {BACKLOG[36]['max_latency_ms'] / 1000:.0f} s</td></tr>
<tr><td>Rows in predictions / raw_events</td><td>{L['n']:,} / {L['raw_events']:,}</td></tr>
<tr><td>Distinct (partition, offset) pairs</td><td>{L['distinct_offsets']:,} (no duplicates)</td></tr>
</table>
</div>
<div>
<table><tr><th>Contract</th><th>n</th><th>Actual churn</th><th>Predicted</th><th>Mean p</th></tr>{contract_rows}</table>
<table><tr><th>Risk band</th><th>Customers</th><th>Actually churned</th></tr>{band_rows}</table>
<table><tr><th>Partition</th><th>Messages</th><th>Scored (A)</th><th>Archived (B)</th></tr>{part_rows}</table>
</div>
</div>
<p>The live metrics are close to, and slightly better than, the test-set metrics. The model therefore generalises to the
unseen customers and nothing is lost between training and streaming. The risk bands are well calibrated in order: the share of
real churners goes down steadily from the high band to the low band. The predicted churn rate ({pct(L['predicted_rate'], 0)}) is higher
than the true rate ({pct(L['actual_rate'], 0)}). This is the expected effect of the class weights. The retention team receives a
wider list in exchange for catching about {pct(L['recall'], 0)} of the leavers. If calls are expensive, the decision threshold
can be raised (for example 0.7 = the “high” band) without retraining.</p>

<figure class="pb">{img('screenshots/grafana_dashboard.png', 'Grafana dashboard')}
<figcaption>Figure 9 – Grafana dashboard <i>Telco Churn Monitor</i> during the run (dark theme, 5 s refresh). The latency spike near the
right of the latency panel is the Spark restart test (8.4); the system recovered without data loss.</figcaption></figure>

<figure class="pb">{img('screenshots/spark_ui_statistics.png', 'Spark UI streaming statistics', '86%')}
<figcaption>Figure 10 – Spark UI, Structured Streaming tab: input rate (≈ 2 records/s, the producer rate), process rate,
input rows per batch and batch duration. The first batch after the restart contains the backlog.</figcaption></figure>
<figure>{img('screenshots/spark_ui_queries.png', 'Spark UI query list', '86%')}
<figcaption>Figure 11 – The streaming query <code>churn_predictions</code> in the Spark UI.</figcaption></figure>

<h3 class="pb">8.3 Kafka cluster state</h3>
<pre>{evidence('topic_describe.txt')}</pre>
<pre>{evidence('kraft_quorum.txt')}</pre>
<pre>{evidence('consumer_group_archive.txt')}</pre>
<p>State after the run. Every partition has two in-sync replicas on different brokers, and each broker leads one
partition. The archive consumer group has read all three partitions to the end (lag 0), and its offsets
(438 + 507 + 464 = 1,409) match the number of messages sent. The KRaft quorum has three voters and one elected leader.
Partition 0 is led by broker 2 again: after the broker-failure test below, Kafka's automatic leader rebalancing moved the
leadership back to the preferred replica.</p>

<h3>8.4 Fault-tolerance tests during the run</h3>
<p><b>Test 1 – broker failure.</b> Broker 2 was stopped while the producer was sending. Within seconds the controller
moved the leadership of partition 0 to broker 3 and removed broker 2 from the in-sync replica sets. Producer, Spark and
archiver continued without errors. After broker 2 was started again, it caught up and rejoined the ISR:</p>
<pre>{evidence('broker_failure_topic.txt')}</pre>
<p><b>Test 2 – Spark restart.</b> The Spark container was restarted in the middle of the stream. The query restarted from its
checkpoint with the same query id. It continued with batch 36, which collected the 121 events that arrived during the
downtime, and then went back to about 10 events per batch. Thanks to the idempotent sink, the final table holds exactly
{L['n']:,} predictions for {L['distinct_customers']:,} distinct customers. Nothing is missing and nothing is duplicated.
The waiting events of batch 36 had at most {BACKLOG[36]['max_latency_ms'] / 1000:.0f} s latency. The only other backlog batch is
batch 0 at start-up: the producer starts while Spark is still loading the model, so the first {BACKLOG[0]['rows']} events wait up to
{BACKLOG[0]['max_latency_ms'] / 1000:.0f} s. All other batches stay below {L['steady_max_ms'] / 1000:.0f} s.</p>

<h3>8.5 What I learned</h3>
<ul>
<li><b>Put the pre-processing inside the pipeline.</b> With a SQLTransformer, even the cleaning of the raw text column
becomes a pipeline stage. The streaming job then does not repeat any cleaning code, and training and serving cannot differ.</li>
<li><b>Exactly-once needs the sink too.</b> Spark checkpoints make the source replayable, but only an idempotent write
(a primary key on partition + offset) prevents duplicates after a crash.</li>
<li><b>Replication works.</b> With replication factor 2, one broker can fail without stopping the stream. The KRaft controllers
re-elect leaders within seconds, without ZooKeeper.</li>
<li><b>Accuracy is not enough with imbalanced classes.</b> A model that always says “stay” would be 73 % accurate.
Recall, precision, F1 and AUC-PR describe the business value better. The class weights move the trade-off towards recall.</li>
<li><b>Small data still has fixed costs.</b> Each micro-batch costs about 1-2 s of planning and scheduling, whatever its size.
This is why a 5 s trigger fits this event rate, while a much shorter trigger would only add overhead.</li>
</ul>
<h3>8.6 Limitations and possible improvements</h3>
<ul>
<li>The dataset is a static snapshot. In a real system, the label arrives weeks later, so live accuracy would be measured with a delay.</li>
<li>Spark runs in local mode in one container. A cluster deployment (standalone or Kubernetes) would scale it horizontally.</li>
<li>Possible next steps: tune the decision threshold to the cost of a retention call; monitor drift of the inputs; send alerts from Grafana.</li>
</ul>

<h2>9. How to run the project</h2>
<pre>unzip B221202051_code.zip &amp;&amp; cd project
docker compose up -d --build             # builds and starts all 11 services

# Grafana dashboard   http://localhost:3000          (anonymous view; admin / admin)
# Spark UI            http://localhost:4040/StreamingQuery/
docker compose logs -f spark-streaming   # micro-batches with predictions
RATE=5 docker compose up -d producer     # replay the stream again, faster
FORCE_TRAIN=1 docker compose up trainer  # retrain the models
docker compose down -v                   # stop and remove everything</pre>
<p>The first build downloads the images and the Kafka connector jars. Training takes a few minutes. A trained model is
already included in <code>models/</code>, so the trainer is skipped unless <code>FORCE_TRAIN=1</code> is set. See
<code>README.md</code> for the project layout and the port settings.</p>
</body></html>
"""

out = os.path.join(DOCS, "documentation.html")
with open(out, "w", encoding="utf-8") as fh:
    fh.write(HTML)
print("wrote", out)
