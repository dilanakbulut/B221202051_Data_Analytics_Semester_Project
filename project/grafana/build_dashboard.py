"""grafana/dashboards/churn-monitor.json dosyasını üretir (çalıştırma: python grafana/build_dashboard.py).

Dashboard'u kod olarak yazmak, 15 panel sorgusunu okunabilir ve incelenebilir tutar.
Grafana, üretilen JSON dosyasını başlangıçta file provisioning ile yükler.
"""
import json
import os

DS = {"type": "grafana-postgresql-datasource", "uid": "analytics-pg"}
_id = 0


def target(sql, fmt="table", ref="A"):
    return {"refId": ref, "datasource": DS, "rawQuery": True, "editorMode": "code",
            "format": fmt, "rawSql": sql.strip()}


def panel(kind, title, grid, targets, description="", options=None, defaults=None, overrides=None,
          transformations=None):
    global _id
    _id += 1
    return {
        "id": _id, "type": kind, "title": title, "description": description, "datasource": DS,
        "gridPos": dict(zip("xywh", grid)), "targets": targets,
        "options": options or {}, "transformations": transformations or [],
        "fieldConfig": {"defaults": defaults or {}, "overrides": overrides or []},
    }


def stat(title, grid, sql, unit="none", decimals=None, color="blue", thresholds=None, desc=""):
    defaults = {"unit": unit, "color": {"mode": "thresholds"},
                "thresholds": {"mode": "absolute", "steps": thresholds or [{"color": color, "value": None}]}}
    if decimals is not None:
        defaults["decimals"] = decimals
    return panel("stat", title, grid, [target(sql)], desc,
                 options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                          "colorMode": "background", "graphMode": "none", "textMode": "value",
                          "justifyMode": "center", "orientation": "auto", "wideLayout": True},
                 defaults=defaults)


def series_defaults(unit="none", draw="line", fill=15):
    return {"unit": unit, "color": {"mode": "palette-classic"},
            "custom": {"drawStyle": draw, "lineWidth": 2, "fillOpacity": fill, "pointSize": 4,
                       "showPoints": "auto", "spanNulls": True, "axisPlacement": "auto",
                       "barAlignment": 0, "gradientMode": "none", "lineInterpolation": "smooth"}}


def color_override(name, color):
    return {"matcher": {"id": "byName", "options": name},
            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}


TF = "$__timeFilter(event_time)"

panels = [
    # ---------------------------------------------------------------- satır 1: KPI'lar
    # Üst satırdaki sayaçlar. Her biri predictions tablosuna bir SQL sorgusu atar.
    # ======================================================================
    # >>> ÜSTTEKİ SAYAÇLAR NEREDE?
    # >>> Her sayaç predictions tablosuna bir SQL sorgusu.
    # ======================================================================
    stat("Events / min", (0, 0, 4, 4),
         "SELECT count(*) AS value FROM predictions WHERE event_time > now() - interval '1 minute'",
         color="blue", desc="Events scored by Spark during the last 60 seconds."),
    # İşlenen toplam müşteri sayısı.
    stat("Customers scored", (4, 0, 4, 4), f"SELECT count(*) AS value FROM predictions WHERE {TF}",
         color="purple", desc="Total events in the selected time range."),
    # Modelin 'iptal eder' dediği müşteri sayısı.
    stat("Churn alerts", (8, 0, 4, 4),
         f"SELECT coalesce(sum(prediction), 0) AS value FROM predictions WHERE {TF}",
         color="red", desc="Customers the model predicts will leave (prediction = 1)."),
    stat("Predicted churn rate", (12, 0, 4, 4),
         f"SELECT avg(prediction) AS value FROM predictions WHERE {TF}", unit="percentunit", decimals=1,
         color="orange"),
    # Canlı doğruluk: tahmin ile gerçek sonuç aynıysa doğru sayılır.
    stat("Live accuracy", (16, 0, 4, 4),
         f"SELECT avg(CASE WHEN prediction = churn_actual THEN 1.0 ELSE 0.0 END) AS value "
         f"FROM predictions WHERE {TF} AND churn_actual IS NOT NULL", unit="percentunit", decimals=1,
         thresholds=[{"color": "red", "value": None}, {"color": "orange", "value": 0.65},
                     {"color": "green", "value": 0.75}],
         desc="Prediction vs. the true label carried in the event (label is NOT a model input)."),
    # Gecikme: olayın üretilmesinden tahminin yazılmasına kadar geçen süre.
    stat("End-to-end latency", (20, 0, 4, 4),
         "SELECT avg(latency_ms) AS value FROM predictions WHERE processed_at > now() - interval '1 minute'",
         unit="ms", decimals=0,
         thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 8000},
                     {"color": "red", "value": 15000}],
         desc="Average time from event creation in the producer to the row being written by Spark "
              "(last minute). Bounded by the 5 s trigger interval."),

    # ---------------------------------------------------------------- satır 2
    panel("timeseries", "Events and churn alerts per minute", (0, 4, 16, 8),
          [target(f"""SELECT $__timeGroupAlias(event_time, '1m'), count(*) AS "events",
                     sum(prediction) AS "churn alerts"
                     FROM predictions WHERE {TF} GROUP BY 1 ORDER BY 1""", fmt="time_series")],
          options={"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi", "sort": "none"}},
          defaults=series_defaults(draw="bars", fill=70),
          overrides=[color_override("events", "#5794F2"),
                     {"matcher": {"id": "byName", "options": "churn alerts"},
                      "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "#F2495C"}},
                                     {"id": "custom.drawStyle", "value": "line"},
                                     {"id": "custom.fillOpacity", "value": 10},
                                     {"id": "custom.lineWidth", "value": 3},
                                     {"id": "custom.showPoints", "value": "always"}]}]),
    # Tablo: modelin test sonuçlarını canlı akıştaki sonuçlarla yan yana gösterir.
    # TP = doğru uyarı, FP = yanlış uyarı, FN = kaçırılan iptal.
    # ======================================================================
    # >>> TEST VE CANLI SONUÇ KARŞILAŞTIRMASI NEREDE?
    # >>> Model quality tablosu.
    # ======================================================================
    panel("table", "Model quality: offline test set vs. live stream", (16, 4, 8, 8),
          [target(f"""
WITH live AS (
  SELECT count(*) FILTER (WHERE prediction = 1 AND churn_actual = 1)::float AS tp,
         count(*) FILTER (WHERE prediction = 1 AND churn_actual = 0)::float AS fp,
         count(*) FILTER (WHERE prediction = 0 AND churn_actual = 1)::float AS fn,
         count(*) FILTER (WHERE prediction = churn_actual)::float AS ok,
         count(*)::float AS n
  FROM predictions WHERE {TF} AND churn_actual IS NOT NULL),
best AS (SELECT * FROM model_metrics WHERE is_best)
SELECT 'Accuracy' AS "metric", best.accuracy AS "offline (test)", live.ok / nullif(live.n, 0) AS "live" FROM best, live
UNION ALL SELECT 'Precision (churn)', best.precision, live.tp / nullif(live.tp + live.fp, 0) FROM best, live
UNION ALL SELECT 'Recall (churn)', best.recall, live.tp / nullif(live.tp + live.fn, 0) FROM best, live
UNION ALL SELECT 'F1 (churn)', best.f1, 2 * live.tp / nullif(2 * live.tp + live.fp + live.fn, 0) FROM best, live
UNION ALL SELECT 'AUC-ROC', best.auc, NULL FROM best, live
""")],
          description="Offline = held-out test set of the history data. Live = all streamed events so far.",
          options={"showHeader": True, "cellHeight": "md"},
          defaults={"unit": "percentunit", "decimals": 1, "custom": {"align": "auto"}},
          overrides=[{"matcher": {"id": "byName", "options": "metric"},
                      "properties": [{"id": "unit", "value": "string"}]},
                     {"matcher": {"id": "byName", "options": "live"},
                      "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                     {"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}}]}]),

    # ---------------------------------------------------------------- satır 3
    panel("timeseries", "Spark throughput (rows / s per micro-batch)", (0, 12, 12, 7),
          [target("""SELECT ts AS "time", input_rows_per_sec AS "input rate",
                     processed_rows_per_sec AS "processing rate"
                     FROM stream_progress WHERE $__timeFilter(ts) ORDER BY 1""", fmt="time_series")],
          description="From Spark's StreamingQueryProgress, stored by a StreamingQueryListener. "
                      "Log scale: catch-up batches after a restart are much faster than steady state.",
          options={"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi", "sort": "none"}},
          defaults={**series_defaults(), "custom": {**series_defaults()["custom"],
                    "scaleDistribution": {"type": "log", "log": 10}}},
          overrides=[color_override("input rate", "#8AB8FF"), color_override("processing rate", "#73BF69")]),
    panel("timeseries", "Latency per micro-batch", (12, 12, 12, 7),
          [target("""SELECT processed_at AS "time", avg(latency_ms) AS "avg event latency",
                     max(latency_ms) AS "max event latency"
                     FROM predictions WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY 1""",
                  fmt="time_series", ref="A"),
           target("""SELECT ts AS "time", trigger_ms AS "batch duration"
                     FROM stream_progress WHERE $__timeFilter(ts) ORDER BY 1""", fmt="time_series", ref="B")],
          options={"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi", "sort": "none"}},
          defaults=series_defaults(unit="ms", fill=5),
          overrides=[color_override("avg event latency", "#FADE2A"),
                     color_override("max event latency", "#FF9830"),
                     color_override("batch duration", "#B877D9")]),

    # ---------------------------------------------------------------- satır 4
    panel("barchart", "Churn rate by contract type (predicted vs. actual)", (0, 19, 8, 8),
          [target(f"""SELECT contract, avg(prediction) AS "predicted", avg(churn_actual) AS "actual"
                     FROM predictions WHERE {TF} GROUP BY contract ORDER BY contract""")],
          options={"xField": "contract", "orientation": "vertical", "showValue": "auto",
                   "groupWidth": 0.7, "barWidth": 0.9, "stacking": "none",
                   "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi", "sort": "none"}},
          defaults={"unit": "percentunit", "decimals": 0, "min": 0, "color": {"mode": "palette-classic"},
                    "custom": {"fillOpacity": 85, "lineWidth": 0}},
          overrides=[color_override("predicted", "#FF9830"), color_override("actual", "#5794F2")]),
    panel("piechart", "Customers by risk band", (8, 19, 8, 8),
          [target(f"""SELECT count(*) FILTER (WHERE risk_band = 'high')   AS "high (p >= 0.7)",
                            count(*) FILTER (WHERE risk_band = 'medium') AS "medium (0.4-0.7)",
                            count(*) FILTER (WHERE risk_band = 'low')    AS "low (p < 0.4)"
                     FROM predictions WHERE {TF}""")],
          options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                   "pieType": "donut", "displayLabels": ["percent"],
                   "legend": {"displayMode": "table", "placement": "right", "showLegend": True,
                              "values": ["value"]},
                   "tooltip": {"mode": "single", "sort": "none"}},
          defaults={"color": {"mode": "palette-classic"}},
          overrides=[color_override("high (p >= 0.7)", "#F2495C"),
                     color_override("medium (0.4-0.7)", "#FF9830"),
                     color_override("low (p < 0.4)", "#73BF69")]),
    panel("barchart", "Events per Kafka partition (both consumer groups)", (16, 19, 8, 8),
          [target(f"""SELECT 'P' || p.kafka_partition AS "partition",
                            p.n AS "Spark (group A)", coalesce(r.n, 0) AS "archive (group B)"
                     FROM (SELECT kafka_partition, count(*) AS n FROM predictions WHERE {TF}
                           GROUP BY 1) p
                     LEFT JOIN (SELECT kafka_partition, count(*) AS n FROM raw_events
                                WHERE $__timeFilter(event_time) GROUP BY 1) r USING (kafka_partition)
                     ORDER BY 1""")],
          description="Messages are keyed by customerID, so the producer's partitioner spreads them over "
                      "the 3 partitions. Both consumer groups read every partition independently.",
          options={"xField": "partition", "orientation": "vertical", "showValue": "auto",
                   "groupWidth": 0.7, "barWidth": 0.9, "stacking": "none",
                   "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi", "sort": "none"}},
          defaults={"min": 0, "color": {"mode": "palette-classic"},
                    "custom": {"fillOpacity": 85, "lineWidth": 0}},
          overrides=[color_override("Spark (group A)", "#5794F2"),
                     color_override("archive (group B)", "#B877D9")]),

    # ---------------------------------------------------------------- satır 5
    # Tablo: modelin 'iptal eder' dediği son 20 müşteri.
    # ======================================================================
    # >>> SON UYARILAR LİSTESİ NEREDE?
    # >>> Latest churn alerts tablosu.
    # ======================================================================
    panel("table", "Latest churn alerts", (0, 27, 15, 9),
          [target(f"""SELECT event_time AS "time", customer_id AS "customer", tenure AS "tenure",
                            contract, monthly_charges AS "monthly charge",
                            probability, CASE churn_actual WHEN 1 THEN 'churned' ELSE 'stayed' END AS "actual"
                     FROM predictions WHERE prediction = 1 AND {TF}
                     ORDER BY event_time DESC LIMIT 20""")],
          options={"showHeader": True, "cellHeight": "sm"},
          defaults={"custom": {"align": "auto"}},
          overrides=[{"matcher": {"id": "byName", "options": "probability"},
                      "properties": [{"id": "unit", "value": "percentunit"}, {"id": "decimals", "value": 1},
                                     {"id": "custom.cellOptions", "value": {"type": "color-background",
                                                                           "mode": "gradient"}},
                                     {"id": "color", "value": {"mode": "continuous-YlRd"}},
                                     {"id": "min", "value": 0.5}, {"id": "max", "value": 1}]},
                     {"matcher": {"id": "byName", "options": "monthly charge"},
                      "properties": [{"id": "unit", "value": "currencyUSD"}, {"id": "custom.width", "value": 120}]},
                     {"matcher": {"id": "byName", "options": "tenure"},
                      "properties": [{"id": "custom.width", "value": 70}]},
                     {"matcher": {"id": "byName", "options": "customer"},
                      "properties": [{"id": "custom.width", "value": 120}]},
                     {"matcher": {"id": "byName", "options": "actual"},
                      "properties": [{"id": "custom.width", "value": 80}]},
                     {"matcher": {"id": "byName", "options": "time"},
                      "properties": [{"id": "unit", "value": "time:HH:mm:ss"}, {"id": "custom.width", "value": 90}]}]),
    panel("table", "Live confusion matrix", (15, 27, 9, 9),
          [target(f"""SELECT 'actual: churned' AS " ",
                            count(*) FILTER (WHERE churn_actual = 1 AND prediction = 1) AS "predicted: churn",
                            count(*) FILTER (WHERE churn_actual = 1 AND prediction = 0) AS "predicted: stay"
                     FROM predictions WHERE {TF}
                     UNION ALL
                     SELECT 'actual: stayed',
                            count(*) FILTER (WHERE churn_actual = 0 AND prediction = 1),
                            count(*) FILTER (WHERE churn_actual = 0 AND prediction = 0)
                     FROM predictions WHERE {TF}""")],
          description="Rows = true label, columns = model prediction, over all streamed events.",
          options={"showHeader": True, "cellHeight": "lg"},
          defaults={"custom": {"align": "center"}}),
]

dashboard = {
    "uid": "churn-monitor",
    "title": "Telco Churn Monitor",
    "description": "Kafka -> Spark Structured Streaming -> MLlib -> PostgreSQL -> Grafana",
    "tags": ["kafka", "spark", "mllib", "churn"],
    "timezone": "browser",
    "editable": True,
    "graphTooltip": 1,
    # Dashboard 5 saniyede bir yenilenir ve son 15 dakikayı gösterir.
    # ======================================================================
    # >>> DASHBOARD NE SIKLIKLA YENİLENİYOR?
    # >>> 5 saniyede bir; son 15 dakikayı gösterir.
    # ======================================================================
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m"]},
    "schemaVersion": 39,
    "version": 1,
    "panels": panels,
}

out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards", "churn-monitor.json")
with open(out, "w", encoding="utf-8") as fh:
    json.dump(dashboard, fh, indent=2)
print(f"wrote {out} ({len(panels)} panels)")
