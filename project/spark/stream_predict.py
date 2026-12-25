"""Spark Structured Streaming tüketicisi (tüketici grubu A).

  Kafka topic "telco-events"  --readStream-->  JSON içeriğini sütunlara ayır
      --> kaydedilmiş MLlib pipeline'ı (eğitimdekiyle aynı ön işleme) --> tahminler
      --> foreachBatch: PostgreSQL'e yaz + batch'ten bir örnek yazdır

Yazma işlemi idempotent'tir: birincil anahtar (kafka_partition, kafka_offset) ve
ON CONFLICT DO NOTHING sayesinde, bir çökmeden sonra yeniden çalışan mikro-batch
(Spark son tamamlanmamış batch'i checkpoint'ten tekrar çalıştırır) yinelenen
satır oluşturmaz; bu da uçtan uca exactly-once sonuç verir.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import Json, execute_values
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common import EVENT_SCHEMA, spark_session

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka1:19092,kafka2:19092,kafka3:19092")
TOPIC = os.environ.get("KAFKA_TOPIC", "telco-events")
MODEL_DIR = os.environ.get("MODEL_DIR", "/models")
MODEL_PATH = os.path.join(MODEL_DIR, "churn_pipeline")
CHECKPOINT = os.environ.get("CHECKPOINT", "/checkpoints/churn_predictions")
TRIGGER = os.environ.get("TRIGGER", "5 seconds")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "500")
PG = dict(host=os.environ.get("PG_HOST", "postgres"), dbname=os.environ.get("PG_DB", "analytics"),
          user=os.environ.get("PG_USER", "spark"), password=os.environ.get("PG_PASSWORD", "spark"))
HIGH_RISK = float(os.environ.get("HIGH_RISK_THRESHOLD", "0.70"))

OUT_COLS = ["kafka_partition", "kafka_offset", "kafka_ts", "event_id", "event_time",
            "customer_id", "gender", "senior_citizen", "tenure", "contract", "internet_service",
            "payment_method", "monthly_charges", "total_charges", "num_services",
            "probability", "prediction", "churn_actual", "risk_band"]

# Tahminleri yazan SQL. Aynı (partition, offset) tekrar gelirse ikinci kez yazılmaz.
# ======================================================================
# >>> TAHMİN HANGİ SQL İLE YAZILIYOR?
# >>> INSERT predictions ... ON CONFLICT DO NOTHING.
# ======================================================================
INSERT_PRED = f"""
INSERT INTO predictions (batch_id, processed_at, latency_ms, {', '.join(OUT_COLS)})
VALUES %s
ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""


def pg_connect():
    for attempt in range(30):
        try:
            return psycopg2.connect(**PG)
        except psycopg2.OperationalError as exc:
            print(f"[stream] waiting for PostgreSQL ({attempt + 1}): {exc}", flush=True)
            time.sleep(2)
    raise SystemExit("PostgreSQL not reachable")


def publish_model_metrics():
    """Çevrimdışı test metriklerini PostgreSQL'e kopyalar; dashboard bunları gösterir."""
    with open(os.path.join(MODEL_DIR, "metrics.json")) as fh:
        summary = json.load(fh)
    rows = [(name, name == summary["best_model"], m["auc"], m["pr_auc"], m["accuracy"], m["precision"],
             m["recall"], m["f1"], m["f1_weighted"], m["cv_auc"], Json(m["params"]),
             Json(m["confusion"]), summary["trained_at"])
            for name, m in summary["models"].items()]
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE model_metrics")
        execute_values(cur, """INSERT INTO model_metrics (model, is_best, auc, pr_auc, accuracy, precision,
                       recall, f1, f1_weighted, cv_auc, params, confusion, trained_at) VALUES %s""", rows)
    return summary["best_model"]


# ======================================================================
# >>> SPARK'IN HIZ BİLGİSİ NEREDE KAYDEDİLİYOR?
# >>> Listener, stream_progress tablosuna yazar.
# ======================================================================
class ProgressToPostgres(StreamingQueryListener):
    """Spark'ın kendi ilerleme raporunu (giriş hızı, işleme hızı, süreler) batch bazında saklar."""

    def __init__(self):
        self.conn = pg_connect()
        self.conn.autocommit = True

    def onQueryStarted(self, event):
        print(f"[stream] query started: id={event.id} name={event.name}", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        if p.numInputRows == 0:
            return
        d = p.durationMs
        try:
            with self.conn.cursor() as cur:
                cur.execute("""INSERT INTO stream_progress (batch_id, ts, num_input_rows, input_rows_per_sec,
                               processed_rows_per_sec, trigger_ms, add_batch_ms, query_planning_ms)
                               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                               ON CONFLICT (batch_id) DO UPDATE SET ts = EXCLUDED.ts""",
                            (p.batchId, p.timestamp, p.numInputRows, p.inputRowsPerSecond,
                             p.processedRowsPerSecond, d.get("triggerExecution"), d.get("addBatch"),
                             d.get("queryPlanning")))
        except Exception as exc:  # izleme hiçbir zaman akışı durdurmamalı
            print(f"[stream] progress write failed: {exc}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[stream] query terminated: {event.exception}", flush=True)


# ======================================================================
# >>> SONUÇLAR VERİTABANINA NEREDE YAZILIYOR?
# >>> write_batch: her batch predictions tablosuna yazılır.
# ======================================================================
def write_batch(batch_df, batch_id):
    batch_df.persist()
    rows = batch_df.select(*OUT_COLS).collect()
    if not rows:
        batch_df.unpersist()
        return

    print("-" * 70, flush=True)
    print(f"Batch: {batch_id}   ({len(rows)} records)", flush=True)
    print("-" * 70, flush=True)
    batch_df.select(F.col("customer_id").alias("customerID"), "tenure", "contract",
                    F.round("probability", 2).alias("probability"), "prediction",
                    F.col("churn_actual").alias("actual")).show(5, truncate=False)

    now = datetime.now(timezone.utc)
    values = []
    # Batch içindeki her tahmin satırını veritabanı kaydına çevir.
    for r in rows:
        ev = r["event_time"]
        ev = ev.replace(tzinfo=timezone.utc) if ev is not None and ev.tzinfo is None else ev
        # Gecikme = işleme zamanı - olayın üretildiği zaman (milisaniye).
        latency = (now - ev).total_seconds() * 1000.0 if ev is not None else None
        rec = r.asDict()
        for k in ("kafka_ts", "event_time"):
            if rec[k] is not None and rec[k].tzinfo is None:
                rec[k] = rec[k].replace(tzinfo=timezone.utc)
        values.append((batch_id, now, latency, *[rec[c] for c in OUT_COLS]))

    # Tüm satırları tek seferde predictions tablosuna yaz.
    with pg_connect() as conn, conn.cursor() as cur:
        execute_values(cur, INSERT_PRED, values, page_size=500)
    conn.close()
    batch_df.unpersist()


def main() -> int:
    while not os.path.exists(os.path.join(MODEL_PATH, "metadata")):
        print(f"[stream] waiting for model at {MODEL_PATH}", flush=True)
        time.sleep(5)

    spark = spark_session("churn-streaming", ui=True)
    best = publish_model_metrics()
    # Eğitimde kaydedilen modeli (ön işleme + sınıflandırıcı) yükle.
    # ======================================================================
    # >>> MODEL NEREDE YÜKLENİYOR?
    # >>> Kaydedilen model okunur.
    # ======================================================================
    model = PipelineModel.load(MODEL_PATH)
    print(f"[stream] loaded {best} pipeline ({len(model.stages)} stages) from {MODEL_PATH}", flush=True)
    spark.streams.addListener(ProgressToPostgres())

    # Kafka'dan canlı veri oku (streaming kaynağı).
    # ======================================================================
    # >>> SPARK KAFKA'DAN NEREDE OKUYOR?
    # >>> readStream: akışın girişi.
    # ======================================================================
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC)
           # earliest: topic'in başından başla.
           .option("startingOffsets", "earliest")
           # Her batch'te en fazla bu kadar mesaj al.
           .option("maxOffsetsPerTrigger", MAX_OFFSETS)
           .option("failOnDataLoss", "false")
           .load())

    # Mesajın JSON içeriğini sütunlara ayır; partition ve offset bilgisini de sakla.
    # Kafka meta verisi izlenebilirlik için tutulur.
    # ======================================================================
    # >>> JSON NEREDE SÜTUNLARA AYRILIYOR?
    # >>> from_json.
    # ======================================================================
    events = (raw.select(F.col("partition").alias("kafka_partition"),
                         F.col("offset").alias("kafka_offset"),
                         F.col("timestamp").alias("kafka_ts"),
                         F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
              .select("kafka_partition", "kafka_offset", "kafka_ts", "e.*")
              .withColumn("event_time", F.expr("try_cast(event_time AS TIMESTAMP)"))
              .filter(F.col("customerID").isNotNull()))

    # TAHMİN: model her olay için iptal olasılığını ve sınıfını hesaplar.
    # ======================================================================
    # >>> TAHMİN NEREDE YAPILIYOR?
    # >>> model.transform: olasılık ve sınıf üretir.
    # ======================================================================
    scored = model.transform(events)

    # Veritabanına yazılacak sütunları seç.
    out = scored.select(
        "kafka_partition", "kafka_offset", "kafka_ts", "event_id", "event_time",
        F.col("customerID").alias("customer_id"), "gender",
        F.col("SeniorCitizen").alias("senior_citizen"), "tenure",
        F.col("Contract").alias("contract"), F.col("InternetService").alias("internet_service"),
        F.col("PaymentMethod").alias("payment_method"), F.col("MonthlyCharges").alias("monthly_charges"),
        F.col("total_charges_num").alias("total_charges"), "num_services",
        # probability: iptal olasılığı (0-1). prediction: 1 = iptal eder, 0 = kalır.
        vector_to_array("probability")[1].alias("probability"),
        F.col("prediction").cast("int").alias("prediction"),
        # Gerçek sonuç: yalnızca tahmini kontrol etmek için saklanır, modele girmez.
        F.when(F.col("churn_label") == "Yes", 1).when(F.col("churn_label") == "No", 0).alias("churn_actual"),
    # Risk grubu: HIGH_RISK ve üzeri yüksek, 0,40 ve üzeri orta, altı düşük.
    # ======================================================================
    # >>> RİSK GRUBU NEREDE BELİRLENİYOR?
    # >>> 0,70 ve üzeri yüksek, 0,40 ve üzeri orta, altı düşük.
    # ======================================================================
    ).withColumn("risk_band", F.when(F.col("probability") >= HIGH_RISK, "high")
                               .when(F.col("probability") >= 0.4, "medium").otherwise("low"))

    # Akışı başlat.
    # ======================================================================
    # >>> AKIŞ NEREDE BAŞLATILIYOR?
    # >>> writeStream: foreachBatch, checkpoint, trigger, start.
    # ======================================================================
    query = (out.writeStream.queryName("churn_predictions")
             # Her mikro-batch write_batch fonksiyonuna gönderilir (PostgreSQL'e yazar).
             .foreachBatch(write_batch)
             # Checkpoint: Spark kaldığı yeri saklar, yeniden başlayınca oradan devam eder.
             .option("checkpointLocation", CHECKPOINT)
             # İşleme aralığı (varsayılan 5 saniye).
             .trigger(processingTime=TRIGGER)
             .start())
    print(f"[stream] reading topic {TOPIC} from {BOOTSTRAP}; trigger every {TRIGGER}; "
          f"Spark UI on :4040", flush=True)
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
