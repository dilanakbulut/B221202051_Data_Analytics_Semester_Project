"""Tüketici grubu B (arşiv): gelen her ham olayı PostgreSQL'e kaydeder.

Kendi tüketici grubunda ("telco-archive") çalışır; bu yüzden akışın tam bir
kopyasını Spark'tan bağımsız olarak alır. Offset'ler ancak satırlar veritabanına
yazıldıktan sonra bildirilir (at-least-once); birincil anahtar
(kafka_partition, kafka_offset) ve ON CONFLICT DO NOTHING, tekrar gelen mesajı
etkisiz kılar; böylece arşivde her olay tam olarak bir kez bulunur.
"""
import json
import logging
import os
import signal
import sys
import time

import psycopg2
from psycopg2.extras import Json, execute_values
from confluent_kafka import Consumer, KafkaError

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka1:19092,kafka2:19092,kafka3:19092")
TOPIC = os.environ.get("KAFKA_TOPIC", "telco-events")
GROUP = os.environ.get("GROUP_ID", "telco-archive")
PG_DSN = os.environ.get("PG_DSN", "host=postgres dbname=analytics user=spark password=spark")
BATCH = int(os.environ.get("BATCH_SIZE", "50"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [archiver] %(message)s")
log = logging.getLogger("archiver")
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)

# ======================================================================
# >>> HAM MESAJ HANGİ SQL İLE YAZILIYOR?
# >>> INSERT raw_events ... ON CONFLICT DO NOTHING.
# ======================================================================
INSERT_SQL = """
INSERT INTO raw_events (kafka_partition, kafka_offset, kafka_ts, customer_id, event_id, event_time, payload)
VALUES %s
ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""


def connect_db():
    for attempt in range(30):
        try:
            conn = psycopg2.connect(PG_DSN)
            conn.autocommit = False
            return conn
        except psycopg2.OperationalError as exc:
            log.info("waiting for PostgreSQL (%d): %s", attempt + 1, exc)
            time.sleep(2)
    raise SystemExit("PostgreSQL not reachable")


# Biriken mesajları veritabanına toplu yazar.
def flush(conn, consumer, rows):
    if not rows:
        return
    # ======================================================================
    # >>> VERİTABANINA NEREDE YAZILIYOR?
    # >>> Önce PostgreSQL'e yazılır ve commit edilir.
    # ======================================================================
    # 1) Önce PostgreSQL'e yaz ve kaydı tamamla (commit).
    with conn.cursor() as cur:
        execute_values(cur, INSERT_SQL, rows)
    conn.commit()
    # ======================================================================
    # >>> OFFSET NEREDE BİLDİRİLİYOR?
    # >>> Yazma bittikten sonra Kafka'ya commit.
    # ======================================================================
    # 2) Sonra okunan konumu (offset) Kafka'ya bildir. Bu sıra sayesinde veri kaybolmaz.
    consumer.commit(asynchronous=False)


def main() -> int:
    conn = connect_db()
    # Kafka tüketicisi: Spark'tan ayrı bir consumer group; aynı topic'i bağımsız okur.
    # ======================================================================
    # >>> TÜKETİCİ NEREDE TANIMLANIYOR?
    # >>> Ayrı consumer group: telco-archive.
    # ======================================================================
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        # earliest: topic'in başından oku. Otomatik offset bildirimi kapalı, elle yapılıyor.
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    # Topic'e abone ol.
    # ======================================================================
    # >>> TOPİC'E NEREDE ABONE OLUYOR?
    # >>> subscribe satırı.
    # ======================================================================
    consumer.subscribe([TOPIC], on_assign=lambda c, p: log.info("assigned partitions %s", [x.partition for x in p]))

    rows, total, last_flush = [], 0, time.time()
    while running:
        # ======================================================================
        # >>> KAFKA'DAN NEREDE OKUYOR?
        # >>> poll satırı.
        # ======================================================================
        msg = consumer.poll(1.0)
        if msg is not None:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.warning("kafka error: %s", msg.error())
            else:
                event = json.loads(msg.value())
                _, ts_ms = msg.timestamp()
                rows.append((
                    msg.partition(), msg.offset(),
                    time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts_ms / 1000)) + f".{ts_ms % 1000:03d}+00",
                    event.get("customerID"), event.get("event_id"), event.get("event_time"),
                    Json(event),
                ))
        if len(rows) >= BATCH or (rows and time.time() - last_flush > 2):
            flush(conn, consumer, rows)
            total += len(rows)
            log.info("archived %d events (total %d)", len(rows), total)
            rows, last_flush = [], time.time()

    flush(conn, consumer, rows)
    consumer.close()
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
