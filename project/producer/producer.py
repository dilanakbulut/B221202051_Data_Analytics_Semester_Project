"""Kafka producer: veri setinin *stream* parçasını satır satır yeniden gönderir.

Her CSV satırı topic'e bir JSON mesajı olarak yazılır. customerID mesaj anahtarı
olarak kullanılır; Kafka'nın varsayılan partitioner'ı müşterileri üç partition'a
dağıtır ve aynı müşterinin tüm olaylarını sırasıyla tutar.

Her kayda iki alan eklenir:
  * event_id   - mesajın bu çalıştırmadaki sıra numarası
  * event_time - olayın üretildiği UTC zaman damgası

Gerçek etiket (Churn) ``churn_label`` olarak gönderilir. Model bunu hiç görmez:
yalnızca dashboard'da canlı doğruluğu izlemek için kullanılır.
"""
import csv
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka1:19092,kafka2:19092,kafka3:19092")
# ======================================================================
# >>> HANGİ TOPİC'E, HANGİ DOSYADAN, HANGİ HIZLA GÖNDERİYOR?
# >>> telco-events, stream.csv, saniyede 2 mesaj.
# ======================================================================
TOPIC = os.environ.get("KAFKA_TOPIC", "telco-events")
CSV_PATH = os.environ.get("STREAM_CSV", "/data/stream.csv")
RATE = float(os.environ.get("RATE", "2"))          # saniyedeki mesaj sayısı
LOOP = os.environ.get("LOOP", "false").lower() == "true"
MAX_MESSAGES = int(os.environ.get("MAX_MESSAGES", "0"))  # 0 = sınır yok

INT_FIELDS = {"SeniorCitizen", "tenure"}
FLOAT_FIELDS = {"MonthlyCharges"}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [producer] %(message)s")
log = logging.getLogger("producer")
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def wait_for_topic(timeout_s: int = 120) -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            md = admin.list_topics(timeout=5)
            if TOPIC in md.topics and not md.topics[TOPIC].error:
                parts = md.topics[TOPIC].partitions
                log.info("topic %s ready with %d partitions", TOPIC, len(parts))
                return
        except KafkaException as exc:
            log.info("waiting for Kafka: %s", exc)
        time.sleep(2)
    raise SystemExit(f"topic {TOPIC} not available after {timeout_s}s")


# ======================================================================
# >>> MESAJIN İÇERİĞİ NEREDE HAZIRLANIYOR?
# >>> CSV satırı JSON kaydına çevrilir; event_id ve event_time eklenir.
# ======================================================================
def to_record(row: dict, event_id: int) -> dict:
    rec = {}
    for key, value in row.items():
        if key == "Churn":
            rec["churn_label"] = value
        elif key in INT_FIELDS:
            rec[key] = int(value)
        elif key in FLOAT_FIELDS:
            rec[key] = float(value)
        else:
            # TotalCharges bilerek metin olarak bırakılır: ham veride boş değerler
            # vardır ve temizlik Spark pipeline'ının işidir.
            rec[key] = value
    rec["event_id"] = event_id
    rec["event_time"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    return rec


def main() -> int:
    wait_for_topic()
    # ======================================================================
    # >>> PRODUCER AYARLARI NEREDE?
    # >>> acks=all ve idempotence: mesaj kaybolmaz, çift gitmez.
    # ======================================================================
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",                 # tüm eşzamanlı (in-sync) kopyaların onayını bekle
        "enable.idempotence": True,    # yeniden denemede yinelenen mesaj oluşmaz
        "linger.ms": 5,
        "client.id": "telco-producer",
    })

    delivered = {"ok": 0, "err": 0}

    # ======================================================================
    # >>> MESAJIN ULAŞTIĞI NASIL ANLAŞILIYOR?
    # >>> Kafka onay verince on_delivery çalışır ve sayar.
    # ======================================================================
    def on_delivery(err, msg):
        if err is not None:
            delivered["err"] += 1
            log.error("delivery failed: %s", err)
        else:
            delivered["ok"] += 1

    interval = 1.0 / RATE if RATE > 0 else 0.0
    event_id = 0
    log.info("sending %s to topic %s at %.1f msg/s (loop=%s)", CSV_PATH, TOPIC, RATE, LOOP)

    while running:
        # ======================================================================
        # >>> CSV DOSYASI NEREDE OKUNUYOR?
        # >>> stream.csv satır satır okunur.
        # ======================================================================
        # stream.csv dosyasını satır satır oku.
        with open(CSV_PATH, newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                # Durdurma sinyali geldiyse ya da mesaj sınırına ulaşıldıysa çık.
                if not running or (MAX_MESSAGES and event_id >= MAX_MESSAGES):
                    break
                started = time.time()
                event_id += 1
                # Satırı mesaja çevir: olay numarası ve gönderim zamanı eklenir.
                rec = to_record(row, event_id)
                # Mesajı Kafka'ya gönder. Anahtar customerID: aynı müşteri hep aynı partition'a gider.
                # ======================================================================
                # >>> VERİ KAFKA'YA NEREDE GÖNDERİLİYOR?
                # >>> produce satırı. Anahtar customerID.
                # ======================================================================
                producer.produce(TOPIC, key=rec["customerID"], value=json.dumps(rec), on_delivery=on_delivery)
                # Teslim bildirimlerini (on_delivery) işle.
                producer.poll(0)
                if event_id % 50 == 0:
                    # ======================================================================
                    # >>> HIZ NASIL SABİT TUTULUYOR?
                    # >>> Her mesajdan sonra gereken süre kadar beklenir.
                    # ======================================================================
                    log.info("sent %d messages (acked %d, failed %d)", event_id, delivered["ok"], delivered["err"])
                # Hızı sabit tut: saniyede RATE mesaj olacak kadar bekle.
                sleep_for = interval - (time.time() - started)
                if sleep_for > 0:
                    time.sleep(sleep_for)
        if not LOOP or (MAX_MESSAGES and event_id >= MAX_MESSAGES):
            break

    producer.flush(30)
    log.info("finished: sent %d messages (acked %d, failed %d)", event_id, delivered["ok"], delivered["err"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
