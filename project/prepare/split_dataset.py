"""Telco Customer Churn veri setini iki parçaya ayırır: *history* (modeli çevrimdışı
eğitmek ve test etmek için) ve *stream* (müşteriler canlı geliyormuş gibi
Kafka üzerinden yeniden gönderilir).

Ayrım hedef değişkene göre katmanlıdır; böylece iki parça da özgün iptal
oranını (~%26,5) korur. Sabit seed, ayrımı tekrarlanabilir kılar.
"""
import os
import sys

import pandas as pd

SRC = os.environ.get("SRC_CSV", "/data/Telco-Customer-Churn.csv")
OUT_DIR = os.environ.get("OUT_DIR", "/data")
STREAM_FRACTION = float(os.environ.get("STREAM_FRACTION", "0.20"))
SEED = int(os.environ.get("SEED", "42"))


def main() -> int:
    history_path = os.path.join(OUT_DIR, "history.csv")
    stream_path = os.path.join(OUT_DIR, "stream.csv")
    if os.path.exists(history_path) and os.path.exists(stream_path) and os.environ.get("FORCE") != "1":
        print(f"[prepare] split already exists: {history_path}, {stream_path} (set FORCE=1 to redo)")
        return 0

    # Veri setinin tamamını oku (TotalCharges boş olabildiği için metin olarak okunur).
    # ======================================================================
    # >>> VERİ SETİ NEREDE OKUNUYOR?
    # >>> 7.043 satırlık CSV okunur.
    # ======================================================================
    df = pd.read_csv(SRC, dtype={"TotalCharges": str})
    print(f"[prepare] loaded {len(df)} rows x {df.shape[1]} columns from {SRC}")

    # Akış verisi: her sınıftan (Churn Yes/No) aynı oranda örnek al; iptal oranı korunur.
    # Buna katmanlı örnekleme (stratified sampling) denir.
    # ======================================================================
    # >>> AKIŞ VERİSİ NASIL SEÇİLİYOR?
    # >>> Her sınıftan %20; iptal oranı korunur (stratified).
    # ======================================================================
    stream = df.groupby("Churn", group_keys=False).sample(frac=STREAM_FRACTION, random_state=SEED)
    # Akışa ayrılmayan müşteriler geçmiş veri (eğitim + test) olur.
    history = df.drop(stream.index)

    # Akış kayıtlarını karıştır: iptal edenler ve etmeyenler karışık sırayla gelsin.
    # Böylece akış gerçek müşteri trafiğine benzer.
    stream = stream.sample(frac=1.0, random_state=SEED).reset_index(drop=True)
    history = history.reset_index(drop=True)

    # İki dosyayı yaz: history.csv model eğitimi için, stream.csv Kafka'ya gönderilecek.
    # ======================================================================
    # >>> HANGİ DOSYALAR YAZILIYOR?
    # >>> history.csv (eğitim) ve stream.csv (akış).
    # ======================================================================
    history.to_csv(history_path, index=False)
    stream.to_csv(stream_path, index=False)

    for name, part in (("history", history), ("stream", stream)):
        rate = (part["Churn"] == "Yes").mean()
        print(f"[prepare] {name:7s}: {len(part):5d} rows, churn rate {rate:.3%}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
