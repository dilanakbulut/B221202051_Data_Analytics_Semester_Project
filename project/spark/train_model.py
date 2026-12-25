"""Çevrimdışı eğitim: geçmiş veri üzerinde üç MLlib pipeline'ı eğitilir ve karşılaştırılır,
sonra en iyi pipeline akış işi için kaydedilir.

Adımlar:
  01 Ayırma     - history.csv veri hazırlama işinde üretildi; burada yeniden
                  eğitim (%80) ve test (%20) olarak ayrılır.
  02 Ön işleme  - SQL temizliği, eksik değer doldurma, one-hot encoding, ölçekleme (common.py).
  03 Eğitim     - Logistic Regression, Random Forest ve Gradient-Boosted Trees;
                  her biri eğitim kümesinde 3 katlı çapraz doğrulama ile ayarlanır.
                  Özellik aşamaları eğitim kümesinde bir kez öğrenilir (istatistikleri
                  - medyanlar, kategori listeleri, ortalama/standart sapma - etiketi
                  kullanmaz); sonra yalnızca sınıflandırıcı, önbelleğe alınmış özellik
                  vektörleri üzerinde çapraz doğrulanır. Kaydedilen model tam
                  PipelineModel'dir: özellik aşamaları + en iyi sınıflandırıcı.
  04 Değerlendirme - test kümesinde AUC-ROC, AUC-PR, accuracy, precision, recall, F1.
  05 Kayıt      - çapraz doğrulama AUC değeri en yüksek pipeline -> /models/churn_pipeline
"""
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone

import csv

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

from common import CSV_SCHEMA, preprocessing_stages, spark_session

DATA = os.environ.get("HISTORY_CSV", "/data/history.csv")
MODEL_DIR = os.environ.get("MODEL_DIR", "/models")
MODEL_PATH = os.path.join(MODEL_DIR, "churn_pipeline")
SEED = 42


# ======================================================================
# >>> SINIF AĞIRLIKLARI NEREDE?
# >>> Az olan iptal sınıfına daha fazla ağırlık verilir.
# ======================================================================
def class_weights(df):
    """Dengeli ağırlıklar: w_c = N / (2 * N_c); böylece iki sınıfın toplam ağırlığı eşit olur."""
    counts = {r["label"]: r["count"] for r in df.groupBy("label").count().collect()}
    n = sum(counts.values())
    w = {k: n / (2.0 * v) for k, v in counts.items()}
    return df.withColumn("class_weight", F.when(F.col("label") == 1.0, w[1.0]).otherwise(w[0.0])), w


# Bir modelin tahminlerinden test metriklerini hesaplar.
# ======================================================================
# >>> MODEL BAŞARISI NEREDE ÖLÇÜLÜYOR?
# >>> AUC, accuracy, precision, recall, F1, karışıklık matrisi.
# ======================================================================
def evaluate(pred):
    # AUC-ROC ve PR-AUC: modelin iptal edenleri ayırt etme gücü.
    auc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(pred)
    pr = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(pred)
    mc = lambda name, **kw: MulticlassClassificationEvaluator(metricName=name, **kw).evaluate(pred)
    # Karışıklık matrisi: (gerçek, tahmin) çiftlerini say. Örnek: '11' = TP, '01' = FP.
    cm = {f"{int(r['label'])}{int(r['prediction'])}": r["count"]
          for r in pred.groupBy("label", "prediction").count().collect()}
    return {
        "auc": auc,
        "pr_auc": pr,
        "accuracy": mc("accuracy"),
        # Precision, recall ve F1 yalnızca iptal sınıfı (label = 1) için hesaplanır.
        "precision": mc("precisionByLabel", metricLabel=1.0),
        "recall": mc("recallByLabel", metricLabel=1.0),
        "f1": mc("fMeasureByLabel", metricLabel=1.0),
        "f1_weighted": mc("f1"),
        "confusion": {"tn": cm.get("00", 0), "fp": cm.get("01", 0),
                      "fn": cm.get("10", 0), "tp": cm.get("11", 0)},
    }


def feature_names(featurized):
    """Özellik vektöründeki girdilerin adları; assembler meta verisinden okunur."""
    meta = featurized.schema["raw_features"].metadata["ml_attr"]["attrs"]
    names = {}
    for group in meta.values():
        for attr in group:
            names[attr["idx"]] = attr["name"]
    return [names[i] for i in range(len(names))]


def main() -> int:
    if os.path.exists(os.path.join(MODEL_PATH, "metadata")) and os.environ.get("FORCE_TRAIN") != "1":
        print(f"[train] model already exists at {MODEL_PATH} (set FORCE_TRAIN=1 to retrain)")
        return 0

    spark = spark_session("churn-train")
    # Geçmiş veriyi (history.csv) oku.
    # ======================================================================
    # >>> EĞİTİM VERİSİ NEREDE OKUNUYOR?
    # >>> history.csv okunur.
    # ======================================================================
    raw = spark.read.csv(DATA, header=True, schema=CSV_SCHEMA)
    # Churn sütununu sayısal etikete çevir: Yes = 1, No = 0.
    data = raw.withColumn("label", F.when(F.col("Churn") == "Yes", 1.0).otherwise(0.0))
    # Geçmiş veriyi %80 eğitim, %20 test olarak böl.
    # ======================================================================
    # >>> EĞİTİM VE TEST NEREDE AYRILIYOR?
    # >>> %80 eğitim, %20 test.
    # ======================================================================
    train, test = data.randomSplit([0.8, 0.2], seed=SEED)
    # Sınıf ağırlıkları: az sayıdaki iptal örneğine eğitimde daha fazla önem ver.
    train, weights = class_weights(train)
    train.cache(); test.cache()
    n_train, n_test = train.count(), test.count()
    print(f"[train] history rows={data.count()} train={n_train} test={n_test} class weights={weights}")

    # Karşılaştırılacak üç model ve her biri için denenecek ayarlar (grid).
    # ======================================================================
    # >>> HANGİ MODELLER DENENİYOR?
    # >>> Logistic Regression, Random Forest, GBT.
    # ======================================================================
    candidates = {
        # 1) Lojistik regresyon: iptal olasılığını hesaplar.
        "LogisticRegression": (
            LogisticRegression(featuresCol="features", labelCol="label", weightCol="class_weight", maxIter=100),
            lambda m: ParamGridBuilder().addGrid(m.regParam, [0.0, 0.01, 0.05])
                                        .addGrid(m.elasticNetParam, [0.0, 1.0]).build(),
        ),
        # 2) Random Forest: çok sayıda karar ağacının ortak kararı.
        "RandomForest": (
            RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="class_weight", seed=SEED),
            lambda m: ParamGridBuilder().addGrid(m.numTrees, [100, 200])
                                        .addGrid(m.maxDepth, [6, 10]).build(),
        ),
        # 3) GBT: her yeni ağaç öncekilerin hatasını azaltır.
        "GBT": (
            GBTClassifier(featuresCol="features", labelCol="label", weightCol="class_weight", seed=SEED),
            lambda m: ParamGridBuilder().addGrid(m.maxDepth, [3, 5])
                                        .addGrid(m.maxIter, [50, 100]).build(),
        ),
    }

    # 02 Ön işleme: özellik aşamaları bir kez öğrenilir ve özellik vektörleri önbelleğe alınır.
    # Ön işleme adımlarını yalnızca eğitim verisinden öğren (fit).
    # ======================================================================
    # >>> ÖN İŞLEME NEREDE ÖĞRENİLİYOR?
    # >>> fit yalnızca eğitim verisiyle yapılır.
    # ======================================================================
    prep = Pipeline(stages=preprocessing_stages()).fit(train)
    cols = ["features", "label", "class_weight"]
    # Aynı dönüşümü eğitim ve test verisine uygula (transform).
    train_f = prep.transform(train).select(*cols).repartition(4).cache()
    test_featurized = prep.transform(test).cache()
    test_f = test_featurized.select("features", "label")
    print(f"[train] feature vector size = {train_f.first()['features'].size}")

    evaluator = BinaryClassificationEvaluator(metricName="areaUnderROC")
    results, fitted = {}, {}
    os.makedirs(MODEL_DIR, exist_ok=True)
    # ======================================================================
    # >>> EĞİTİM NEREDE OLUYOR?
    # >>> 3 katlı çapraz doğrulama; cv.fit satırı eğitir.
    # ======================================================================
    # Her modeli sırayla eğit ve test et.
    for name, (clf, grid_fn) in candidates.items():
        t0 = time.time()
        # 3 katlı çapraz doğrulama: her ayar kombinasyonu AUC ile puanlanır.
        cv = CrossValidator(estimator=clf, estimatorParamMaps=grid_fn(clf), evaluator=evaluator,
                            numFolds=3, parallelism=4, seed=SEED)
        # Eğitim burada yapılır.
        cv_model = cv.fit(train_f)
        # En yüksek ortalama AUC değerini veren ayarı bul.
        best_idx = max(range(len(cv_model.avgMetrics)), key=lambda i: cv_model.avgMetrics[i])
        params = {p.name: v for p, v in cv_model.getEstimatorParamMaps()[best_idx].items()}
        # En iyi ayarla eğitilen modeli ayrılmış test verisinde değerlendir.
        pred = cv_model.bestModel.transform(test_f)
        metrics = evaluate(pred)
        metrics.update(cv_auc=cv_model.avgMetrics[best_idx], params=params,
                       train_seconds=round(time.time() - t0, 1))
        # Tam pipeline = öğrenilmiş özellik aşamaları + ayarlanmış sınıflandırıcı (tüm eğitim satırlarıyla yeniden eğitilmiş).
        results[name], fitted[name] = metrics, PipelineModel(stages=prep.stages + [cv_model.bestModel])
        print(f"[train] {name:18s} cv_auc={metrics['cv_auc']:.4f} test_auc={metrics['auc']:.4f} "
              f"acc={metrics['accuracy']:.4f} f1={metrics['f1']:.4f} params={params} "
              f"({metrics['train_seconds']}s)")
        # Dokümantasyondaki ROC eğrileri için test skorlarını sakla.
        scores = pred.select(F.col("label").cast("int").alias("label"),
                             vector_to_array("probability")[1].alias("probability")).collect()
        with open(os.path.join(MODEL_DIR, f"test_scores_{name}.csv"), "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["label", "probability"])
            w.writerows((r["label"], r["probability"]) for r in scores)

    # En iyi model: çapraz doğrulama AUC puanı en yüksek olan (test puanı değil).
    # ======================================================================
    # >>> EN İYİ MODEL NEREDE SEÇİLİYOR?
    # >>> Çapraz doğrulama AUC puanı en yüksek olan.
    # ======================================================================
    best_name = max(results, key=lambda k: results[k]["cv_auc"])
    best_model = fitted[best_name]
    print(f"[train] best model by cross-validated AUC: {best_name}")

    # Yorumlanabilirlik: özellik önemleri (ağaçlar) ya da katsayılar (LR).
    names = feature_names(test_featurized)
    clf_model = best_model.stages[-1]
    if hasattr(clf_model, "featureImportances"):
        values = clf_model.featureImportances.toArray().tolist()
        kind = "importance"
    else:
        values = clf_model.coefficients.toArray().tolist()
        kind = "coefficient"
    ranked = sorted(zip(names, values), key=lambda x: abs(x[1]), reverse=True)[:15]

    if os.path.exists(MODEL_PATH):
        shutil.rmtree(MODEL_PATH)
    # Seçilen modeli ön işleme adımlarıyla birlikte diske kaydet; akışta bu yüklenir.
    # ======================================================================
    # >>> MODEL NEREDE KAYDEDİLİYOR?
    # >>> models/churn_pipeline klasörüne.
    # ======================================================================
    best_model.write().overwrite().save(MODEL_PATH)

    summary = {
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "spark_version": spark.version,
        "rows": {"history": n_train + n_test, "train": n_train, "test": n_test},
        "class_weights": {str(int(k)): v for k, v in weights.items()},
        "best_model": best_name,
        "models": results,
        "top_features": {"kind": kind, "values": ranked},
    }
    with open(os.path.join(MODEL_DIR, "metrics.json"), "w") as fh:
        json.dump(summary, fh, indent=2)
    print(f"[train] saved {best_name} pipeline to {MODEL_PATH} and metrics to {MODEL_DIR}/metrics.json")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
