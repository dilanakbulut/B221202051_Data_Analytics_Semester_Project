"""Eğitim işi ile akış işinin ortak tanımları.

Şemayı ve ön işleme pipeline'ını tek modülde tutmak, eğitim verisi ile akış
verisinin aynı şekilde işlenmesini garanti eder: her temizlik ve özellik
üretme adımı *Spark ML pipeline'ının bir aşamasıdır*; eğitim verisinde bir kez
öğrenilir (fit), modelle birlikte kaydedilir ve her mikro-batch'te değişmeden
uygulanır.
"""
from pyspark.ml import Pipeline
from pyspark.ml.feature import (Imputer, OneHotEncoder, SQLTransformer, StandardScaler,
                                StringIndexer, VectorAssembler)
from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

# ---------------------------------------------------------------------------
# Şemalar
# ---------------------------------------------------------------------------
CATEGORICAL = [
    "gender", "Partner", "Dependents", "PhoneService", "MultipleLines", "InternetService",
    "OnlineSecurity", "OnlineBackup", "DeviceProtection", "TechSupport", "StreamingTV",
    "StreamingMovies", "Contract", "PaperlessBilling", "PaymentMethod",
]
SERVICE_COLS = [
    "PhoneService", "MultipleLines", "OnlineSecurity", "OnlineBackup", "DeviceProtection",
    "TechSupport", "StreamingTV", "StreamingMovies",
]

_BASE_FIELDS = [
    StructField("customerID", StringType()),
    StructField("gender", StringType()),
    StructField("SeniorCitizen", IntegerType()),
    StructField("Partner", StringType()),
    StructField("Dependents", StringType()),
    StructField("tenure", IntegerType()),
    StructField("PhoneService", StringType()),
    StructField("MultipleLines", StringType()),
    StructField("InternetService", StringType()),
    StructField("OnlineSecurity", StringType()),
    StructField("OnlineBackup", StringType()),
    StructField("DeviceProtection", StringType()),
    StructField("TechSupport", StringType()),
    StructField("StreamingTV", StringType()),
    StructField("StreamingMovies", StringType()),
    StructField("Contract", StringType()),
    StructField("PaperlessBilling", StringType()),
    StructField("PaymentMethod", StringType()),
    StructField("MonthlyCharges", DoubleType()),
    # Metin olarak okunur: ham dosyada yeni müşteriler için boş değerler vardır.
    StructField("TotalCharges", StringType()),
]

# CSV dosyalarının şeması (history.csv / stream.csv).
# ======================================================================
# >>> VERİNİN ŞEMASI NEREDE?
# >>> CSV ve Kafka mesajı için sütun tanımları.
# ======================================================================
CSV_SCHEMA = StructType(_BASE_FIELDS + [StructField("Churn", StringType())])

# Producer'ın yazdığı JSON mesajlarının şeması.
EVENT_SCHEMA = StructType(_BASE_FIELDS + [
    StructField("churn_label", StringType()),
    StructField("event_id", LongType()),
    StructField("event_time", StringType()),
])

# ---------------------------------------------------------------------------
# Ön işleme pipeline'ı
# ---------------------------------------------------------------------------
_services = " + ".join(f"CASE WHEN {c} = 'Yes' THEN 1 ELSE 0 END" for c in SERVICE_COLS)
_internet = "CASE WHEN InternetService <> 'No' THEN 1 ELSE 0 END"

# Adım 1 - temizlik + özellik üretimi; pipeline'ın içinde kalması için SQL olarak yazıldı.
#  * TotalCharges: boş -> NULL (try_cast); tenure 0 iken NULL, müşteriye henüz
#    fatura kesilmediği anlamına gelir; tenure * MonthlyCharges (= 0) ile doldurulur.
#  * num_services: müşterinin kaç ek hizmeti olduğu.
#  * avg_monthly_spend: toplam harcama / ay sayısı; fiyat değişmediyse
#    MonthlyCharges değerine yakındır.
#  * charge_increase: güncel aylık ücret eksi geçmiş ortalama (fiyat artışı).
# Temizlik ve yeni özellikler (SQL): boş TotalCharges yerine tenure * MonthlyCharges kullanılır;
# ayrıca hizmet sayısı, aylık ortalama harcama ve ücret artışı sütunları üretilir.
# ======================================================================
# >>> TEMİZLİK NEREDE YAPILIYOR?
# >>> SQL: boş TotalCharges doldurulur, 4 yeni sütun üretilir.
# ======================================================================
CLEAN_SQL = f"""
SELECT *,
       COALESCE(try_cast(trim(TotalCharges) AS DOUBLE), tenure * MonthlyCharges) AS total_charges_num,
       ({_services} + {_internet}) AS num_services,
       COALESCE(try_cast(trim(TotalCharges) AS DOUBLE), tenure * MonthlyCharges)
           / GREATEST(tenure, 1) AS avg_monthly_spend,
       MonthlyCharges - COALESCE(try_cast(trim(TotalCharges) AS DOUBLE), tenure * MonthlyCharges)
           / GREATEST(tenure, 1) AS charge_increase
FROM __THIS__
"""

# Modele girecek sayısal sütunlar.
NUMERIC_IN = ["SeniorCitizen", "tenure", "MonthlyCharges", "total_charges_num",
              "num_services", "avg_monthly_spend", "charge_increase"]
NUMERIC_OUT = [f"{c}_imp" for c in NUMERIC_IN]
INDEXED = [f"{c}_idx" for c in CATEGORICAL]
ENCODED = [f"{c}_ohe" for c in CATEGORICAL]


# ======================================================================
# >>> ÖN İŞLEME ADIMLARI NEREDE?
# >>> Temizle, doldur, kategoriyi sayıya çevir, birleştir, ölçekle.
# ======================================================================
def preprocessing_stages():
    """Özellik aşamalarının listesini döndürür (sınıflandırıcıdan önceki her şey)."""
    # Adım 1 - temizlik ve yeni özellikler (yukarıdaki SQL).
    clean = SQLTransformer(statement=CLEAN_SQL)
    # Adım 2 - eksik sayısal değerleri medyan ile doldur.
    # Hâlâ eksik olan sayısal değerler için uygulanır
    # (akışı bozuk kayıtlara karşı korur).
    imputer = Imputer(strategy="median", inputCols=NUMERIC_IN, outputCols=NUMERIC_OUT)
    # Adım 3 - kategorileri önce numaraya, sonra 0/1 sütunlarına çevir (one-hot).
    # "keep": görülmemiş ya da eksik kategoriler akışı durdurmak yerine
    # ek bir gruba atanır.
    indexer = StringIndexer(inputCols=CATEGORICAL, outputCols=INDEXED, handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=INDEXED, outputCols=ENCODED, handleInvalid="keep")
    # Adım 4 - tüm sütunları tek vektörde birleştir ve ölçekle.
    # Önce tek özellik vektörü, sonra standartlaştırma.
    assembler = VectorAssembler(inputCols=NUMERIC_OUT + ENCODED, outputCol="raw_features",
                                handleInvalid="keep")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
    # Adımlar bu sırayla çalışır.
    return [clean, imputer, indexer, encoder, assembler, scaler]


def build_pipeline(classifier):
    return Pipeline(stages=preprocessing_stages() + [classifier])


# ======================================================================
# >>> SPARK OTURUMU NEREDE AÇILIYOR?
# >>> spark_session fonksiyonu.
# ======================================================================
def spark_session(app_name: str, ui: bool = False) -> SparkSession:
    builder = (SparkSession.builder.appName(app_name)
               .master("local[*]")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.driver.memory", "2g")
               .config("spark.ui.enabled", str(ui).lower())
               .config("spark.ui.port", "4040"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
