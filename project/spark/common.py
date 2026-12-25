"""Shared definitions for the training job and the streaming job.

Keeping the schema and the pre-processing pipeline in one module guarantees
that the training data and the streaming data are treated identically: every
cleaning and feature-engineering step is a *stage of the Spark ML pipeline*,
so it is fitted once on the training data, saved with the model and replayed
unchanged on every micro-batch.
"""
from pyspark.ml import Pipeline
from pyspark.ml.feature import (Imputer, OneHotEncoder, SQLTransformer, StandardScaler,
                                StringIndexer, VectorAssembler)
from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

# ---------------------------------------------------------------------------
# Schemas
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
    # Read as text: the raw file contains blank strings for new customers.
    StructField("TotalCharges", StringType()),
]

# Schema of the CSV files (history.csv / stream.csv).
CSV_SCHEMA = StructType(_BASE_FIELDS + [StructField("Churn", StringType())])

# Schema of the JSON messages written by the producer.
EVENT_SCHEMA = StructType(_BASE_FIELDS + [
    StructField("churn_label", StringType()),
    StructField("event_id", LongType()),
    StructField("event_time", StringType()),
])

# ---------------------------------------------------------------------------
# Pre-processing pipeline
# ---------------------------------------------------------------------------
_services = " + ".join(f"CASE WHEN {c} = 'Yes' THEN 1 ELSE 0 END" for c in SERVICE_COLS)
_internet = "CASE WHEN InternetService <> 'No' THEN 1 ELSE 0 END"

# Step 1 - cleaning + feature engineering, written as SQL so it lives in the pipeline.
#  * TotalCharges: blank -> NULL (try_cast); a NULL with tenure 0 means the customer
#    has not been billed yet, so it is filled with tenure * MonthlyCharges (= 0).
#  * num_services: how many add-on services the customer has.
#  * avg_monthly_spend: lifetime spend / months; close to MonthlyCharges unless the
#    price changed.
#  * charge_increase: current monthly price minus historical average (price rise).
# Temizlik ve yeni özellikler (SQL): boş TotalCharges yerine tenure * MonthlyCharges kullanılır;
# ayrıca hizmet sayısı, aylık ortalama harcama ve ücret artışı sütunları üretilir.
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


def preprocessing_stages():
    """Return the list of feature stages (everything before the classifier)."""
    # Adım 1 - temizlik ve yeni özellikler (yukarıdaki SQL).
    clean = SQLTransformer(statement=CLEAN_SQL)
    # Adım 2 - eksik sayısal değerleri medyan ile doldur.
    # Step 2 - median imputation for any numeric value that is still missing
    # (protects the stream against malformed records).
    imputer = Imputer(strategy="median", inputCols=NUMERIC_IN, outputCols=NUMERIC_OUT)
    # Adım 3 - kategorileri önce numaraya, sonra 0/1 sütunlarına çevir (one-hot).
    # Step 3 - categories -> indices -> one-hot vectors. "keep" maps unseen or
    # missing categories to an extra bucket instead of failing the stream.
    indexer = StringIndexer(inputCols=CATEGORICAL, outputCols=INDEXED, handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=INDEXED, outputCols=ENCODED, handleInvalid="keep")
    # Adım 4 - tüm sütunları tek vektörde birleştir ve ölçekle.
    # Step 4 - one feature vector, then standardisation.
    assembler = VectorAssembler(inputCols=NUMERIC_OUT + ENCODED, outputCol="raw_features",
                                handleInvalid="keep")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
    # Adımlar bu sırayla çalışır.
    return [clean, imputer, indexer, encoder, assembler, scaler]


def build_pipeline(classifier):
    return Pipeline(stages=preprocessing_stages() + [classifier])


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
