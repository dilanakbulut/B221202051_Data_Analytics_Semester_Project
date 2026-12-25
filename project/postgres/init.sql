-- Akış sisteminin sonuç deposu (container oluşturulurken bir kez çalıştırılır).

-- Arşiv tablosu: Kafka'dan gelen her ham mesaj olduğu gibi saklanır.
-- Grup B (arşivleyici) yazar.
-- ======================================================================
-- >>> HAM MESAJ TABLOSU NEREDE?
-- >>> raw_events.
-- ======================================================================
CREATE TABLE IF NOT EXISTS raw_events (
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    kafka_ts        TIMESTAMPTZ,
    customer_id     TEXT,
    event_id        BIGINT,
    event_time      TIMESTAMPTZ,
    payload         JSONB       NOT NULL,
    archived_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Aynı partition + offset ikinci kez yazılamaz (tekrarı önler).
    PRIMARY KEY (kafka_partition, kafka_offset)
);

-- Tahmin tablosu: Spark'ın işlediği her olay için bir satır.
-- Grup A (Spark, foreachBatch) yazar.
-- ======================================================================
-- >>> TAHMİN TABLOSU NEREDE?
-- >>> predictions.
-- ======================================================================
CREATE TABLE IF NOT EXISTS predictions (
    -- Kafka'daki konum: kaydın hangi mesajdan geldiğini gösterir.
    kafka_partition  INT         NOT NULL,
    kafka_offset     BIGINT      NOT NULL,
    kafka_ts         TIMESTAMPTZ,
    batch_id         BIGINT      NOT NULL,
    event_id         BIGINT,
    event_time       TIMESTAMPTZ NOT NULL,
    processed_at     TIMESTAMPTZ NOT NULL,
    latency_ms       DOUBLE PRECISION,
    customer_id      TEXT        NOT NULL,
    gender           TEXT,
    senior_citizen   INT,
    tenure           INT,
    contract         TEXT,
    internet_service TEXT,
    payment_method   TEXT,
    monthly_charges  DOUBLE PRECISION,
    total_charges    DOUBLE PRECISION,
    num_services     INT,
    probability      DOUBLE PRECISION NOT NULL,
    prediction       SMALLINT    NOT NULL,
    churn_actual     SMALLINT,
    risk_band        TEXT,
    -- ======================================================================
    -- >>> AYNI KAYIT İKİ KEZ YAZILIRSA?
    -- >>> Anahtar: partition + offset. İkincisi yazılmaz.
    -- ======================================================================
    PRIMARY KEY (kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS predictions_event_time_idx ON predictions (event_time);

-- Boş olmayan her mikro-batch için Spark'ın StreamingQueryProgress bilgisi.
CREATE TABLE IF NOT EXISTS stream_progress (
    batch_id               BIGINT PRIMARY KEY,
    ts                     TIMESTAMPTZ NOT NULL,
    num_input_rows         BIGINT,
    input_rows_per_sec     DOUBLE PRECISION,
    processed_rows_per_sec DOUBLE PRECISION,
    trigger_ms             BIGINT,
    add_batch_ms           BIGINT,
    query_planning_ms      BIGINT
);

-- Aday modellerin çevrimdışı test metrikleri (akış başlarken yazılır).
CREATE TABLE IF NOT EXISTS model_metrics (
    model       TEXT PRIMARY KEY,
    is_best     BOOLEAN NOT NULL,
    auc         DOUBLE PRECISION,
    pr_auc      DOUBLE PRECISION,
    accuracy    DOUBLE PRECISION,
    precision   DOUBLE PRECISION,
    recall      DOUBLE PRECISION,
    f1          DOUBLE PRECISION,
    f1_weighted DOUBLE PRECISION,
    cv_auc      DOUBLE PRECISION,
    params      JSONB,
    confusion   JSONB,
    trained_at  TIMESTAMPTZ
);

-- Grafana için salt okunur kullanıcı.
-- ======================================================================
-- >>> GRAFANA VERİTABANINA NASIL BAĞLANIYOR?
-- >>> Yalnızca okuyabilen grafana kullanıcısı.
-- ======================================================================
CREATE USER grafana WITH PASSWORD 'grafana';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana;
