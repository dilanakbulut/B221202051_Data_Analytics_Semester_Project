-- Biten bir akış çalıştırmasının tek JSON belgesi olarak özeti (docs/build_docs.py kullanır):
--   docker compose exec -T postgres psql -U spark -d analytics -At -f - < docs/live_results.sql > docs/evidence/live_results.json
WITH p AS (SELECT * FROM predictions),
c AS (
  SELECT count(*) FILTER (WHERE prediction = 1 AND churn_actual = 1) AS tp,
         count(*) FILTER (WHERE prediction = 1 AND churn_actual = 0) AS fp,
         count(*) FILTER (WHERE prediction = 0 AND churn_actual = 1) AS fn,
         count(*) FILTER (WHERE prediction = 0 AND churn_actual = 0) AS tn,
         count(*) AS n
  FROM p),
lat AS (
  SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms) AS p50,
         percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95,
         max(latency_ms) AS max
  FROM p),
-- kararlı durum = birikme (backlog) batch'leri dışındaki tüm batch'ler (başlangıç ve yeniden başlatma testi sonrası)
steady AS (
  SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms) AS p50,
         percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95,
         max(latency_ms) AS max
  FROM p WHERE batch_id IN (SELECT batch_id FROM p GROUP BY batch_id HAVING count(*) <= 30)),
backlog AS (
  SELECT json_agg(json_build_object('batch_id', batch_id, 'rows', n, 'max_latency_ms', mx) ORDER BY batch_id) AS j
  FROM (SELECT batch_id, count(*) AS n, max(latency_ms) AS mx FROM p GROUP BY batch_id HAVING count(*) > 30) b),
prog AS (
  SELECT count(*) AS batches, avg(num_input_rows) AS rows_per_batch,
         percentile_cont(0.5) WITHIN GROUP (ORDER BY trigger_ms) AS trigger_p50,
         max(trigger_ms) AS trigger_max, avg(processed_rows_per_sec) AS processed_rps
  FROM stream_progress)
SELECT json_build_object(
  'n', c.n, 'tp', c.tp, 'fp', c.fp, 'fn', c.fn, 'tn', c.tn,
  'accuracy', (c.tp + c.tn)::float / c.n,
  'precision', c.tp::float / nullif(c.tp + c.fp, 0),
  'recall', c.tp::float / nullif(c.tp + c.fn, 0),
  'f1', 2 * c.tp::float / nullif(2 * c.tp + c.fp + c.fn, 0),
  'predicted_rate', (c.tp + c.fp)::float / c.n,
  'actual_rate', (c.tp + c.fn)::float / c.n,
  'latency_p50_ms', lat.p50, 'latency_p95_ms', lat.p95, 'latency_max_ms', lat.max,
  'steady_p50_ms', steady.p50, 'steady_p95_ms', steady.p95, 'steady_max_ms', steady.max,
  'backlog_batches', backlog.j,
  'batches', prog.batches, 'rows_per_batch', prog.rows_per_batch,
  'trigger_p50_ms', prog.trigger_p50, 'trigger_max_ms', prog.trigger_max,
  'raw_events', (SELECT count(*) FROM raw_events),
  'distinct_offsets', (SELECT count(DISTINCT (kafka_partition, kafka_offset)) FROM p),
  'distinct_customers', (SELECT count(DISTINCT customer_id) FROM p),
  'first_event', (SELECT min(event_time) FROM p), 'last_event', (SELECT max(event_time) FROM p),
  'by_partition', (SELECT json_agg(x ORDER BY partition) FROM (
        SELECT p.kafka_partition AS partition, count(*) AS scored,
               (SELECT count(*) FROM raw_events r WHERE r.kafka_partition = p.kafka_partition) AS archived,
               max(kafka_offset) + 1 AS end_offset
        FROM p GROUP BY p.kafka_partition) x),
  'by_contract', (SELECT json_agg(x ORDER BY contract) FROM (
        SELECT contract, count(*) AS n, avg(prediction) AS predicted, avg(churn_actual) AS actual,
               avg(probability) AS mean_probability
        FROM p GROUP BY contract) x),
  'by_band', (SELECT json_agg(x ORDER BY band) FROM (
        SELECT risk_band AS band, count(*) AS n, avg(churn_actual) AS actual_churn
        FROM p GROUP BY risk_band) x)
) FROM c, lat, steady, backlog, prog;
