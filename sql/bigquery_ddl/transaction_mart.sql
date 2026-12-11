CREATE TABLE IF NOT EXISTS `PROJECT.DATASET.transaction_mart` (
  transaction_id STRING, account_id STRING, customer_id STRING, event_date DATE,
  channel STRING, amount_cents INT64, segment STRING, city STRING
)
PARTITION BY event_date
CLUSTER BY customer_id, channel;
