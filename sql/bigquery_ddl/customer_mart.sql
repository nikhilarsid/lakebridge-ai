CREATE TABLE IF NOT EXISTS `PROJECT.DATASET.customer_mart` (
  customer_id STRING, segment STRING, city STRING, source STRING,
  account_count INT64, balance_cents INT64, transaction_count INT64,
  spend_cents INT64, snapshot_date DATE
)
PARTITION BY snapshot_date
CLUSTER BY customer_id, segment;
