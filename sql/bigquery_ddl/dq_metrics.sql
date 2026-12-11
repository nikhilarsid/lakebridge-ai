CREATE TABLE IF NOT EXISTS `PROJECT.DATASET.dq_metrics` (
  batch STRING, entity STRING, source STRING, check_name STRING,
  observed INT64, threshold INT64, severity STRING, status STRING
)
CLUSTER BY batch, entity;
