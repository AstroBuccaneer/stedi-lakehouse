CREATE EXTERNAL TABLE IF NOT EXISTS stedi.accelerometer_landing (
  user string,
  timestamp bigint,
  x double,
  y double,
  z double
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES ('ignore.malformed.json' = 'true')
STORED AS TEXTFILE
LOCATION 's3://stedi-alexander-2026/accelerometer/landing/'
TBLPROPERTIES ('classification' = 'json');
