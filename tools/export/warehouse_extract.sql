-- Ethereum log warehouse: single-pass BigQuery extract.
-- Runs as ONE BigQuery script (console or `bq query --use_legacy_sql=false < tools/export/warehouse_extract.sql`).
--
-- 1. Materialize the warehouse set from the public logs table (the only scan
--    of the big table: ~3.6 TB billed).
-- 2. Export it to GCS as Parquet, one directory per 1,000,000 blocks — the same
--    partition boundaries the Postgres `eth_logs` table uses.
-- 3. Export blocks (number, hash, unix timestamp) for the `eth_blocks` table.
-- 4. Compute sizing numbers from the small materialized table.
--
-- Project: indexer-eth-logs, bucket: gs://eth-logs (US multi-region).
-- Before running:
--   1. Set "Maximum bytes billed" to 4 TB in BigQuery query settings as a hard stop.
--   2. Update `export_version` below to a new prefix (e.g. 'v3') rather than
--      overwriting the live 'v2' prefix.
--   3. After export, build and upload manifest.json with tools/export/make_manifest.py
--      using the `export_end` value printed below.

DECLARE export_version STRING DEFAULT 'v2'; -- bump to a new prefix (e.g. 'v3') before re-running
DECLARE bucket STRING DEFAULT CONCAT('gs://eth-logs/eth-log-warehouse/', export_version);
DECLARE punks  STRING DEFAULT '0xb47e3cd837ddf8e4c57f05d70ab865de6e193bbb';
DECLARE sig_transfer STRING DEFAULT '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef';
DECLARE sig_1155_single STRING DEFAULT '0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62';
DECLARE sig_1155_batch STRING DEFAULT '0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb';
DECLARE sig_4906_update STRING DEFAULT '0xf8e1a15aba9398e019f0b49df1a4fde98ee17ae345cb5f6b5e2c27f5033e8ce7';
DECLARE sig_4906_batch STRING DEFAULT '0x6bd5c950a8d8df17f772f5af37cb3655737899cbf903264b9795592da439661c';
DECLARE sig_1155_uri STRING DEFAULT '0x6bb7ff708619ba0610cba295a58592e0451dee2622938c8755667688daf3529b';
DECLARE sig_punk_transfer STRING DEFAULT '0x05af636b70da6819000c49f85b21fa82081c632069bb626f30932034099107d8';
DECLARE sig_punk_assign STRING DEFAULT '0x8a0e37b73a0d9c82e205d4d1a3ff3d0b57ce5f4d7bccf6bac03336dc101cb7ba';
DECLARE sig_punk_bought STRING DEFAULT '0x58e5d5a525e3b40bc15abaa38b5882678db1ee68befd2f60bafe3a7fd06db9e3';
DECLARE part INT64 DEFAULT 0;
DECLARE max_part INT64;
-- export_end is captured ONCE, before anything is read, and bounds the logs
-- materialization, the blocks export, and manifest.json alike: the public
-- tables keep advancing while the script runs, and a blocks export that ran
-- ahead of the logs extract would describe blocks whose logs were never
-- extracted.
DECLARE export_end INT64 DEFAULT (
  SELECT LEAST(
    (SELECT MAX(block_number) FROM `bigquery-public-data.crypto_ethereum.logs`),
    (SELECT MAX(number) FROM `bigquery-public-data.crypto_ethereum.blocks`)));

CREATE SCHEMA IF NOT EXISTS `indexer-eth-logs.eth_warehouse` OPTIONS (location = 'US');

-- 1. Materialize. Shape rules MUST stay in lock-step with internal/eventset.Keep:
--    Transfer must carry 4 topics (3-topic = ERC-20) except from the CryptoPunks contract
--    (any shape: its 3-topic internal Transfer is the indexer's repair trigger), 1155
--    transfers 4, MetadataUpdate / BatchMetadataUpdate 1, URI 2, CryptoPunks events only
--    from the CryptoPunks contract.
--    Hex strings become BYTES here so Parquet -> Postgres bytea needs no decoding.
CREATE OR REPLACE TABLE `indexer-eth-logs.eth_warehouse.logs`
PARTITION BY RANGE_BUCKET(block_number, GENERATE_ARRAY(0, 40000000, 1000000))
CLUSTER BY block_number
AS
SELECT
  block_number,
  log_index,
  tx_index,
  FROM_HEX(SUBSTR(transaction_hash, 3))               AS tx_hash,
  FROM_HEX(SUBSTR(address, 3))                        AS address,
  FROM_HEX(SUBSTR(t0, 3))                             AS topic0,
  FROM_HEX(SUBSTR(t1, 3))                             AS topic1,   -- NULL when absent
  FROM_HEX(SUBSTR(t2, 3))                             AS topic2,
  FROM_HEX(SUBSTR(t3, 3))                             AS topic3,
  FROM_HEX(SUBSTR(IFNULL(data, '0x'), 3))             AS data,     -- empty bytes for 4-topic ERC-721; the punks 3-topic Transfer keeps its 32-byte value
  block_timestamp
FROM (
  -- SAFE_OFFSET everywhere: anonymous events have zero topics, and BigQuery evaluates
  -- every predicate branch, so a plain OFFSET(0) overflows on them.
  SELECT block_number, log_index, transaction_index AS tx_index, transaction_hash, address, data, block_timestamp,
         topics[SAFE_OFFSET(0)] AS t0, topics[SAFE_OFFSET(1)] AS t1,
         topics[SAFE_OFFSET(2)] AS t2, topics[SAFE_OFFSET(3)] AS t3,
         ARRAY_LENGTH(topics) AS n
  FROM `bigquery-public-data.crypto_ethereum.logs`
  WHERE block_number <= export_end
)
WHERE (t0 = sig_transfer                                 AND n = 4)
   -- CryptoPunks internal Transfer(seller, buyer, 1): 3 topics, any shape from the
   -- punks contract (ff-indexer-v2 #144).
   OR (t0 = sig_transfer                                 AND address = punks)
   OR (t0 IN (sig_1155_single, sig_1155_batch)           AND n = 4)
   OR (t0 IN (sig_4906_update, sig_4906_batch)           AND n = 1)
   OR (t0 = sig_1155_uri                                 AND n = 2)
   OR (t0 IN (sig_punk_transfer, sig_punk_assign, sig_punk_bought) AND address = punks);

-- 2. Export logs, one directory per 1M blocks (partition pruning makes each iteration cheap).
--    No ORDER BY: BigQuery would funnel each partition through one worker; the loader
--    sorts a directory by (block_number, log_index) before COPY instead.
-- From export_end, not from the extract's newest kept log: the loader requires
-- a logs/part=NNN directory (a zero-row file is fine) for every partition up to
-- the manifest's blocks.last, so a terminal partition without NFT events must
-- still be exported.
SET max_part = DIV(export_end, 1000000);
WHILE part <= max_part DO
  EXECUTE IMMEDIATE FORMAT("""
    EXPORT DATA OPTIONS (
      uri = '%s/logs/part=%03d/logs-*.parquet',
      format = 'PARQUET', compression = 'SNAPPY', overwrite = true)
    AS SELECT * FROM `indexer-eth-logs.eth_warehouse.logs`
       WHERE block_number BETWEEN %d AND %d
  """, bucket, part, part * 1000000, part * 1000000 + 999999);
  SET part = part + 1;
END WHILE;

-- 3. Blocks: number, hash, unix timestamp (scans ~3 GB).
EXECUTE IMMEDIATE FORMAT("""
  EXPORT DATA OPTIONS (
    uri = '%s/blocks/blocks-*.parquet',
    format = 'PARQUET', compression = 'SNAPPY', overwrite = true)
  AS SELECT number, FROM_HEX(SUBSTR(`hash`, 3)) AS block_hash, UNIX_SECONDS(`timestamp`) AS ts  -- hash/timestamp are reserved words
     FROM `bigquery-public-data.crypto_ethereum.blocks`
     WHERE number <= %d
""", bucket, export_end);

-- export_end is the manifest's blocks.last; record it with the run.
SELECT export_end;

-- 4. Sizing numbers, all from the materialized extract table.
CREATE OR REPLACE TABLE `indexer-eth-logs.eth_warehouse.stats_by_year_event` AS
SELECT
  EXTRACT(YEAR FROM block_timestamp) AS yr,
  CONCAT('0x', TO_HEX(topic0))       AS topic0,
  COUNT(*)                           AS logs,
  SUM(LENGTH(data))                  AS data_bytes,
  AVG(LENGTH(data))                  AS avg_data_bytes,
  MAX(LENGTH(data))                  AS max_data_bytes
FROM `indexer-eth-logs.eth_warehouse.logs`
GROUP BY yr, topic0;

CREATE OR REPLACE TABLE `indexer-eth-logs.eth_warehouse.stats_totals` AS
SELECT
  COUNT(*)                           AS logs,
  SUM(LENGTH(data))                  AS data_bytes,
  COUNT(DISTINCT address)            AS contracts,
  COUNT(DISTINCT topic1)             AS distinct_topic1,
  COUNT(DISTINCT topic2)             AS distinct_topic2,
  COUNT(DISTINCT topic3)             AS distinct_topic3,
  MIN(block_number)                  AS first_block,
  MAX(block_number)                  AS last_block,
  (SELECT MAX(c) FROM (SELECT COUNT(*) AS c FROM `indexer-eth-logs.eth_warehouse.logs` GROUP BY block_number)) AS densest_block_logs,
  (SELECT COUNT(*) FROM `indexer-eth-logs.eth_warehouse.logs`
     WHERE block_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)) AS logs_last_30d
FROM `indexer-eth-logs.eth_warehouse.logs`;

SELECT * FROM `indexer-eth-logs.eth_warehouse.stats_totals`;
