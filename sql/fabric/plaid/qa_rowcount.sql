CALL TEM_SANDBOX.SARAVANAN.COMPUTE_COUNTS_TOKEN_PLAID('{{DB}}', '{{SCHEMA1}}', '{{SCHEMA2}}', '{{REVIEW_SUFFIX}}', '{{LATEST_SUFFIX}}');

SELECT
  table_name,
  version,

  -- Row count and deltas
  row_count,
  TRY_TO_NUMBER(row_count) 
    - LEAD(TRY_TO_NUMBER(row_count)) OVER (PARTITION BY table_name ORDER BY version ASC) AS row_delta,
  ROUND(
    (TRY_TO_NUMBER(row_count) 
      - LEAD(TRY_TO_NUMBER(row_count)) OVER (PARTITION BY table_name ORDER BY version ASC))
    / NULLIF(LEAD(TRY_TO_NUMBER(row_count)) OVER (PARTITION BY table_name ORDER BY version ASC), 0) * 100, 2
  ) AS row_delta_pct,

  -- Patient count and deltas
  patient_count,
  TRY_TO_NUMBER(patient_count) 
    - LEAD(TRY_TO_NUMBER(patient_count)) OVER (PARTITION BY table_name ORDER BY version ASC) AS patient_delta,
  ROUND(
    (TRY_TO_NUMBER(patient_count) 
      - LEAD(TRY_TO_NUMBER(patient_count)) OVER (PARTITION BY table_name ORDER BY version ASC))
    / NULLIF(LEAD(TRY_TO_NUMBER(patient_count)) OVER (PARTITION BY table_name ORDER BY version ASC), 0) * 100, 2
  ) AS patient_delta_pct

FROM TEM_SANDBOX.SARAVANAN.RESULTS
ORDER BY table_name, version;