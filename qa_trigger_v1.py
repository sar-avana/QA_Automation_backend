import psycopg2
import snowflake.connector
import yaml
import re
import json
import os
import subprocess

# -----------------------------
# Helper functions
# -----------------------------
def parse_table_info(table_info_raw):
    parts = table_info_raw.split(".") if table_info_raw else []
    return {"schema": parts[1] if len(parts) > 1 else None}

def _extract_date_suffix_from_table_info(table_info):
    """
    table_info: dict or JSON string like 
    '{"PROVIDERS": "DB.SCHEMA.PROVIDERS_20251104", ...}'
    Returns the date suffix from the first table in the dict
    """
    try:
        # If string, convert to dict
        if isinstance(table_info, str):
            table_info = json.loads(table_info)
        if isinstance(table_info, dict):
            for value in table_info.values():
                # Extract the part after last underscore (8 digits)
                date_match = re.search(r"_(\d{8})$", value)
                if date_match:
                    return date_match.group(1)
    except Exception:
        pass
    return None

def get_suffixes_and_schemas_from_metadata_rows(metadata_rows):
    """
    Returns review_suffix, latest_suffix, review_schema, latest_schema
    based on QA -> Complete row logic
    """
    if not metadata_rows:
        raise ValueError("Empty metadata_rows")

    normalized = []
    for r in metadata_rows:
        cohort_id = r[0] if len(r) > 0 else None
        status = r[1] if len(r) > 1 else None
        table_info_raw = r[2] if len(r) > 2 else None
        table_info = parse_table_info(table_info_raw) if table_info_raw else {}
        normalized.append({
            "cohort_id": cohort_id,
            "status": str(status).strip() if status else "",
            "table_info_raw": table_info_raw,
            "table_info": table_info
        })

    # Find first QA row
    review_row_idx = None
    for i, row in enumerate(normalized):
        if row["status"] == "QA":
            review_row_idx = i
            break

    if review_row_idx is None:
        raise ValueError("No QA row found in metadata_rows")

    review_row = normalized[review_row_idx]
    review_suffix = _extract_date_suffix_from_table_info(review_row["table_info"])
    if not review_suffix:
        review_suffix = _extract_date_suffix_from_table_info(review_row["table_info_raw"])

    latest_suffix = None
    latest_row_raw = None

    # Find next Complete row after QA
    for j in range(review_row_idx + 1, len(normalized)):
        candidate = normalized[j]
        if candidate["status"].lower() == "complete":
            latest_suffix = _extract_date_suffix_from_table_info(candidate["table_info"])
            if not latest_suffix:
                latest_suffix = _extract_date_suffix_from_table_info(candidate["table_info_raw"])
            latest_row_raw = candidate["table_info_raw"]
            break

    review_schema = None
    latest_schema = None
    try:
        if review_row["table_info_raw"]:
            parts = str(review_row["table_info_raw"]).split(".")
            if len(parts) >= 3:
                review_schema = parts[1].strip()
    except Exception:
        review_schema = None

    try:
        if latest_row_raw:
            parts = str(latest_row_raw).split(".")
            if len(parts) >= 3:
                latest_schema = parts[1].strip()
    except Exception:
        latest_schema = review_schema

    if not latest_schema:
        latest_schema = review_schema

    print(f"   → REVIEW_SUFFIX={review_suffix}, LATEST_SUFFIX={latest_suffix}")
    print(f"   → SCHEMA1={review_schema}, SCHEMA2={latest_schema}")

    return review_suffix, latest_suffix, review_schema, latest_schema

# -----------------------------
# Load Snowflake Config
# -----------------------------
with open("sf_config.yaml", "r") as f:
    sf_conf = yaml.safe_load(f)['snowflake']

sf_conn = snowflake.connector.connect(
    account=sf_conf['account'],
    user=sf_conf['user'],
    warehouse=sf_conf['warehouse'],
    role=sf_conf['role'],
    authenticator=sf_conf['authenticator']
)
sf_cur = sf_conn.cursor()
print("✅ Snowflake SSO Login Successful!")

# -----------------------------
# Postgres Connection
# -----------------------------
PG_HOST = "localhost"
PG_PORT = 5432
PG_DB = "qa_config_db"
PG_USER = "qa_user"
PG_PASSWORD = "qa_password"

pg_conn = psycopg2.connect(
    host=PG_HOST,
    port=PG_PORT,
    dbname=PG_DB,
    user=PG_USER,
    password=PG_PASSWORD
)
pg_cur = pg_conn.cursor()
print("✅ Postgres connection established successfully!")

# -----------------------------
# Main workflow
# -----------------------------
pg_cur.execute("""
    SELECT id, db_name, schema_name, fabric, ta, status, email
    FROM qa_configs
""")
rows = pg_cur.fetchall()

for row in rows:
    row_id, db_name, schema_name, fabric, ta, status, email = row

    # Build SF query
    if schema_name:
        match = re.search(r'COHORT_(\d+)', schema_name)
        cohort_number = match.group(1) if match else None
        if cohort_number:
            sf_query = f"""
                SELECT cohort_id, status, table_info
                FROM {db_name}.internal.cohort_metadata
                WHERE cohort_id = '{cohort_number}'
                ORDER BY run_start_time DESC
            """
        else:
            sf_query = None
    elif ta:
        sf_query = f"""
            SELECT cohort_id, status, table_info
            FROM {db_name}.internal.cohort_metadata
            WHERE name ILIKE '%{ta}%'
            ORDER BY run_start_time DESC
        """
    else:
        sf_query = f"""
            SELECT cohort_id, status, table_info
            FROM {db_name}.internal.cohort_metadata
            ORDER BY run_start_time DESC
        """

    if not sf_query:
        continue

    # Execute SF query
    sf_cur.execute(sf_query)
    metadata_rows = sf_cur.fetchall()

    if not metadata_rows:
        print(f"⚠️ No metadata rows found for {db_name}.{schema_name}")
        continue

    first_row_status = metadata_rows[0][1].strip() if metadata_rows[0][1] else None

    # -----------------------------
    # Workflow based on Postgres status
    # -----------------------------
    status = status.strip() if status else ""  # normalize empty/NULL

    if status == "QA":
        if first_row_status.upper() == "QA":
            print(f"⏭ {db_name}.{schema_name}: QA already completed, skipping")
        elif first_row_status.upper() in ["Complete", "Processing", "Error"]:
            try:
                pg_cur.execute("""
                    UPDATE qa_configs
                    SET status = %s
                    WHERE id = %s
                """, (first_row_status.upper(), row_id))
                pg_conn.commit()
                print(f"✅ {db_name}.{schema_name}: Updated status to {first_row_status.upper()}")
            except Exception as e:
                print(f"⚠️ Failed to update Postgres for {db_name}.{schema_name}: {e}")

    elif status in ["Complete", "Processing", "ERROR", ""]:  # including empty status
        if first_row_status == "QA":
            try:
                review_suffix, latest_suffix, schema1, schema2 = get_suffixes_and_schemas_from_metadata_rows(metadata_rows)

                # --- Correctly extract date suffix from table_info ---
                qa_row = metadata_rows[0]  # first row is QA
                qa_table_info = qa_row[2] if len(qa_row) > 2 else {}
                review_suffix = _extract_date_suffix_from_table_info(qa_table_info)

                # find next Complete row for latest_suffix
                latest_suffix = None
                for row_meta in metadata_rows[1:]:
                    if row_meta[1].strip().lower() == "complete":
                        latest_suffix = _extract_date_suffix_from_table_info(row_meta[2])
                        break

                print(f"   → REVIEW_SUFFIX={review_suffix}, LATEST_SUFFIX={latest_suffix}")
                print(f"   → SCHEMA1={schema1}, SCHEMA2={schema2}")

                # Trigger QA metric + Slack alert module
                print("🚀 Triggering QA Metric + Slack Alert script...")

                try:
                    # Run the script
                    subprocess.run([
                        "python3", "qa_metric_slack_alert.py",
                        db_name, schema1, schema2,
                        review_suffix, latest_suffix,
                        fabric, email
                    ], check=True)

                    # ✅ Check if expected output CSV is generated
                    expected_csv = f"{db_name}_{schema1}.csv"
                    output_dir = "qa_results"  # adjust if your CSVs are saved elsewhere
                    csv_path = os.path.join(output_dir, expected_csv)

                    if os.path.exists(csv_path):
                        # ✅ If file exists → update Postgres to QA
                        try:
                            pg_cur.execute("""
                                UPDATE qa_configs
                                SET status = %s
                                WHERE id = %s
                            """, ("QA", row_id))
                            pg_conn.commit()
                            print(f"✅ {db_name}.{schema1}: CSV found ({expected_csv}) → Status updated to QA")
                        except Exception as e:
                            print(f"⚠️ Failed to update Postgres status to QA for {db_name}.{schema1}: {e}")
                    else:
                        # 🚨 If CSV not found → mark as ERROR
                        print(f"🚨 Expected CSV not found ({expected_csv}) → marking as ERROR")
                        try:
                            pg_cur.execute("""
                                UPDATE qa_configs
                                SET status = %s
                                WHERE id = %s
                            """, ("ERROR", row_id))
                            pg_conn.commit()
                            print(f"🚨 {db_name}.{schema1}: Status updated to ERROR (CSV missing)")
                        except Exception as e2:
                            print(f"⚠️ Failed to update Postgres status to ERROR for {db_name}.{schema1}: {e2}")

                except subprocess.CalledProcessError as e:
                    # ❌ If QA script fails → update to ERROR
                    print(f"❌ qa_metric_slack_alert.py execution failed for {db_name}.{schema1}: {e}")
                    try:
                        pg_cur.execute("""
                            UPDATE qa_configs
                            SET status = %s
                            WHERE id = %s
                        """, ("ERROR", row_id))
                        pg_conn.commit()
                        print(f"🚨 {db_name}.{schema1}: Status updated to ERROR due to script failure")
                    except Exception as e2:
                        print(f"⚠️ Failed to update Postgres status to ERROR for {db_name}.{schema1}: {e2}")

            except Exception as e:
                print(f"⚠️ Error processing metadata rows for {db_name}.{schema_name}: {e}")
                continue
        else:
            try:
                pg_cur.execute("""
                    UPDATE qa_configs
                    SET status = %s
                    WHERE id = %s
                """, (first_row_status, row_id))
                pg_conn.commit()
                print(f"✅ {db_name}.{schema_name}: Updated status to {first_row_status}")
            except Exception as e:
                print(f"⚠️ Failed to update Postgres for {db_name}.{schema_name}: {e}")

# -----------------------------
# Cleanup
# -----------------------------
pg_cur.close()
pg_conn.close()
sf_cur.close()
sf_conn.close()
print("✅ Connections closed.")
