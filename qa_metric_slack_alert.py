import sys
import os
import snowflake.connector
import pandas as pd
from datetime import datetime
import yaml

from dotenv import load_dotenv
import os

load_dotenv()  # loads from .env

def execute_sql_and_fetch(cursor, sql_content, replacements, sql_file):
    """Replace placeholders, execute multiple SQL statements, and return DataFrame."""
    # Replace placeholders like {{DB}}, {{SCHEMA1}}, etc.
    for key, value in replacements.items():
        sql_content = sql_content.replace(f"{{{{{key}}}}}", value)

    # Split file into individual SQL statements
    statements = [s.strip() for s in sql_content.split(';') if s.strip()]
    all_dfs = []

    for i, stmt in enumerate(statements, start=1):
        try:
            cursor.execute(stmt)
            if cursor.description:  # Only SELECT-type queries return results
                df = cursor.fetch_pandas_all()
                df["sql_statement_index"] = i
                df["source_sql"] = sql_file
                all_dfs.append(df)
            else:
                print(f"   ⚙️  Statement {i}: executed successfully (no result set)")
        except Exception as inner_e:
            snippet = stmt[:120].replace('\n', ' ')
            print(f"   ⚠️ Substatement {i} failed in {sql_file} → {inner_e} | SQL: {snippet}")

    # Merge all collected DataFrames from this file
    if all_dfs:
        return pd.concat(all_dfs, ignore_index=True)
    return pd.DataFrame()


def main(db_name, schema1, schema2, review_suffix, latest_suffix, fabric, email):
    print(f"🚀 Running QA Metric + Slack Alert for {db_name}.{schema1} (fabric={fabric})")

    # ✅ Create output folder
    output_dir = "qa_results"
    os.makedirs(output_dir, exist_ok=True)
    output_file = os.path.join(output_dir, f"{db_name}_{schema1}.csv")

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

    try:
        # ✅ Identify the correct SQL folder based on fabric
        fabric_path = os.path.join("sql", "fabric", fabric.lower())
        if not os.path.exists(fabric_path):
            print(f"❌ Fabric path not found: {fabric_path}")
            return

        sql_files = ["qa_rowcount.sql", "qa_date_range.sql", "qa_duplicate.sql"]
        combined_df = pd.DataFrame()

        replacements = {
            "DB": db_name,
            "SCHEMA1": schema1,
            "SCHEMA2": schema2,
            "REVIEW_SUFFIX": review_suffix,
            "LATEST_SUFFIX": latest_suffix
        }

        # ✅ Execute all three SQL files and merge results
        for sql_file in sql_files:
            sql_path = os.path.join(fabric_path, sql_file)
            if not os.path.exists(sql_path):
                print(f"⚠️ Missing SQL file: {sql_path}")
                continue

            print(f"▶️ Executing {fabric}/{sql_file} ...")
            with open(sql_path, "r") as f:
                sql_content = f.read()

            df = execute_sql_and_fetch(sf_cur, sql_content, replacements, sql_file)
            if df is not None and not df.empty:
                combined_df = pd.concat([combined_df, df], ignore_index=True)
                print(f"   ✅ {sql_file} executed successfully → {len(df)} rows")
            else:
                print(f"   ⚠️ {sql_file} returned no data")

        # ✅ Write combined CSV
        if not combined_df.empty:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            combined_df["qa_run_timestamp"] = timestamp
            combined_df.to_csv(output_file, index=False)
            print(f"📊 Combined QA result saved: {output_file}")

            # ------------------------------------
            # 📊 Metric Evaluation & Alert Capture
            # ------------------------------------
            try:
                qa_results_dir = "qa_results"
                metric_results_dir = "qa_metric_results"
                os.makedirs(metric_results_dir, exist_ok=True)

                # Group by DB+Schema to handle multiple QA outputs (if any)
                key = f"{db_name}_{schema1}"
                detail_df = combined_df.copy()

                alerts = []

                # --- Helper functions ---
                def _resolve_result_table_name(row, default_key):
                    cand = row.get('TABLE_NAME') or row.get('table_name') or row.get('TABLE') or row.get('tablename')
                    if cand and isinstance(cand, str) and cand.strip():
                        return cand
                    return default_key

                def _friendly_table_label(name):
                    try:
                        return name.replace('_', ' ').strip()
                    except Exception:
                        return str(name)

                stale_buckets = {
                    "INPATIENT DATE": {"latest": None, "previous": None},
                    "NON_INPATIENT SERVICE DATE": {"latest": None, "previous": None},
                    "SERVICE LINE DATE": {"latest": None, "previous": None},
                    "SERVICE DATE": {"latest": None, "previous": None},
                    "RX FILL DATE": {"latest": None, "previous": None},
                }

                def _assign_stale_value(test_label, result_val):
                    if not isinstance(test_label, str):
                        return
                    t = test_label.upper()
                    try:
                        d = pd.to_datetime(result_val, errors='coerce')
                        d = d.date() if pd.notnull(d) else None
                    except Exception:
                        d = None
                    if d is None:
                        return

                    is_latest = "LATEST" in t
                    is_previous = ("PREVIOUS" in t) or ("(PREVIOUS)" in t)

                    if "INPATIENT" in t and "DATE" in t:
                        bucket = "INPATIENT DATE"
                    elif "NON_INPATIENT" in t and "SERVICE_DATE" in t:
                        bucket = "NON_INPATIENT SERVICE DATE"
                    elif ("SERVICE_LINE" in t or "SERVICE LINE" in t) and "DATE" in t:
                        bucket = "SERVICE LINE DATE"
                    elif "FILL_DATE" in t:
                        bucket = "RX FILL DATE"
                    elif "SERVICE_DATE" in t:
                        bucket = "SERVICE DATE"
                    else:
                        return

                    if is_latest:
                        stale_buckets[bucket]["latest"] = d
                    elif is_previous:
                        stale_buckets[bucket]["previous"] = d

                # Collect stale-date inputs
                for _, r in detail_df.iterrows():
                    _assign_stale_value(r.get('TEST'), r.get('RESULT'))

                # Evaluate stale per bucket
                for bucket, vals in stale_buckets.items():
                    latest, prev = vals["latest"], vals["previous"]
                    if latest and prev and latest == prev:
                        alerts.append({
                            "alert_type": f"{bucket} STALE",
                            "message": f"{bucket} SAME → {latest}",
                            "table_name": bucket,
                            "timestamp": datetime.now()
                        })

                def _map_dupe_col_to_table(col_name):
                    cu = str(col_name).upper()
                    if "NON_INPATIENT" in cu: return "NON_INPATIENT_EVENTS"
                    if "INPATIENT" in cu: return "INPATIENT_EVENTS"
                    if "RX" in cu or "PHARMACY" in cu: return "PHARMACY_EVENTS"
                    if "HEADERS" in cu: return "MEDICAL_HEADERS"
                    if "SERVICE_LINES" in cu or "SERVICE_LINE" in cu: return "MEDICAL_SERVICE_LINES"
                    if "MEDICAL" in cu: return "MEDICAL_EVENTS"
                    return None

                dup_pct_cols = [c for c in detail_df.columns if isinstance(c, str) and c.upper().endswith("DUPLICATE_PERCENTAGE")]
                for col in dup_pct_cols:
                    detail_df[col] = pd.to_numeric(detail_df[col], errors='coerce')
                    dup_rows = detail_df[detail_df[col] > 0]
                    for _, r in dup_rows.iterrows():
                        pct = r[col]
                        mapped_tbl = _map_dupe_col_to_table(col)
                        table_for_row = mapped_tbl or _resolve_result_table_name(r, key)
                        alerts.append({
                            "alert_type": f"{table_for_row} DUPLICATES",
                            "message": f"Duplicates detected -> {pct:.2f}%",
                            "table_name": table_for_row,
                            "timestamp": datetime.now()
                        })

                delta_cols = [("ROW_DELTA_PCT", "ROW DELTA"), ("PATIENT_DELTA_PCT", "PATIENT DELTA")]
                DELTA_THRESHOLD = 5  # adjust as needed

                for col, base_alert_type in delta_cols:
                    if col in detail_df.columns:
                        detail_df[col] = pd.to_numeric(detail_df[col], errors='coerce')
                        delta = detail_df[detail_df[col].abs() > DELTA_THRESHOLD]
                        for _, r in delta.iterrows():
                            table_for_row = _resolve_result_table_name(r, key)
                            alerts.append({
                                "alert_type": f"{table_for_row} {base_alert_type}",
                                "message": f"{_friendly_table_label(table_for_row)} {base_alert_type.lower()} > ±{DELTA_THRESHOLD}% → {r[col]:.2f}%",
                                "table_name": table_for_row,
                                "timestamp": datetime.now()
                            })

                # 🚨 Write metric alert CSV if needed
                if alerts:
                    metric_path = os.path.join(metric_results_dir, f"metric_{key}.csv")
                    pd.DataFrame(alerts).to_csv(metric_path, index=False)
                    print(f"🚨 Metric alerts generated → {metric_path}")
                else:
                    print(f"✅ No metric alerts for {key}")

            except Exception as metric_err:
                print(f"⚠️ Metric generation failed: {metric_err}")
        else:
            print("⚠️ No data collected from SQL executions.")

        # ✅ Slack notification placeholder
        print(f"💬 Sending Slack alert to {email} (simulated)")
        print(f"✅ Completed QA Metric + Slack Alert for {db_name}.{schema1}")

    except Exception as e:
        print(f"❌ Error during QA metric generation: {e}")

    finally:
        sf_cur.close()
        sf_conn.close()
        print("✅ Snowflake connection closed.")


# -------------------------
# Slack Integration Section
# -------------------------
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

SLACK_BOT_TOKEN = os.getenv("SLACK_TOKEN")
SLACK_QA_CHANNEL = "C09RPFS0D16"       # QA Report Channel ID
SLACK_METRIC_CHANNEL = "C09QYKJCA4S"   # Metric Report Channel ID

client = WebClient(token=SLACK_BOT_TOKEN)

def load_user_map(yaml_path="slack_user_map.yaml"):
    try:
        with open(yaml_path, "r") as f:
            data = yaml.safe_load(f)
            return data.get("users", {})
    except Exception as e:
        print(f"⚠️ Could not load Slack user mapping: {e}")
        return {}

user_map = load_user_map()


def send_slack_message(schema_name, qa_file, metric_file=None, user_email=None):
    """Send QA + Metric report to Slack"""
    try:
        # Tag user
        user_tag = ""
        if user_email:
            slack_user_id = user_map.get(user_email)
            if slack_user_id:
                user_tag = f"<@{slack_user_id}>"
            else:
                print(f"⚠️ No Slack mapping for {user_email}")
                user_tag = f"({user_email})"

        # --- QA Message ---
        qa_blocks = [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f"QA Report Summary – {schema_name}"}
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"{user_tag}\n*Schema:* `{schema_name}`\nQA Summary successfully generated. 📊"}
            }
        ]
        client.chat_postMessage(channel=SLACK_QA_CHANNEL, blocks=qa_blocks)
        print(f"✅ Sent QA message for {schema_name}")

        if os.path.exists(qa_file):
            client.files_upload_v2(
                channel=SLACK_QA_CHANNEL,
                file=qa_file,
                title=os.path.basename(qa_file),
                initial_comment=f"📎 QA Report for `{schema_name}`"
            )
            print(f"📤 Uploaded QA file: {qa_file}")
        else:
            print(f"⚠️ QA file not found: {qa_file}")

        # --- Metric Message (optional) ---
        if metric_file and os.path.exists(metric_file):
            metric_blocks = [
                {
                    "type": "header",
                    "text": {"type": "plain_text", "text": f"Metric Report – {schema_name}"}
                },
                {
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"{user_tag}\nMetrics generated for `{schema_name}`. 📈 Please review the attached report."}
                }
            ]
            client.chat_postMessage(channel=SLACK_METRIC_CHANNEL, blocks=metric_blocks)
            client.files_upload_v2(
                channel=SLACK_METRIC_CHANNEL,
                file=metric_file,
                title=os.path.basename(metric_file),
                initial_comment=f"📈 Metric Report for `{schema_name}`"
            )
            print(f"📤 Uploaded Metric file: {metric_file}")
        else:
            print("✅ No metric file found to upload")

    except SlackApiError as e:
        print(f"⚠️ Slack message failed for {schema_name}: {e.response.get('error')}")

if __name__ == "__main__":
    if len(sys.argv) < 8:
        print("❌ Missing arguments. Usage:")
        print("   python qa_metric_slack_alert.py <DB> <SCHEMA1> <SCHEMA2> <REVIEW_SUFFIX> <LATEST_SUFFIX> <FABRIC> <EMAIL>")
        sys.exit(1)

    db_name = sys.argv[1]
    schema1 = sys.argv[2]
    schema2 = sys.argv[3]
    review_suffix = sys.argv[4]
    latest_suffix = sys.argv[5]
    fabric = sys.argv[6]
    email = sys.argv[7]

    main(db_name, schema1, schema2, review_suffix, latest_suffix, fabric, email)

    # -----------------------------
# 📤 After QA: Send Slack Notifications
# -----------------------------
try:
    qa_file = f"qa_results/{db_name}_{schema1}.csv"
    metric_file = f"qa_metric_results/metric_{db_name}_{schema1}.csv"  # Corrected path

    if not os.path.exists(qa_file) and not os.path.exists(metric_file):
        print(f"⚠️ No QA or Metric CSVs found for {db_name}.{schema1} — skipping Slack notification.")
    else:
        send_slack_message(
            schema_name=f"{db_name}.{schema1}",
            qa_file=qa_file,
            metric_file=metric_file if os.path.exists(metric_file) else None,
            user_email=email
        )
        print(f"✅ Slack message sent successfully for {db_name}.{schema1}")
except Exception as e:
    print(f"⚠️ Slack upload failed for {db_name}.{schema1}: {e}")
