import pandas as pd
from sqlalchemy import create_engine, text
import datetime
import os
import time

# === CONFIGURATION ===
DB_URI = "postgresql+psycopg2://postgres:postgres@localhost:5432/Raw_data"
CHUNK_SIZE = 100000
MAX_RETRIES = 3
THRESHOLD_FAIL_PERCENT = 5
LOG_DIR = "logs"

def convert_types(df):
    try:
        if 'GENHLTH' in df.columns:
            df['GENHLTH'] = df['GENHLTH'].astype('Int64')
        return df
    except Exception as e:
        raise Exception(f"Type conversion failed: {e}")

def write_summary_log(log_text):
    os.makedirs(LOG_DIR, exist_ok=True)
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file_path = os.path.join(LOG_DIR, f"presentation_load_log_{timestamp}.txt")
    with open(log_file_path, "w") as f:
        f.write(log_text)
    print(f" Summary written to {log_file_path}")

def process_chunk(engine, query, attempt):
    try:
        df = pd.read_sql(query, engine)
        df = convert_types(df)
        df.to_sql("data_load", con=engine, schema="presentation",
                  if_exists='replace', index=False, method='multi')
        return len(df), 0
    except Exception as e:
        print(f" Attempt {attempt + 1} failed: {e}")
        return 0, 1

def main():
    print(" Starting load from staging to presentation...")

    engine = create_engine(DB_URI)
    conn = engine.connect()

    # Get total rows
    total_rows = conn.execute(text('SELECT COUNT(*) FROM transformation."Raw_data"')).scalar()
    print(f" Total rows to process: {total_rows}")

    inserted_rows = 0
    failed_chunks = 0

    for offset in range(0, total_rows, CHUNK_SIZE):
        print(f"\n Processing chunk at offset {offset}...")
        query = f"""
            SELECT * FROM transformation."Raw_data"
            OFFSET {offset} LIMIT {CHUNK_SIZE}
        """

        for attempt in range(MAX_RETRIES):
            rows, fail = process_chunk(engine, query, attempt)
            if fail == 0:
                inserted_rows += rows
                break
            else:
                time.sleep(2)  # brief wait before retry
        else:
            print(f"⚠️ Chunk at offset {offset} failed after {MAX_RETRIES} attempts.")
            failed_chunks += 1

    conn.close()

    # Summary
    total_chunks = (total_rows + CHUNK_SIZE - 1) // CHUNK_SIZE
    failed_rows = failed_chunks * CHUNK_SIZE
    fail_percent = (failed_rows / total_rows) * 100 if total_rows else 0
    alert_flag = "NO!!" if fail_percent > THRESHOLD_FAIL_PERCENT else "YES!!"
    now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    summary = (
        f"\n Health ETL - Load Presentation Summary\n"
        f"------------------------------------------\n"
        f"Timestamp            : {now}\n"
        f"Source Table         : staging_data.health_survey_staging\n"
        f"Target Table         : presentation_layer.health_survey\n"
        f"Total Rows Attempted : {total_rows}\n"
        f" Rows Loaded        : {inserted_rows}\n"
        f" Rows Failed        : {failed_rows}\n"
        f" Fail %             : {fail_percent:.2f}%\n"
        f"Chunks Failed         : {failed_chunks}/{total_chunks}\n"
        f"Status               : {alert_flag} {'ALERT: Fail rate too high!' if alert_flag == '⚠️' else 'OK'}\n"
    )

    print(summary)
    write_summary_log(summary)

def run():
    try:
        main()
    except Exception as e:
        print(f" Fatal error during load_presentation: {e}")

if __name__ == "__main__":
    run()