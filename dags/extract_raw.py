import pandas as pd
from sqlalchemy import create_engine, text
from datetime import datetime
import io

# DB Configuration
DB_URI = "postgresql://postgres:postgres@localhost:5432/Raw_data"
TABLE_NAME = "extraction.Raw_data"  # schema.table
CSV_PATH = '/data/2015.csv'
CHUNK_SIZE = 100000

def log(message):
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

def run():
    log("Connecting to database...")
    engine = create_engine(DB_URI)

    # Step 1: Prepare table
    log("Creating table with TEXT columns...")
    sample_chunk = pd.read_csv(CSV_PATH, nrows=100)
    columns = [f'"{col}" TEXT' for col in sample_chunk.columns]
    column_defs = ", ".join(columns)

    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {TABLE_NAME} CASCADE;"))
        conn.execute(text(f"CREATE TABLE {TABLE_NAME} ({column_defs});"))

    # Step 2: Load CSV in chunks using COPY
    log(f"Start loading data in chunks of {CHUNK_SIZE} rows...")

    for i, chunk in enumerate(pd.read_csv(CSV_PATH, chunksize=CHUNK_SIZE, dtype=str), start=1):
        chunk.fillna('', inplace=True)  # Optional: replace NaNs with empty string
        output = io.StringIO()
        chunk.to_csv(output, index=False, header=False)
        output.seek(0)

        conn = engine.raw_connection()
        try:
            cur = conn.cursor()
            cur.copy_expert(
                f"COPY {TABLE_NAME} FROM STDIN WITH (FORMAT CSV)",
                output
            )
            conn.commit()
            cur.close()
        finally:
            conn.close()


        log(f"Chunk {i} loaded: {len(chunk)} rows")

    log(" Raw data extraction completed.")

def main():
    run()

if __name__ == "__main__":
    run()