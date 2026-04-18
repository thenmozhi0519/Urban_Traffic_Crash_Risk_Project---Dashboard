import requests
import json
import os
import time
import logging
from datetime import datetime

# ================= CONFIG =================
API_ENDPOINT = "https://data.cityofchicago.org/resource/85ca-t3if.json"

BATCH_SIZE = int(os.getenv("BATCH_SIZE", 1000))
SLEEP_TIME = 1
MAX_RETRIES = 3

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(ROOT_DIR, "../data_lake/bronze/crashes_partitioned/")
STATE_FILE = os.path.join(ROOT_DIR, "last_timestamp.txt")

os.makedirs(DATA_PATH, exist_ok=True)

# ================= LOGGING =================
logging.basicConfig(
    filename=os.path.join(ROOT_DIR, "chicago_ingestion.log"),
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

# ================= STATE =================
def read_last_timestamp():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            return f.read().strip()
    return None


def write_last_timestamp(ts):
    with open(STATE_FILE, "w") as f:
        f.write(ts)


# ================= API URL =================
def build_url(last_ts):
    query = f"$limit={BATCH_SIZE}&$order=crash_date"

    if last_ts:
        query += f"&$where=crash_date > '{last_ts}'"

    return f"{API_ENDPOINT}?{query}"


# ================= FETCH =================
def fetch_data():
    last_ts = read_last_timestamp()
    print("Last timestamp:", last_ts)

    while True:
        url = build_url(last_ts)
        print("Fetching:", url)

        records = None

        # 🔁 Retry logic
        for attempt in range(MAX_RETRIES):
            try:
                response = requests.get(url, timeout=20)
                response.raise_for_status()
                records = response.json()
                break
            except Exception as e:
                logging.warning(f"Retry {attempt+1} failed: {e}")
                time.sleep(2)

        if records is None:
            logging.error("All retries failed")
            return False

        if not records:
            print("No new data")
            break

        # ================= CLEAN RAW (safe) =================
        cleaned_records = []

        for rec in records:
            try:
                rec["ingestion_time"] = str(datetime.now())
                rec["source"] = "chicago_api"
                rec["batch_id"] = str(int(time.time()))

                # ensure crash_date exists
                if "crash_date" not in rec:
                    continue

                cleaned_records.append(rec)

            except Exception as err:
                logging.warning(f"Skipping bad record: {err}")

        # ================= SAVE =================
        today = datetime.now().strftime("%Y-%m-%d")
        folder = os.path.join(DATA_PATH, today)
        os.makedirs(folder, exist_ok=True)

        file_name = f"crash_{int(time.time())}.json"
        file_path = os.path.join(folder, file_name)

        with open(file_path, "w") as f:
            json.dump(cleaned_records, f, indent=2)

        print(f"Saved {len(cleaned_records)} records")
        logging.info(f"Saved {len(cleaned_records)} records")

        # ================= UPDATE STATE =================
        last_ts = cleaned_records[-1].get("crash_date", last_ts)
        write_last_timestamp(last_ts)

        time.sleep(SLEEP_TIME)

    return True


# ================= MAIN =================
if __name__ == "__main__":
    print("Starting Chicago Bronze Ingestion")

    try:
        status = fetch_data()

        if status:
            print("Completed Successfully")
            logging.info("Job completed")
        else:
            print("Job Failed")
            logging.error("Job failed")

    except Exception as e:
        print("Fatal Error:", e)
        logging.error(f"Fatal error: {e}")