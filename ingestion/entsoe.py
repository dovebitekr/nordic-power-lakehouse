import os
import re
import sys
import requests
import xml.etree.ElementTree as ET
from pathlib import Path
import argparse
from dotenv import load_dotenv
from datetime import datetime
from dateutil.relativedelta import relativedelta
import time
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(filename)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from common.file_config import (
    BRONZE_DIR,
    GCP_PROJECT_ID,
    GCS_BUCKET_NAME,
    INITIALISE_END_DATE,
    INITIALISE_START_DATE,
    config,
)
from google.cloud import storage

load_dotenv(BASE_DIR / ".env")

TOKEN = os.getenv("ENTSOE_API_KEY")
if not TOKEN:
    raise ValueError("ENTSOE_API_KEY is missing in .env file.")

ENTSOE_CFG = config["entsoe"]

parser = argparse.ArgumentParser(description="Fetch ENTSO-E Day-Ahead Prices for Finland")
parser.add_argument(
    "--start",
    type=str,
    default=INITIALISE_START_DATE,
    help="Start date in YYYY-MM-DD format",
)
parser.add_argument(
    "--end",
    type=str,
    default=INITIALISE_END_DATE,
    help="End date in YYYY-MM-DD format",
)
parser.add_argument(
    "--overwrite",
    action="store_true",
    help="Re-download files even if they already exist locally",
)
parser.add_argument(
    "--skip-gcs",
    action="store_true",
    help="Save locally only without uploading to GCS",
)
args = parser.parse_args()

gcs_bucket = None if args.skip_gcs else storage.Client(project=GCP_PROJECT_ID).bucket(GCS_BUCKET_NAME)

out_dir = BRONZE_DIR / "entsoe/day_ahead_prices/FI"
out_dir.mkdir(parents=True, exist_ok=True)
ZONE = ENTSOE_CFG["zone"]
DOC_TYPE = ENTSOE_CFG["document_type"]
url = ENTSOE_CFG["base_url"]

# Parse start and end dates
current_start = datetime.strptime(args.start, "%Y-%m-%d")
global_end = datetime.strptime(args.end, "%Y-%m-%d")
failed_periods = 0

# Loop month by month
while current_start < global_end:
    current_end = min(current_start + relativedelta(months=1), global_end)
    start_str = current_start.strftime("%Y-%m-%d")
    end_str = current_end.strftime("%Y-%m-%d")
    p_start = current_start.strftime("%Y%m%d0000")
    p_end = current_end.strftime("%Y%m%d0000")
    file_name = f"FI_{p_start}_{p_end}.xml"
    out_path = out_dir / file_name

    if out_path.exists() and out_path.stat().st_size > 0 and not args.overwrite:
        logging.info("Skipping existing file: %s", file_name)
        current_start = current_end
        continue

    logging.info("Processing period: %s to %s", start_str, end_str)

    params = {
        "securityToken": TOKEN,
        "documentType": DOC_TYPE,
        "in_Domain": ZONE,
        "out_Domain": ZONE,
        "periodStart": p_start,
        "periodEnd": p_end,
    }
    logging.info("Fetching price records from %s to %s", p_start, p_end)

    r = None
    for attempt in range(1, 4):
        try:
            r = requests.get(url, params=params, timeout=30)
            if r.status_code == 200:
                break
            logging.warning("Retry attempt: HTTP %s, waiting %s seconds", r.status_code, attempt * 2)
            time.sleep(attempt * 2)
        except requests.RequestException as e:
            safe_err = re.sub(r"securityToken=[^&\s]+", "securityToken=REDACTED", str(e))
            logging.warning("Network error on attempt: %s, waiting %s seconds", safe_err, attempt * 2)
            time.sleep(attempt * 2)

    if r is not None and r.status_code == 200:
        root = ET.fromstring(r.content)
        ns = {"n": root.tag.split("}")[0].strip("{")}
        if not root.findall("n:TimeSeries", ns):
            reason = root.find(".//n:Reason/n:text", ns)
            msg = reason.text if reason is not None else "Unknown empty response"
            logging.error("No time series data found for %s to %s: %s", start_str, end_str, msg)
            failed_periods += 1
        else:
            out_path.write_bytes(r.content)
            logging.info("Saved payload to %s", file_name)
            if gcs_bucket is not None:
                gcs_path = f"bronze/entsoe/day_ahead_prices/{file_name}"
                gcs_bucket.blob(gcs_path).upload_from_filename(str(out_path))
                logging.info("Uploaded to gs://%s/%s", gcs_bucket.name, gcs_path)
    else:
        status = r.status_code if r is not None else "No response"
        logging.error("Failed request for %s to %s with status: %s", start_str, end_str, status)
        failed_periods += 1

    # Throttle requests to respect API limits
    time.sleep(2.0)

    # Move to next month
    current_start = current_end

if failed_periods > 0:
    logging.error("Ingestion finished with %s failed periods", failed_periods)
    sys.exit(1)

logging.info("Completed ingestion pipeline successfully")
