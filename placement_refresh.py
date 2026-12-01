import os
import re
import csv
import json
import logging
import tempfile
from pathlib import Path

import requests
import gspread

from google.cloud import bigquery
from google.oauth2 import service_account
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# ==========================================
# CONFIGURATION
# ==========================================

PROJECT_ID = "masterclass-automation-503806"
DATASET_ID = "placement_analytics"

METABASE_URL = (
    "https://metabase-lierhfgoeiwhr.newtonschool.co"
)

METABASE_API_KEY = os.environ["METABASE_API_KEY"]

SPREADSHEET_ID = (
    "1RXlFA9wazyuh4VlTFhnsLmP_oPMpqN6OgBNu5bkdip0"
)

CARDS = [
    {
        "card_id": 14173,
        "table": "referrals_with_status",
        "sheet": "Referrals with Status",
        "columns": 16
    },
    {
        "card_id": 14174,
        "table": "company_rounds_details",
        "sheet": "Company Rounds Details",
        "columns": 43
    },
    {
        "card_id": 14175,
        "table": "zero_referrals",
        "sheet": "Zero Referrals",
        "columns": 17
    }
]

SHEETS_MODE = os.getenv("SHEETS_MODE", "connected")

MAX_SHEET_CELLS = 10_000_000
CHUNK_SIZE = 500

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ==========================================
# GOOGLE AUTHENTICATION
# ==========================================

credentials = (
    service_account.Credentials.from_service_account_info(
        json.loads(
            os.environ["GCP_SERVICE_ACCOUNT_JSON"]
        ),
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform",
            "https://www.googleapis.com/auth/spreadsheets"
        ]
    )
)

bq_client = bigquery.Client(
    project=PROJECT_ID,
    credentials=credentials
)

gs_client = gspread.authorize(credentials)


# ==========================================
# METABASE SESSION
# ==========================================

session = requests.Session()

session.headers.update({
    "X-API-Key": METABASE_API_KEY
})

retry = Retry(
    total=3,
    backoff_factor=3,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["POST"],
    respect_retry_after_header=True
)

session.mount(
    "https://",
    HTTPAdapter(max_retries=retry)
)


# ==========================================
# BIGQUERY COLUMN NORMALIZATION
# ==========================================

def normalize_columns(headers):

    used = set()
    result = []

    for header in headers:

        base = re.sub(
            r"[^a-z0-9_]+",
            "_",
            header.lower().strip()
        ).strip("_")

        if not base:
            base = "column"

        if base[0].isdigit():
            base = f"col_{base}"

        base = base[:280]

        name = base
        suffix = 2

        while name in used:
            name = f"{base}_{suffix}"
            suffix += 1

        used.add(name)
        result.append(name)

    return result


# ==========================================
# FETCH METABASE DATA
# ==========================================

def fetch_card(card, directory):

    card_id = card["card_id"]

    logger.info(
        "Fetching Metabase card %s",
        card_id
    )

    path = Path(directory) / f"{card_id}.csv"

    url = (
        f"{METABASE_URL}/api/card/"
        f"{card_id}/query/csv"
    )

    with session.post(
        url,
        data={"parameters": "[]"},
        timeout=(30, 900),
        stream=True
    ) as response:

        response.raise_for_status()

        with open(path, "wb") as file:

            for chunk in response.iter_content(
                chunk_size=1024 * 1024
            ):
                if chunk:
                    file.write(chunk)

    with open(
        path,
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)
        headers = next(reader, None)

        if not headers:
            raise RuntimeError(
                f"No headers returned for card {card_id}"
            )

        if len(headers) != card["columns"]:
            raise RuntimeError(
                f"Unexpected column count for {card_id}: "
                f"{len(headers)}"
            )

        row_count = 0

        for row in reader:

            if len(row) != len(headers):
                raise RuntimeError(
                    f"Malformed CSV in card {card_id}"
                )

            row_count += 1

    if row_count == 0:

        if os.getenv("ALLOW_EMPTY_EXPORTS") != "true":

            raise RuntimeError(
                f"Card {card_id} returned zero rows. "
                "Overwrite blocked."
            )

    logger.info(
        "Card %s fetched: %s rows, %s columns",
        card_id,
        row_count,
        len(headers)
    )

    return {
        **card,
        "path": path,
        "headers": headers,
        "row_count": row_count
    }


# ==========================================
# UPLOAD TO BIGQUERY
# ==========================================

def upload_bigquery(export):

    table_id = (
        f"{PROJECT_ID}.{DATASET_ID}."
        f"{export['table']}"
    )

    headers = export["headers"]

    normalized = normalize_columns(headers)

    schema = [
        bigquery.SchemaField(
            name,
            "STRING",
            description=original[:1024]
        )
        for name, original in zip(
            normalized,
            headers
        )
    ]

    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        allow_quoted_newlines=True,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
        ),
        schema=schema
    )

    with open(export["path"], "rb") as file:

        job = bq_client.load_table_from_file(
            file,
            table_id,
            job_config=config
        )

        job.result()

    table = bq_client.get_table(table_id)

    if table.num_rows != export["row_count"]:

        raise RuntimeError(
            f"BigQuery row count mismatch: {table_id}"
        )

    logger.info(
        "BigQuery updated: %s | %s rows",
        table_id,
        table.num_rows
    )


# ==========================================
# GOOGLE SHEETS CAPACITY CHECK
# ==========================================

def validate_sheet_capacity(book, exports):

    target_tabs = {
        export["sheet"]
        for export in exports
    }

    existing_cells = 0

    for worksheet in book.worksheets():

        if worksheet.title not in target_tabs:

            existing_cells += (
                worksheet.row_count *
                worksheet.col_count
            )

        elif worksheet._properties.get(
            "sheetType", "GRID"
        ) != "GRID":

            raise RuntimeError(
                f"{worksheet.title} is a Connected "
                "Sheets data source. Overwrite blocked."
            )

    required_cells = sum(
        (export["row_count"] + 1)
        * len(export["headers"])
        for export in exports
    )

    total_cells = existing_cells + required_cells

    logger.info(
        "Required spreadsheet cells: %s",
        total_cells
    )

    if total_cells > MAX_SHEET_CELLS:

        raise RuntimeError(
            "Google Sheets 10 million cell limit exceeded. "
            "Use Connected Sheets mode instead."
        )


# ==========================================
# UPLOAD TO GOOGLE SHEETS
# ==========================================

def upload_google_sheet(book, export):

    sheet_name = export["sheet"]

    try:

        worksheet = book.worksheet(sheet_name)

    except gspread.WorksheetNotFound:

        worksheet = book.add_worksheet(
            title=sheet_name,
            rows=1,
            cols=len(export["headers"])
        )

    worksheet.clear()

    worksheet.resize(
        rows=max(1, export["row_count"] + 1),
        cols=len(export["headers"])
    )

    with open(
        export["path"],
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        batch = []
        start_row = 1

        for row in reader:

            batch.append(row)

            if len(batch) >= CHUNK_SIZE:

                worksheet.update(
                    range_name=f"A{start_row}",
                    values=batch,
                    raw=True
                )

                start_row += len(batch)
                batch = []

        if batch:

            worksheet.update(
                range_name=f"A{start_row}",
                values=batch,
                raw=True
            )

    logger.info(
        "Google Sheet updated: %s | %s rows",
        sheet_name,
        export["row_count"]
    )


# ==========================================
# MAIN PIPELINE
# ==========================================

def main():

    logger.info(
        "Starting Placement Analytics Refresh"
    )

    bq_client.get_dataset(
        f"{PROJECT_ID}.{DATASET_ID}"
    )

    with tempfile.TemporaryDirectory() as directory:

        exports = []

        # Fetch each Metabase card once.

        for card in CARDS:

            export = fetch_card(
                card,
                directory
            )

            exports.append(export)

        # Refresh all BigQuery tables.

        for export in exports:

            upload_bigquery(export)

        # Google Sheets refresh.

        if SHEETS_MODE == "raw":

            book = gs_client.open_by_key(
                SPREADSHEET_ID
            )

            validate_sheet_capacity(
                book,
                exports
            )

            target_tabs = {
                export["sheet"]
                for export in exports
            }

            # Avoid temporary spreadsheet capacity issues.

            for worksheet in book.worksheets():

                if worksheet.title in target_tabs:

                    worksheet.clear()

                    worksheet.resize(
                        rows=1,
                        cols=1
                    )

            for export in exports:

                upload_google_sheet(
                    book,
                    export
                )

        elif SHEETS_MODE == "connected":

            logger.info(
                "Connected Sheets mode enabled. "
                "BigQuery tables refreshed. "
                "Google Sheets refresh is handled "
                "by its native refresh schedule."
            )

        else:

            raise ValueError(
                f"Invalid SHEETS_MODE: {SHEETS_MODE}"
            )

        logger.info("=" * 50)

        logger.info("REFRESH SUMMARY")

        for export in exports:

            logger.info(
                "%s | %s rows | %s columns",
                export["table"],
                export["row_count"],
                len(export["headers"])
            )

        logger.info(
            "Placement Analytics Refresh completed"
        )

        logger.info("=" * 50)


if __name__ == "__main__":

    try:

        main()

    except Exception:

        logger.exception(
            "Placement Analytics Refresh failed"
        )

        raise
