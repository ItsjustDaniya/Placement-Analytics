import os
import re
import csv
import json
import time
import logging
import tempfile
from pathlib import Path

import requests
import gspread

from google.cloud import bigquery
from google.oauth2 import service_account
from googleapiclient.discovery import build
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
        "columns": 29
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

# Supported modes:
# connected = Refresh BigQuery + Connected Sheets
# raw       = Refresh BigQuery + ordinary spreadsheet tabs
# both      = Refresh all of the above

SHEETS_MODE = os.getenv(
    "SHEETS_MODE",
    "connected"
).lower().strip()

MAX_SHEET_CELLS = 10_000_000
CHUNK_SIZE = 500

CONNECTED_REFRESH_TIMEOUT = 900
CONNECTED_POLL_INTERVAL = 15

ALLOW_EMPTY_EXPORTS = (
    os.getenv("ALLOW_EMPTY_EXPORTS", "false").lower()
    == "true"
)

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
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/bigquery"
        ]
    )
)

bq_client = bigquery.Client(
    project=PROJECT_ID,
    credentials=credentials
)

gs_client = gspread.authorize(credentials)

sheets_service = build(
    "sheets",
    "v4",
    credentials=credentials,
    cache_discovery=False
)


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
    status_forcelist=[
        429,
        500,
        502,
        503,
        504
    ],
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
                f"Unexpected column count for card {card_id}. "
                f"Expected {card['columns']}, "
                f"received {len(headers)}. "
                f"Headers: {headers}"
            )

        row_count = 0

        for row in reader:

            if len(row) != len(headers):

                raise RuntimeError(
                    f"Malformed CSV in card {card_id}, "
                    f"row {row_count + 2}"
                )

            row_count += 1

    if row_count == 0 and not ALLOW_EMPTY_EXPORTS:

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

    logger.info(
        "Normalized columns for %s: %s",
        card_id,
        normalize_columns(headers)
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
        encoding="UTF-8",
        max_bad_records=0,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
        ),
        schema=schema
    )

    logger.info(
        "Uploading %s to BigQuery",
        table_id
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
            f"BigQuery row count mismatch: {table_id}. "
            f"Expected {export['row_count']}, "
            f"received {table.num_rows}"
        )

    if len(table.schema) != len(headers):

        raise RuntimeError(
            f"BigQuery column count mismatch: {table_id}"
        )

    logger.info(
        "BigQuery updated: %s | %s rows | %s columns",
        table_id,
        table.num_rows,
        len(table.schema)
    )


# ==========================================
# CONNECTED SHEETS DATA SOURCE DISCOVERY
# ==========================================

def get_connected_sources():

    spreadsheet = (
        sheets_service.spreadsheets()
        .get(
            spreadsheetId=SPREADSHEET_ID,
            fields="dataSources"
        )
        .execute(num_retries=3)
    )

    data_sources = spreadsheet.get(
        "dataSources",
        []
    )

    target_tables = {
        card["table"]
        for card in CARDS
    }

    matched_sources = []
    matched_tables = set()

    for source in data_sources:

        source_id = source.get("dataSourceId")

        bigquery_spec = (
            source.get("spec", {})
            .get("bigQuery", {})
        )

        table_spec = bigquery_spec.get(
            "tableSpec",
            {}
        )

        table_name = table_spec.get("tableId")
        dataset_name = table_spec.get("datasetId")
        project_name = table_spec.get("tableProjectId")

        if (
            source_id
            and table_name in target_tables
            and dataset_name == DATASET_ID
            and project_name == PROJECT_ID
        ):

            matched_sources.append({
                "data_source_id": source_id,
                "table": table_name
            })

            matched_tables.add(table_name)

            logger.info(
                "Connected data source found: %s | %s",
                table_name,
                source_id
            )

    missing_tables = (
        target_tables - matched_tables
    )

    if missing_tables:

        raise RuntimeError(
            "Connected Sheets data sources not found for: "
            + ", ".join(sorted(missing_tables))
        )

    return matched_sources


# ==========================================
# CONNECTED SHEETS REFRESH STATUS
# ==========================================

def wait_for_connected_refresh(sources):

    pending_ids = {
        source["data_source_id"]
        for source in sources
    }

    deadline = (
        time.monotonic()
        + CONNECTED_REFRESH_TIMEOUT
    )

    while pending_ids:

        if time.monotonic() >= deadline:

            raise TimeoutError(
                "Connected Sheets refresh could not "
                "be verified before timeout. "
                f"Pending data sources: {pending_ids}"
            )

        spreadsheet = (
            sheets_service.spreadsheets()
            .get(
                spreadsheetId=SPREADSHEET_ID,
                fields=(
                    "sheets("
                    "properties("
                    "title,"
                    "sheetType,"
                    "dataSourceSheetProperties"
                    ")"
                    ")"
                )
            )
            .execute(num_retries=3)
        )

        for sheet in spreadsheet.get("sheets", []):

            properties = sheet.get(
                "properties",
                {}
            )

            title = properties.get("title")

            source_properties = properties.get(
                "dataSourceSheetProperties",
                {}
            )

            source_id = source_properties.get(
                "dataSourceId"
            )

            if source_id not in pending_ids:
                continue

            status = source_properties.get(
                "dataExecutionStatus",
                {}
            )

            state = status.get(
                "state",
                "UNKNOWN"
            )

            logger.info(
                "Connected Sheet %s: %s",
                title,
                state
            )

            if state == "FAILED":

                raise RuntimeError(
                    f"Connected Sheets refresh failed: "
                    f"{title} | "
                    f"{status.get('errorCode')} | "
                    f"{status.get('errorMessage')}"
                )

            if state == "SUCCEEDED":

                pending_ids.discard(source_id)

                logger.info(
                    "Connected data source reports success: %s",
                    title
                )

        if pending_ids:

            time.sleep(
                CONNECTED_POLL_INTERVAL
            )

    logger.info(
        "All target Connected Sheets data source "
        "tabs report successful execution."
    )


# ==========================================
# REFRESH CONNECTED SHEETS
# ==========================================

def refresh_connected_sheets(sources):

    logger.info(
        "Starting Connected Sheets refresh"
    )

    refresh_requests = []

    for source in sources:

        refresh_requests.append({
            "refreshDataSource": {
                "dataSourceId": source["data_source_id"],
                "force": True
            }
        })

    response = (
        sheets_service.spreadsheets()
        .batchUpdate(
            spreadsheetId=SPREADSHEET_ID,
            body={
                "requests": refresh_requests
            }
        )
        .execute(num_retries=3)
    )

    for reply in response.get("replies", []):

        refresh_reply = reply.get(
            "refreshDataSource",
            {}
        )

        for refreshed_object in refresh_reply.get(
            "statuses",
            []
        ):

            status = refreshed_object.get(
                "dataExecutionStatus",
                {}
            )

            if status.get("state") == "FAILED":

                raise RuntimeError(
                    "Connected Sheets refresh request failed: "
                    + str(status)
                )

    logger.info(
        "Refresh submitted for %s data sources",
        len(refresh_requests)
    )

    time.sleep(15)

    wait_for_connected_refresh(sources)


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

        sheet_type = worksheet._properties.get(
            "sheetType",
            "GRID"
        )

        if worksheet.title not in target_tabs:

            if sheet_type == "GRID":

                existing_cells += (
                    worksheet.row_count
                    * worksheet.col_count
                )

        elif sheet_type != "GRID":

            raise RuntimeError(
                f"{worksheet.title} is a Connected "
                "Sheets data source. Overwrite blocked."
            )

    required_cells = sum(
        (export["row_count"] + 1)
        * len(export["headers"])
        for export in exports
    )

    total_cells = (
        existing_cells + required_cells
    )

    logger.info(
        "Existing spreadsheet cells: %s",
        existing_cells
    )

    logger.info(
        "Required raw data cells: %s",
        required_cells
    )

    logger.info(
        "Total estimated spreadsheet cells: %s",
        total_cells
    )

    if total_cells > MAX_SHEET_CELLS:

        raise RuntimeError(
            "Google Sheets 10 million cell limit exceeded. "
            "Use Connected Sheets mode instead."
        )


# ==========================================
# GOOGLE SHEETS HEADER FORMATTING
# ==========================================

def format_sheet_headers(headers):

    # Keep spacer columns blank in ordinary Sheets.
    # BigQuery retains unique column names.

    spacer_columns = {
        "blank_q",
        "blank_x",
        "blank_y",
        "blank_ab"
    }

    return [
        "" if header.lower() in spacer_columns
        else header
        for header in headers
    ]


# ==========================================
# GOOGLE SHEETS BATCH UPDATE
# ==========================================

def write_sheet_batch(
    worksheet,
    start_row,
    batch
):

    max_attempts = 5

    for attempt in range(max_attempts):

        try:

            worksheet.update(
                range_name=f"A{start_row}",
                values=batch,
                raw=True
            )

            return

        except gspread.exceptions.APIError as error:

            response = getattr(
                error,
                "response",
                None
            )

            status_code = getattr(
                response,
                "status_code",
                None
            )

            retryable = status_code in [
                429,
                500,
                502,
                503,
                504
            ]

            if (
                not retryable
                or attempt == max_attempts - 1
            ):
                raise

            wait_time = min(
                60,
                5 * (2 ** attempt)
            )

            logger.warning(
                "Sheets API error %s. "
                "Retrying in %s seconds.",
                status_code,
                wait_time
            )

            time.sleep(wait_time)


# ==========================================
# UPLOAD TO ORDINARY GOOGLE SHEETS
# ==========================================

def upload_google_sheet(book, export):

    sheet_name = export["sheet"]

    try:

        worksheet = book.worksheet(
            sheet_name
        )

    except gspread.WorksheetNotFound:

        worksheet = book.add_worksheet(
            title=sheet_name,
            rows=1,
            cols=len(export["headers"])
        )

    if worksheet._properties.get(
        "sheetType",
        "GRID"
    ) != "GRID":

        raise RuntimeError(
            f"Cannot overwrite Connected Sheet: {sheet_name}"
        )

    worksheet.clear()

    worksheet.resize(
        rows=max(
            1,
            export["row_count"] + 1
        ),
        cols=len(export["headers"])
    )

    with open(
        export["path"],
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        original_headers = next(reader)

        batch = [
            format_sheet_headers(
                original_headers
            )
        ]

        start_row = 1

        for row in reader:

            batch.append(row)

            if len(batch) >= CHUNK_SIZE:

                write_sheet_batch(
                    worksheet,
                    start_row,
                    batch
                )

                start_row += len(batch)
                batch = []

                time.sleep(1.2)

        if batch:

            write_sheet_batch(
                worksheet,
                start_row,
                batch
            )

    logger.info(
        "Google Sheet updated: %s | %s rows | %s columns",
        sheet_name,
        export["row_count"],
        len(export["headers"])
    )


# ==========================================
# REFRESH ALL ORDINARY SHEETS
# ==========================================

def refresh_raw_sheets(book, exports):

    validate_sheet_capacity(
        book,
        exports
    )

    target_tabs = {
        export["sheet"]
        for export in exports
    }

    # Shrink target tabs before uploading.
    # Prevents temporary spreadsheet capacity issues.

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


# ==========================================
# MAIN PIPELINE
# ==========================================

def main():

    logger.info("=" * 60)

    logger.info(
        "Starting Placement Analytics Refresh"
    )

    logger.info(
        "Google Sheets mode: %s",
        SHEETS_MODE
    )

    if SHEETS_MODE not in {
        "raw",
        "connected",
        "both"
    }:

        raise ValueError(
            f"Invalid SHEETS_MODE: {SHEETS_MODE}"
        )

    # Verify BigQuery dataset exists.

    bq_client.get_dataset(
        f"{PROJECT_ID}.{DATASET_ID}"
    )

    with tempfile.TemporaryDirectory() as directory:

        exports = []

        # ----------------------------------
        # STEP 1: FETCH ALL METABASE CARDS
        # ----------------------------------

        for card in CARDS:

            export = fetch_card(
                card,
                directory
            )

            exports.append(export)

        # ----------------------------------
        # STEP 2: VALIDATE SHEETS CONFIG
        # ----------------------------------

        connected_sources = []
        book = None

        if SHEETS_MODE in {
            "connected",
            "both"
        }:

            connected_sources = (
                get_connected_sources()
            )

        if SHEETS_MODE in {
            "raw",
            "both"
        }:

            book = gs_client.open_by_key(
                SPREADSHEET_ID
            )

            validate_sheet_capacity(
                book,
                exports
            )

        # ----------------------------------
        # STEP 3: REFRESH BIGQUERY
        # ----------------------------------

        for export in exports:

            upload_bigquery(export)

        logger.info(
            "All three BigQuery tables refreshed."
        )

        # ----------------------------------
        # STEP 4: REFRESH CONNECTED SHEETS
        # ----------------------------------

        if SHEETS_MODE in {
            "connected",
            "both"
        }:

            time.sleep(10)

            refresh_connected_sheets(
                connected_sources
            )

        # ----------------------------------
        # STEP 5: REFRESH RAW SHEETS
        # ----------------------------------

        if SHEETS_MODE in {
            "raw",
            "both"
        }:

            refresh_raw_sheets(
                book,
                exports
            )

        # ----------------------------------
        # STEP 6: SUMMARY
        # ----------------------------------

        logger.info("=" * 60)

        logger.info("REFRESH SUMMARY")

        total_rows = 0

        for export in exports:

            total_rows += export["row_count"]

            logger.info(
                "Card %s | %s | %s rows | %s columns",
                export["card_id"],
                export["table"],
                export["row_count"],
                len(export["headers"])
            )

        logger.info(
            "Total rows processed: %s",
            total_rows
        )

        logger.info(
            "Google Sheets mode: %s",
            SHEETS_MODE
        )

        logger.info(
            "Placement Analytics Refresh completed"
        )

        logger.info("=" * 60)


# ==========================================
# EXECUTION
# ==========================================

if __name__ == "__main__":

    try:

        main()

    except Exception:

        logger.exception(
            "Placement Analytics Refresh failed"
        )

        raise
