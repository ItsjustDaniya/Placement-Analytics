import os
import re
import csv
import json
import time
import logging
import tempfile
from pathlib import Path
from datetime import date, datetime, timedelta
from collections import defaultdict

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
        "columns": 30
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

# connected = BigQuery + Connected Sheets
# raw       = BigQuery + ordinary Sheets
# both      = BigQuery + all six Sheets tabs

SHEETS_MODE = os.getenv(
    "SHEETS_MODE",
    "both"
).lower().strip()

MAX_SHEET_CELLS = 10_000_000

CHUNK_SIZE = 1000
MAX_BATCH_BYTES = 1_500_000
SHEETS_WRITE_DELAY = 1.2

CONNECTED_REFRESH_TIMEOUT = 900
CONNECTED_POLL_INTERVAL = 15

ALLOW_EMPTY_EXPORTS = (
    os.getenv(
        "ALLOW_EMPTY_EXPORTS",
        "false"
    ).lower() == "true"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

csv.field_size_limit(10_000_000)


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
# CRON-DERIVED PLACEMENT COLUMNS
# ==========================================

DERIVED_CONFIG = {
    14173: dict(date_col=20, batch_col=25, job_col=29, required_col=None, ordinal=False),
    14174: dict(date_col=8, batch_col=7, job_col=41, required_col=6, ordinal=True),
}
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def parse_placement_date(value):
    value = value.strip()
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).date()
    except ValueError:
        pass
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%d %b %Y", "%d %B %Y",
                "%b %d, %Y", "%B %d, %Y", "%Y/%m/%d",
                "%d/%m/%Y %H:%M:%S", "%d-%m-%Y %H:%M:%S"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    try:
        return date(1899, 12, 30) + timedelta(days=float(value))
    except (ValueError, OverflowError):
        raise ValueError(f"Unsupported placement date: {value!r}") from None


def format_week_day(day, ordinal=False):
    n = day.day
    suffix = ""
    if ordinal:
        suffix = "th" if 11 <= n % 100 <= 13 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suffix} {MONTHS[day.month - 1]}"


def placement_week(value, ordinal=False):
    day = parse_placement_date(value)
    if day is None:
        return ""
    start = day - timedelta(days=day.weekday())
    end = start + timedelta(days=6)
    return f"{format_week_day(start, ordinal)} to {format_week_day(end, ordinal)}"


def enrich_placement_export(export):
    config = DERIVED_CONFIG.get(export["card_id"])
    if config is None:
        return export
    source = export["path"]
    target = source.with_name(source.stem + "_enriched.csv")
    headers = export["headers"]
    # Guard against a changed source column order for the job ID.
    job_header = normalize_columns([headers[config["job_col"]]])[0]
    if job_header not in {"job_opening_id", "jobopeningid", "job_id", "job_openingid"}:
        raise RuntimeError(f"Unexpected job ID header in card {export['card_id']}: {job_header}")
    flags = defaultdict(int)
    with open(source, encoding="utf-8-sig", newline="") as file:
        reader = csv.reader(file)
        next(reader)
        for row in reader:
            jid = row[config["job_col"]]
            batch = re.sub(r" +", " ", row[config["batch_col"]].strip(" "))
            required = config["required_col"]
            if not jid or not batch or (required is not None and not row[required]):
                continue
            flags[jid.casefold()] |= 1 if batch.casefold() == "newton access" else 2
    labels = {0: "", 1: "Access only", 2: "Internal", 3: "Internal + Access"}
    new_headers = headers + ["Date Range", "Classification"]
    count = 0
    with open(source, encoding="utf-8-sig", newline="") as infile, \
         open(target, "w", encoding="utf-8", newline="") as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        next(reader)
        writer.writerow(new_headers)
        for row_number, row in enumerate(reader, start=2):
            try:
                week = placement_week(row[config["date_col"]], config["ordinal"])
            except ValueError as exc:
                raise ValueError(f"Card {export['card_id']}, CSV row {row_number}: {exc}") from exc
            jid = row[config["job_col"]]
            classification = labels[flags.get(jid.casefold(), 0)] if jid else ""
            writer.writerow(row + [week, classification])
            count += 1
    if count != export["row_count"]:
        raise RuntimeError("Enriched CSV row count mismatch")
    logger.info("Enriched card %s: %s rows, %s columns", export["card_id"], count, len(new_headers))
    return {**export, "path": target, "headers": new_headers, "columns": len(new_headers)}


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

    actual_columns = [
        field.name
        for field in table.schema
    ]

    if actual_columns != normalized:

        raise RuntimeError(
            f"BigQuery schema mismatch: {table_id}"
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
# CONNECTED SHEETS STATUS
# ==========================================

def get_connected_statuses():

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

    statuses = {}

    for sheet in spreadsheet.get("sheets", []):

        properties = sheet.get(
            "properties",
            {}
        )

        source_properties = properties.get(
            "dataSourceSheetProperties",
            {}
        )

        source_id = source_properties.get(
            "dataSourceId"
        )

        if not source_id:
            continue

        statuses[source_id] = {
            "title": properties.get("title"),
            "status": source_properties.get(
                "dataExecutionStatus",
                {}
            )
        }

    return statuses


# ==========================================
# WAIT FOR CONNECTED SHEETS REFRESH
# ==========================================

def wait_for_connected_refresh(
    sources,
    previous_statuses
):

    pending_ids = {
        source["data_source_id"]
        for source in sources
    }

    deadline = (
        time.monotonic()
        + CONNECTED_REFRESH_TIMEOUT
    )

    observed_running = set()

    while pending_ids:

        if time.monotonic() >= deadline:

            raise TimeoutError(
                "Connected Sheets refresh could not "
                "be verified before timeout. "
                f"Pending data sources: {pending_ids}"
            )

        statuses = get_connected_statuses()

        for source_id in list(pending_ids):

            current = statuses.get(
                source_id,
                {}
            )

            title = current.get(
                "title",
                source_id
            )

            status = current.get(
                "status",
                {}
            )

            state = status.get(
                "state",
                "UNKNOWN"
            )

            previous_status = (
                previous_statuses
                .get(source_id, {})
                .get("status", {})
            )

            previous_refresh = (
                previous_status.get(
                    "lastRefreshTime"
                )
            )

            current_refresh = status.get(
                "lastRefreshTime"
            )

            logger.info(
                "Connected Sheet %s: %s",
                title,
                state
            )

            if state == "RUNNING":

                observed_running.add(
                    source_id
                )

            if state == "FAILED":

                raise RuntimeError(
                    f"Connected Sheets refresh failed: "
                    f"{title} | "
                    f"{status.get('errorCode')} | "
                    f"{status.get('errorMessage')}"
                )

            if state == "SUCCEEDED":

                refresh_changed = (
                    current_refresh is not None
                    and current_refresh != previous_refresh
                )

                running_completed = (
                    source_id in observed_running
                )

                timestamp_unavailable = (
                    current_refresh is None
                    and previous_refresh is None
                )

                if (
                    refresh_changed
                    or running_completed
                    or timestamp_unavailable
                ):

                    if timestamp_unavailable:

                        logger.warning(
                            "Refresh timestamp unavailable "
                            "for %s; relying on execution state.",
                            title
                        )

                    pending_ids.discard(
                        source_id
                    )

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

    previous_statuses = get_connected_statuses()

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

    wait_for_connected_refresh(
        sources,
        previous_statuses
    )


# ==========================================
# GOOGLE SHEETS RETRY HELPER
# ==========================================

def sheets_retry(
    operation,
    description,
    max_attempts=7
):

    for attempt in range(max_attempts):

        try:

            return operation()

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
                120,
                5 * (2 ** attempt)
            )

            logger.warning(
                "%s failed with API status %s. "
                "Retrying in %s seconds.",
                description,
                status_code,
                wait_time
            )

            time.sleep(wait_time)


# ==========================================
# FROZEN ROW AND COLUMN HELPERS
# ==========================================

def get_frozen_dimensions(worksheet):

    grid_properties = (
        worksheet._properties.get(
            "gridProperties",
            {}
        )
    )

    frozen_rows = int(
        grid_properties.get(
            "frozenRowCount",
            0
        ) or 0
    )

    frozen_cols = int(
        grid_properties.get(
            "frozenColumnCount",
            0
        ) or 0
    )

    return frozen_rows, frozen_cols


def get_safe_dimensions(
    worksheet,
    requested_rows,
    requested_cols
):

    frozen_rows, frozen_cols = (
        get_frozen_dimensions(worksheet)
    )

    safe_rows = max(
        2,
        requested_rows,
        frozen_rows + 1
    )

    safe_cols = max(
        2,
        requested_cols,
        frozen_cols + 1
    )

    return safe_rows, safe_cols


def safe_resize(
    worksheet,
    requested_rows,
    requested_cols
):

    safe_rows, safe_cols = (
        get_safe_dimensions(
            worksheet,
            requested_rows,
            requested_cols
        )
    )

    frozen_rows, frozen_cols = (
        get_frozen_dimensions(worksheet)
    )

    logger.info(
        "Resizing %s | Rows: %s | Columns: %s | "
        "Frozen rows: %s | Frozen columns: %s",
        worksheet.title,
        safe_rows,
        safe_cols,
        frozen_rows,
        frozen_cols
    )

    if (
        worksheet.row_count == safe_rows
        and worksheet.col_count == safe_cols
    ):

        return

    sheets_retry(
        lambda: worksheet.resize(
            rows=safe_rows,
            cols=safe_cols
        ),
        f"Resize {worksheet.title}"
    )


# ==========================================
# GOOGLE SHEETS CAPACITY CHECK
# ==========================================

def validate_sheet_capacity(book, exports):

    target_tabs = {
        export["sheet"]
        for export in exports
    }

    worksheets = sheets_retry(
        lambda: book.worksheets(),
        "Fetch worksheet metadata"
    )

    existing_worksheets = {
        worksheet.title: worksheet
        for worksheet in worksheets
    }

    existing_cells = 0

    for worksheet in worksheets:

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

    required_cells = 0

    for export in exports:

        worksheet = existing_worksheets.get(
            export["sheet"]
        )

        required_rows = (
            export["row_count"] + 1
        )

        required_cols = len(
            export["headers"]
        )

        if worksheet is not None:

            required_rows, required_cols = (
                get_safe_dimensions(
                    worksheet,
                    required_rows,
                    required_cols
                )
            )

        else:

            required_rows = max(
                2,
                required_rows
            )

            required_cols = max(
                2,
                required_cols
            )

        required_cells += (
            required_rows * required_cols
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

    if not batch:
        return

    sheets_retry(
        lambda: worksheet.update(
            range_name=f"A{start_row}",
            values=batch,
            raw=True
        ),
        (
            f"Write {worksheet.title} "
            f"rows {start_row}-"
            f"{start_row + len(batch) - 1}"
        )
    )

    time.sleep(
        SHEETS_WRITE_DELAY
    )


# ==========================================
# ESTIMATE BATCH PAYLOAD SIZE
# ==========================================

def estimate_row_bytes(row):

    return len(
        json.dumps(
            row,
            ensure_ascii=True
        ).encode("utf-8")
    ) + 2


# ==========================================
# VALIDATE ORDINARY SHEETS DATA
# ==========================================

def validate_raw_exports(exports):

    for export in exports:

        with open(
            export["path"],
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.reader(file)

            for row_number, row in enumerate(
                reader,
                start=1
            ):

                for column_number, value in enumerate(
                    row,
                    start=1
                ):

                    if len(value) > 50_000:

                        raise RuntimeError(
                            f"Google Sheets cell limit exceeded "
                            f"in {export['sheet']}, "
                            f"row {row_number}, "
                            f"column {column_number}. "
                            "Raw refresh blocked to avoid "
                            "silently truncating data."
                        )

    logger.info(
        "All raw exports passed cell-length validation."
    )


# ==========================================
# FIND OR CREATE ORDINARY WORKSHEET
# ==========================================

def get_or_create_raw_worksheet(
    book,
    export
):

    sheet_name = export["sheet"]

    try:

        worksheet = sheets_retry(
            lambda: book.worksheet(sheet_name),
            f"Find worksheet {sheet_name}"
        )

    except gspread.WorksheetNotFound:

        worksheet = book.add_worksheet(
            title=sheet_name,
            rows=2,
            cols=max(
                2,
                len(export["headers"])
            )
        )

        logger.info(
            "Created ordinary worksheet: %s",
            sheet_name
        )

    if worksheet._properties.get(
        "sheetType",
        "GRID"
    ) != "GRID":

        raise RuntimeError(
            f"Cannot overwrite Connected Sheet: {sheet_name}"
        )

    return worksheet


# ==========================================
# PLAN RAW SHEET RESIZES
# ==========================================

def prepare_raw_worksheets(
    book,
    exports
):

    worksheets = {}

    for export in exports:

        worksheet = get_or_create_raw_worksheet(
            book,
            export
        )

        worksheets[export["sheet"]] = worksheet

    resize_plan = []

    for export in exports:

        worksheet = worksheets[
            export["sheet"]
        ]

        final_rows, final_cols = (
            get_safe_dimensions(
                worksheet,
                export["row_count"] + 1,
                len(export["headers"])
            )
        )

        current_cells = (
            worksheet.row_count
            * worksheet.col_count
        )

        final_cells = (
            final_rows * final_cols
        )

        resize_plan.append({
            "worksheet": worksheet,
            "rows": final_rows,
            "cols": final_cols,
            "cell_difference": (
                final_cells - current_cells
            )
        })

    # Shrink worksheets that need fewer cells first.
    # Then expand worksheets that need more cells.
    # No temporary 1x1 resize is necessary.

    resize_plan.sort(
        key=lambda item: item["cell_difference"]
    )

    for item in resize_plan:

        safe_resize(
            item["worksheet"],
            item["rows"],
            item["cols"]
        )

    logger.info(
        "All ordinary worksheets resized safely."
    )

    return worksheets


# ==========================================
# UPLOAD TO ORDINARY GOOGLE SHEETS
# ==========================================

def upload_google_sheet(
    book,
    export,
    worksheet=None
):

    sheet_name = export["sheet"]

    if worksheet is None:

        worksheet = get_or_create_raw_worksheet(
            book,
            export
        )

    if worksheet._properties.get(
        "sheetType",
        "GRID"
    ) != "GRID":

        raise RuntimeError(
            f"Cannot overwrite Connected Sheet: {sheet_name}"
        )

    # Resize safely before writing.
    # Frozen headers and columns are preserved.

    safe_resize(
        worksheet,
        export["row_count"] + 1,
        len(export["headers"])
    )

    logger.info(
        "Uploading ordinary worksheet: %s",
        sheet_name
    )

    written_rows = 0

    with open(
        export["path"],
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        original_headers = next(reader)

        formatted_headers = (
            format_sheet_headers(
                original_headers
            )
        )

        batch = [
            formatted_headers
        ]

        batch_bytes = estimate_row_bytes(
            formatted_headers
        )

        start_row = 1

        for row in reader:

            row_bytes = estimate_row_bytes(row)

            if batch and (
                len(batch) >= CHUNK_SIZE
                or (
                    batch_bytes + row_bytes
                    > MAX_BATCH_BYTES
                )
            ):

                write_sheet_batch(
                    worksheet,
                    start_row,
                    batch
                )

                written_rows += len(batch)

                start_row += len(batch)

                batch = []
                batch_bytes = 0

                if (
                    written_rows % 10_000
                    < CHUNK_SIZE
                ):

                    logger.info(
                        "%s progress: %s / %s rows",
                        sheet_name,
                        max(0, written_rows - 1),
                        export["row_count"]
                    )

            batch.append(row)

            batch_bytes += row_bytes

        if batch:

            write_sheet_batch(
                worksheet,
                start_row,
                batch
            )

            written_rows += len(batch)

    expected_rows = (
        export["row_count"] + 1
    )

    if written_rows != expected_rows:

        raise RuntimeError(
            f"Google Sheets write count mismatch: "
            f"{sheet_name}. "
            f"Expected {expected_rows}, "
            f"written {written_rows}"
        )

    # Clear any extra rows or columns retained
    # solely because of frozen grid dimensions.

    extra_ranges = []

    if worksheet.row_count > expected_rows:

        extra_ranges.append(
            gspread.utils.rowcol_to_a1(
                expected_rows + 1,
                1
            )
            + ":"
            + gspread.utils.rowcol_to_a1(
                worksheet.row_count,
                worksheet.col_count
            )
        )

    expected_cols = len(
        export["headers"]
    )

    if worksheet.col_count > expected_cols:

        extra_ranges.append(
            gspread.utils.rowcol_to_a1(
                1,
                expected_cols + 1
            )
            + ":"
            + gspread.utils.rowcol_to_a1(
                expected_rows,
                worksheet.col_count
            )
        )

    if extra_ranges:

        sheets_retry(
            lambda: worksheet.batch_clear(
                extra_ranges
            ),
            f"Clear unused cells in {sheet_name}"
        )

    logger.info(
        "Google Sheet updated: %s | %s rows | %s columns",
        sheet_name,
        export["row_count"],
        len(export["headers"])
    )


# ==========================================
# VERIFY ORDINARY GOOGLE SHEETS
# ==========================================

def verify_raw_sheet(
    worksheet,
    export
):

    expected_headers = (
        format_sheet_headers(
            export["headers"]
        )
    )

    expected_columns = len(
        expected_headers
    )

    header_end = gspread.utils.rowcol_to_a1(
        1,
        expected_columns
    )

    actual_values = sheets_retry(
        lambda: worksheet.get(
            f"A1:{header_end}"
        ),
        f"Verify headers for {worksheet.title}"
    )

    actual_headers = (
        list(actual_values[0])
        if actual_values
        else []
    )

    actual_headers += [
        ""
    ] * max(
        0,
        expected_columns - len(actual_headers)
    )

    if actual_headers != expected_headers:

        raise RuntimeError(
            f"Header verification failed: "
            f"{worksheet.title}"
        )

    if export["row_count"] > 0:

        expected_last_row = None

        with open(
            export["path"],
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.reader(file)

            next(reader)

            for row in reader:

                expected_last_row = row

        last_row_number = (
            export["row_count"] + 1
        )

        last_cell = (
            gspread.utils.rowcol_to_a1(
                last_row_number,
                expected_columns
            )
        )

        last_values = sheets_retry(
            lambda: worksheet.get(
                f"A{last_row_number}:{last_cell}",
                value_render_option="UNFORMATTED_VALUE"
            ),
            f"Verify last row for {worksheet.title}"
        )

        actual_last_row = (
            list(last_values[0])
            if last_values
            else []
        )

        actual_last_row += [
            ""
        ] * max(
            0,
            expected_columns - len(actual_last_row)
        )

        actual_last_row = [
            str(value)
            for value in actual_last_row
        ]

        if actual_last_row != expected_last_row:

            raise RuntimeError(
                f"Last-row verification failed: "
                f"{worksheet.title}"
            )

    logger.info(
        "Ordinary worksheet verified: %s",
        worksheet.title
    )


# ==========================================
# REFRESH ALL ORDINARY SHEETS
# ==========================================

def refresh_raw_sheets(
    book,
    exports
):

    logger.info(
        "Starting ordinary Google Sheets refresh"
    )

    validate_sheet_capacity(
        book,
        exports
    )

    validate_raw_exports(
        exports
    )

    # Prepare final worksheet dimensions directly.
    # This replaces the previous 1x1 resize logic.

    worksheets = prepare_raw_worksheets(
        book,
        exports
    )

    for export in exports:

        worksheet = worksheets[
            export["sheet"]
        ]

        upload_google_sheet(
            book,
            export,
            worksheet=worksheet
        )

        verify_raw_sheet(
            worksheet,
            export
        )

    logger.info(
        "All ordinary Google Sheets tabs refreshed."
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

    bq_client.get_dataset(
        f"{PROJECT_ID}.{DATASET_ID}"
    )

    with tempfile.TemporaryDirectory() as directory:

        exports = []

        # ==================================
        # STEP 1: FETCH ALL METABASE CARDS
        # ==================================

        for card in CARDS:

            export = fetch_card(
                card,
                directory
            )

            exports.append(enrich_placement_export(export))

        # ==================================
        # STEP 2: VALIDATE SHEETS CONFIG
        # ==================================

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

            book = sheets_retry(
                lambda: gs_client.open_by_key(
                    SPREADSHEET_ID
                ),
                "Open placement spreadsheet"
            )

            validate_sheet_capacity(
                book,
                exports
            )

            validate_raw_exports(
                exports
            )

        # ==================================
        # STEP 3: REFRESH BIGQUERY
        # ==================================

        for export in exports:

            upload_bigquery(export)

        logger.info(
            "All three BigQuery tables refreshed."
        )

        # ==================================
        # STEP 4: REFRESH CONNECTED SHEETS
        # ==================================

        if SHEETS_MODE in {
            "connected",
            "both"
        }:

            time.sleep(10)

            refresh_connected_sheets(
                connected_sources
            )

        # ==================================
        # STEP 5: REFRESH ORDINARY SHEETS
        # ==================================

        if SHEETS_MODE in {
            "raw",
            "both"
        }:

            refresh_raw_sheets(
                book,
                exports
            )

        # ==================================
        # STEP 6: FINAL SUMMARY
        # ==================================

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
            "BigQuery refresh: SUCCESS"
        )

        if SHEETS_MODE in {
            "connected",
            "both"
        }:

            logger.info(
                "Connected Sheets refresh: SUCCESS"
            )

        if SHEETS_MODE in {
            "raw",
            "both"
        }:

            logger.info(
                "Ordinary Sheets refresh: SUCCESS"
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
