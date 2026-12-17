"""Sync task statuses from tasks.md to the Google Sheets Jira tracker.

Dependencies:
    pip install google-api-python-client google-auth

Auth options (pick one), in the gitignored `.env` / `.env.local` or the shell:
    1. GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
       (a relative path or ~ is resolved against the repo root / home folder)
    2. GOOGLE_SERVICE_ACCOUNT_JSON='{"type": "service_account", ...}' (for GitHub Actions)

Usage:
    uv run python scripts/sync_tasks_to_sheet.py
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

from google.oauth2 import service_account
from googleapiclient.discovery import build

from pipelines.envfile import REPO_ROOT, load_env_files

load_env_files()  # .env, then .env.local; shell variables win

SPREADSHEET_ID = os.getenv(
    "TRACKER_SPREADSHEET_ID",
    "19y75ZaNyHCE48NDKCba2HWHoxzi0oZ6tzD3vZIJ1djk",
)
SHEET_NAME = os.getenv("TRACKER_SHEET_NAME", "Phase 1 & 2 Backlog")
TASKS_FILE = Path(os.getenv("TASKS_MD_PATH", REPO_ROOT / "tasks.md"))
SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

CHECKBOX_TO_STATUS = {
    " ": "To Do",
    "/": "In Progress",
    "~": "In Review",
    "x": "Done",
    "X": "Done",
}

TASK_LINE_RE = re.compile(r"^\s*-\s*\[([ /~xX])\]\s+\*\*([A-Za-z0-9-]+)\*\*")


def get_credentials() -> service_account.Credentials:
    raw_json = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    if raw_json:
        info = json.loads(raw_json)
        return service_account.Credentials.from_service_account_info(info, scopes=SCOPES)

    creds_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if not creds_path:
        raise RuntimeError(
            "Set GOOGLE_APPLICATION_CREDENTIALS or GOOGLE_SERVICE_ACCOUNT_JSON."
        )
    path = Path(creds_path).expanduser()
    if not path.is_absolute():
        path = REPO_ROOT / path
    return service_account.Credentials.from_service_account_file(str(path), scopes=SCOPES)


def parse_tasks_md(path: Path) -> dict[str, str]:
    if not path.exists():
        raise FileNotFoundError(f"Could not find {path}")

    statuses: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        match = TASK_LINE_RE.match(line)
        if match:
            mark, task_id = match.groups()
            statuses[task_id] = CHECKBOX_TO_STATUS[mark]
    return statuses


def sync_to_sheet(statuses: dict[str, str]) -> int:
    creds = get_credentials()
    service = build("sheets", "v4", credentials=creds)
    sheets = service.spreadsheets()

    read_range = f"'{SHEET_NAME}'!A2:I200"
    result = sheets.values().get(spreadsheetId=SPREADSHEET_ID, range=read_range).execute()
    rows = result.get("values", [])

    updates = []
    for idx, row in enumerate(rows, start=2):
        if not row:
            continue
        task_id = row[0].strip()
        current_status = row[8].strip() if len(row) > 8 else ""
        target_status = statuses.get(task_id)
        if target_status and target_status != current_status:
            updates.append(
                {
                    "range": f"'{SHEET_NAME}'!I{idx}",
                    "values": [[target_status]],
                }
            )

    if not updates:
        print("Google Sheet is already up to date.")
        return 0

    body = {"valueInputOption": "USER_ENTERED", "data": updates}
    sheets.values().batchUpdate(spreadsheetId=SPREADSHEET_ID, body=body).execute()
    print(f"Updated {len(updates)} task status(es) in '{SHEET_NAME}'.")
    return len(updates)


if __name__ == "__main__":
    parsed = parse_tasks_md(TASKS_FILE)
    print(f"Parsed {len(parsed)} tasks from {TASKS_FILE}.")
    sync_to_sheet(parsed)