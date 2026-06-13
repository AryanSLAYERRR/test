from __future__ import annotations

import argparse
import getpass
import importlib
import json
import os
import re
import threading
import sqlite3
import sys
import time
import webbrowser
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urljoin, urlparse

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python < 3.11 fallback
    import tomli as tomllib


STATUS_QUEUED = "queued"
STATUS_SUBMITTED = "submitted"
STATUS_POLLING = "polling"
STATUS_DOWNLOADED = "downloaded"
STATUS_FAILED = "failed"
STATUS_TOKEN_EXPIRED = "token_expired"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def mask_secret(value: str | None) -> str:
    if not value:
        return ""
    if len(value) <= 6:
        return "***"
    return f"{value[:4]}...{value[-2:]}"


def load_toml(path: Path) -> dict[str, Any]:
    with path.open("rb") as handle:
        return tomllib.load(handle)


def require_text(section: dict[str, Any], key: str) -> str:
    value = str(section.get(key, "")).strip()
    if not value:
        raise ConfigError(f"Missing required config value: {key}")
    return value


def is_success_value(value: Any) -> bool:
    if value is True:
        return True
    if isinstance(value, (int, float)) and value == 1:
        return True
    if isinstance(value, str):
        return value.strip().lower() in {"true", "ok", "success", "succeeded", "1"}
    return False


def is_failure_value(value: Any) -> bool:
    if value is False:
        return True
    if isinstance(value, (int, float)) and value == 0:
        return True
    if isinstance(value, str):
        return value.strip().lower() in {"false", "failed", "failure", "expired", "invalid", "0"}
    return False


def get_dotted(data: dict[str, Any], dotted_field: str) -> Any:
    current: Any = data
    for part in dotted_field.split("."):
        if not isinstance(current, dict):
            return None
        current = current.get(part)
    return current


def render_template(template: str, *, source_url: str = "", token: str = "", job_id: str = "", fmt: str = "") -> str:
    return template.format(
        url=source_url,
        url_quoted=quote(source_url, safe=""),
        token=token,
        token_quoted=quote(token, safe=""),
        id=job_id,
        id_quoted=quote(job_id, safe=""),
        format=quote(fmt, safe=""),
    )


def require_dependency(import_name: str, install_name: str | None = None) -> Any:
    try:
        return importlib.import_module(import_name)
    except ModuleNotFoundError as exc:
        package_name = install_name or import_name
        raise DependencyError(
            f"Missing Python package '{package_name}'. Install dependencies with: pip install -r requirements.txt"
        ) from exc


def prompt_for_token() -> str:
    token = getpass.getpass("Paste short captchaToken from Chrome: ").strip()
    if not token:
        token = input("Token was empty. Paste short captchaToken: ").strip()
    if not token:
        raise ConfigError("No captchaToken provided")
    return token


class ConfigError(RuntimeError):
    pass


class DependencyError(RuntimeError):
    pass


class TokenExpired(RuntimeError):
    pass


class JobFailed(RuntimeError):
    pass


@dataclass(frozen=True)
class CheckboxRule:
    selector: str
    checked: bool


@dataclass(frozen=True)
class SpreadsheetConfig:
    path: Path
    sheet: str | None = None
    start_row: int = 2
    link_column: int = 3
    status_column: int = 4
    id_column: int = 5
    download_column: int = 6
    error_column: int = 7
    write_headers: bool = True


@dataclass(frozen=True)
class BrowserConfig:
    form_url: str
    headless: bool = False
    slow_mo_ms: int = 0
    post_load_wait_seconds: float = 1.0
    action_delay_seconds: float = 0.75
    pre_submit_wait_seconds: float = 2.0
    form_ready_timeout_seconds: int = 180
    manual_solve_timeout_seconds: int = 900
    field_selector: str = "input[name='url']"
    submit_selector: str = "button[type='submit']"
    dl_response_url_regex: str = r"/dl\?.*captcha="
    captcha_query_param: str = "captcha"
    success_field: str = "success"
    job_id_field: str = "id"
    captcha_token_field: str = "captchaToken"
    checkboxes: list[CheckboxRule] = field(default_factory=list)


@dataclass(frozen=True)
class ApiConfig:
    token_dl_url_template: str
    fmt: str
    poll_url_template: str
    download_base_url: str
    complete_url_field: str = "url"
    success_field: str = "success"
    job_id_field: str = "id"
    request_timeout_seconds: int = 60
    poll_interval_seconds: int = 5
    poll_timeout_seconds: int = 900


@dataclass(frozen=True)
class RuntimeConfig:
    database_path: Path
    log_path: Path
    output_dir: Path
    token_refresh_mode: str = "browser"
    max_jobs_per_run: int = 0
    max_jobs_per_token: int = 25
    max_token_age_seconds: int = 0
    max_attempts_per_row: int = 3
    refresh_token_on_start: bool = False
    download_chunk_size: int = 1024 * 1024
    extension_server_host: str = "127.0.0.1"
    extension_server_port: int = 8500
    concurrency: int = 1
    download_connections: int = 4


@dataclass(frozen=True)
class AppConfig:
    spreadsheet: SpreadsheetConfig
    browser: BrowserConfig
    api: ApiConfig
    runtime: RuntimeConfig

    @classmethod
    def from_file(cls, path: Path) -> "AppConfig":
        raw = load_toml(path)
        base_dir = path.parent

        spreadsheet_raw = raw.get("spreadsheet", {})
        browser_raw = raw.get("browser", {})
        api_raw = raw.get("api", {})
        runtime_raw = raw.get("runtime", {})

        sheet_name = str(spreadsheet_raw.get("sheet", "")).strip() or None
        spreadsheet_path = Path(require_text(spreadsheet_raw, "path"))
        if not spreadsheet_path.is_absolute():
            spreadsheet_path = base_dir / spreadsheet_path

        checkboxes = [
            CheckboxRule(selector=require_text(item, "selector"), checked=bool(item.get("checked", True)))
            for item in browser_raw.get("checkboxes", [])
        ]

        database_path = Path(runtime_raw.get("database_path", "state/workflow.sqlite3"))
        log_path = Path(runtime_raw.get("log_path", "state/events.jsonl"))
        output_dir = Path(runtime_raw.get("output_dir", "downloads"))
        if not database_path.is_absolute():
            database_path = base_dir / database_path
        if not log_path.is_absolute():
            log_path = base_dir / log_path
        if not output_dir.is_absolute():
            output_dir = base_dir / output_dir
        token_refresh_mode = str(runtime_raw.get("token_refresh_mode", "browser")).strip().lower()
        if token_refresh_mode not in {"browser", "manual", "extension"}:
            raise ConfigError("runtime.token_refresh_mode must be either 'browser', 'manual', or 'extension'")

        extension_server_host = str(runtime_raw.get("extension_server_host", "127.0.0.1")).strip()
        extension_server_port = int(runtime_raw.get("extension_server_port", 8500))
        concurrency = int(runtime_raw.get("concurrency", 1))

        return cls(
            spreadsheet=SpreadsheetConfig(
                path=spreadsheet_path,
                sheet=sheet_name,
                start_row=int(spreadsheet_raw.get("start_row", 2)),
                link_column=int(spreadsheet_raw.get("link_column", 3)),
                status_column=int(spreadsheet_raw.get("status_column", 4)),
                id_column=int(spreadsheet_raw.get("id_column", 5)),
                download_column=int(spreadsheet_raw.get("download_column", 6)),
                error_column=int(spreadsheet_raw.get("error_column", 7)),
                write_headers=bool(spreadsheet_raw.get("write_headers", True)),
            ),
            browser=BrowserConfig(
                form_url=require_text(browser_raw, "form_url"),
                headless=bool(browser_raw.get("headless", False)),
                slow_mo_ms=int(browser_raw.get("slow_mo_ms", 0)),
                post_load_wait_seconds=float(browser_raw.get("post_load_wait_seconds", 1.0)),
                action_delay_seconds=float(browser_raw.get("action_delay_seconds", 0.75)),
                pre_submit_wait_seconds=float(browser_raw.get("pre_submit_wait_seconds", 2.0)),
                form_ready_timeout_seconds=int(browser_raw.get("form_ready_timeout_seconds", 180)),
                manual_solve_timeout_seconds=int(browser_raw.get("manual_solve_timeout_seconds", 900)),
                field_selector=require_text(browser_raw, "field_selector"),
                submit_selector=require_text(browser_raw, "submit_selector"),
                dl_response_url_regex=require_text(browser_raw, "dl_response_url_regex"),
                captcha_query_param=str(browser_raw.get("captcha_query_param", "captcha")),
                success_field=str(browser_raw.get("success_field", "success")),
                job_id_field=str(browser_raw.get("job_id_field", "id")),
                captcha_token_field=str(browser_raw.get("captcha_token_field", "captchaToken")),
                checkboxes=checkboxes,
            ),
            api=ApiConfig(
                token_dl_url_template=require_text(api_raw, "token_dl_url_template"),
                fmt=str(api_raw.get("format", "")),
                poll_url_template=require_text(api_raw, "poll_url_template"),
                download_base_url=require_text(api_raw, "download_base_url"),
                complete_url_field=str(api_raw.get("complete_url_field", "url")),
                success_field=str(api_raw.get("success_field", "success")),
                job_id_field=str(api_raw.get("job_id_field", "id")),
                request_timeout_seconds=int(api_raw.get("request_timeout_seconds", 60)),
                poll_interval_seconds=int(api_raw.get("poll_interval_seconds", 5)),
                poll_timeout_seconds=int(api_raw.get("poll_timeout_seconds", 900)),
            ),
            runtime=RuntimeConfig(
                database_path=database_path,
                log_path=log_path,
                output_dir=output_dir,
                token_refresh_mode=token_refresh_mode,
                max_jobs_per_run=int(runtime_raw.get("max_jobs_per_run", 0)),
                max_jobs_per_token=int(runtime_raw.get("max_jobs_per_token", 25)),
                max_token_age_seconds=int(runtime_raw.get("max_token_age_seconds", 0)),
                max_attempts_per_row=int(runtime_raw.get("max_attempts_per_row", 3)),
                refresh_token_on_start=bool(runtime_raw.get("refresh_token_on_start", False)),
                download_chunk_size=int(runtime_raw.get("download_chunk_size", 1024 * 1024)),
                extension_server_host=extension_server_host,
                extension_server_port=extension_server_port,
                concurrency=concurrency,
                download_connections=int(runtime_raw.get("download_connections", 4)),
            ),
        )


@dataclass(frozen=True)
class Job:
    row_number: int
    source_url: str
    attempts: int


@dataclass(frozen=True)
class ActiveToken:
    token_id: int
    token: str
    uses: int
    created_at: str


class EventLog:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()

    def write(self, level: str, event: str, message: str, row_number: int | None = None, **details: Any) -> None:
        payload = {
            "at": utc_now(),
            "level": level,
            "event": event,
            "row_number": row_number,
            "message": message,
            "details": details,
        }
        with self.lock:
            with self.path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(payload, ensure_ascii=True) + "\n")
        print(f"[{payload['at']}] {level.upper()} {event}: {message}")


class StateStore:
    def __init__(self, database_path: Path, event_log: EventLog) -> None:
        self.database_path = database_path
        self.event_log = event_log
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.database_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        self.init_schema()

    def close(self) -> None:
        with self.lock:
            self.conn.close()

    def init_schema(self) -> None:
        with self.lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    row_number INTEGER PRIMARY KEY,
                    source_url TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_job_id TEXT,
                    result_url TEXT,
                    zip_path TEXT,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS tokens (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    token TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    last_used_at TEXT,
                    uses INTEGER NOT NULL DEFAULT 0,
                    valid INTEGER NOT NULL DEFAULT 1,
                    invalidated_at TEXT,
                    source_row INTEGER
                );

                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    at TEXT NOT NULL,
                    level TEXT NOT NULL,
                    event TEXT NOT NULL,
                    row_number INTEGER,
                    message TEXT NOT NULL,
                    details_json TEXT NOT NULL
                );
                """
            )
            self.conn.commit()

    def event(self, level: str, event: str, message: str, row_number: int | None = None, **details: Any) -> None:
        with self.lock:
            self.conn.execute(
                """
                INSERT INTO events (at, level, event, row_number, message, details_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (utc_now(), level, event, row_number, message, json.dumps(details, ensure_ascii=True)),
            )
            self.conn.commit()
        self.event_log.write(level, event, message, row_number, **details)

    def upsert_jobs(self, links: list[tuple[int, str]]) -> None:
        now = utc_now()
        with self.lock:
            for row_number, source_url in links:
                existing = self.conn.execute(
                    "SELECT source_url FROM jobs WHERE row_number = ?",
                    (row_number,),
                ).fetchone()
                if existing is None:
                    self.conn.execute(
                        """
                        INSERT INTO jobs (row_number, source_url, status, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (row_number, source_url, STATUS_QUEUED, now, now),
                      )
                elif existing["source_url"] != source_url:
                    self.conn.execute(
                        """
                        UPDATE jobs
                        SET source_url = ?, status = ?, attempts = 0, last_job_id = NULL,
                            result_url = NULL, zip_path = NULL, error = NULL, updated_at = ?
                        WHERE row_number = ?
                        """,
                        (source_url, STATUS_QUEUED, now, row_number),
                    )
            self.conn.commit()

    def next_job(self) -> Job | None:
        with self.lock:
            row = self.conn.execute(
                """
                SELECT row_number, source_url, attempts
                FROM jobs
                WHERE status IN (?, ?)
                ORDER BY row_number ASC
                LIMIT 1
                """,
                (STATUS_QUEUED, STATUS_TOKEN_EXPIRED),
            ).fetchone()
            if row is None:
                return None
            return Job(row_number=int(row["row_number"]), source_url=str(row["source_url"]), attempts=int(row["attempts"]))

    def increment_attempts(self, job: Job) -> int:
        now = utc_now()
        with self.lock:
            self.conn.execute(
                "UPDATE jobs SET attempts = attempts + 1, updated_at = ? WHERE row_number = ?",
                (now, job.row_number),
            )
            self.conn.commit()
            row = self.conn.execute("SELECT attempts FROM jobs WHERE row_number = ?", (job.row_number,)).fetchone()
            return int(row["attempts"])

    def set_job_status(
        self,
        row_number: int,
        status: str,
        *,
        job_id: str | None = None,
        result_url: str | None = None,
        zip_path: str | None = None,
        error: str | None = None,
    ) -> None:
        with self.lock:
            self.conn.execute(
                """
                UPDATE jobs
                SET status = ?, last_job_id = COALESCE(?, last_job_id), result_url = COALESCE(?, result_url),
                    zip_path = COALESCE(?, zip_path), error = ?, updated_at = ?
                WHERE row_number = ?
                """,
                (status, job_id, result_url, zip_path, error, utc_now(), row_number),
            )
            self.conn.commit()

    def save_token(self, token: str, source_row: int | None = None) -> ActiveToken:
        with self.lock:
            cursor = self.conn.execute(
                """
                INSERT INTO tokens (token, created_at, source_row)
                VALUES (?, ?, ?)
                """,
                (token, utc_now(), source_row),
            )
            self.conn.commit()
            token_id = int(cursor.lastrowid)
        return ActiveToken(token_id=token_id, token=token, uses=0, created_at=utc_now())

    def get_active_token(self, max_uses: int, max_age_seconds: int) -> ActiveToken | None:
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT id, token, uses, created_at
                FROM tokens
                WHERE valid = 1
                ORDER BY id DESC
                """
            ).fetchall()
        now_ts = datetime.now(timezone.utc).timestamp()
        for row in rows:
            uses = int(row["uses"])
            if max_uses > 0 and uses >= max_uses:
                continue
            if max_age_seconds > 0:
                created = datetime.fromisoformat(str(row["created_at"])).timestamp()
                if now_ts - created >= max_age_seconds:
                    continue
            return ActiveToken(
                token_id=int(row["id"]),
                token=str(row["token"]),
                uses=uses,
                created_at=str(row["created_at"]),
            )
        return None

    def record_token_use(self, token_id: int) -> None:
        with self.lock:
            self.conn.execute(
                """
                UPDATE tokens
                SET uses = uses + 1, last_used_at = ?
                WHERE id = ?
                """,
                (utc_now(), token_id),
            )
            self.conn.commit()

    def invalidate_token(self, token_id: int, reason: str) -> bool:
        with self.lock:
            row = self.conn.execute("SELECT valid FROM tokens WHERE id = ?", (token_id,)).fetchone()
            if row is not None and int(row["valid"]) == 0:
                return False
            self.conn.execute(
                """
                UPDATE tokens
                SET valid = 0, invalidated_at = ?
                WHERE id = ?
                """,
                (utc_now(), token_id),
            )
            self.conn.commit()
        self.event("warning", "token_invalidated", reason, token_id=token_id)
        return True

    def reset_failed(self) -> list[int]:
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT row_number
                FROM jobs
                WHERE status = ?
                ORDER BY row_number
                """,
                (STATUS_FAILED,),
            ).fetchall()
            row_numbers = [int(row["row_number"]) for row in rows]
            cursor = self.conn.execute(
                """
                UPDATE jobs
                SET status = ?, error = NULL, updated_at = ?
                WHERE status = ?
                """,
                (STATUS_QUEUED, utc_now(), STATUS_FAILED),
            )
            self.conn.commit()
        if cursor.rowcount != len(row_numbers):
            self.event("warning", "reset_failed_count_mismatch", "Reset count differed from selected rows")
        return row_numbers

    def counts(self) -> list[tuple[str, int]]:
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT status, COUNT(*) AS count
                FROM jobs
                GROUP BY status
                ORDER BY status
                """
            ).fetchall()
        return [(str(row["status"]), int(row["count"])) for row in rows]

    def recent_failures(self, limit: int = 10) -> list[sqlite3.Row]:
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT row_number, source_url, error, updated_at
                FROM jobs
                WHERE status = ?
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (STATUS_FAILED, limit),
            ).fetchall()
        return rows

    def get_recent_tokens(self, limit: int = 5) -> list[sqlite3.Row]:
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT id, token, created_at, last_used_at, uses, valid, invalidated_at, source_row
                FROM tokens
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return rows


class WorkbookTracker:
    def __init__(self, config: SpreadsheetConfig) -> None:
        self.config = config
        self.lock = threading.Lock()

    def _sheet(self, workbook: Any) -> Any:
        if self.config.sheet:
            return workbook[self.config.sheet]
        return workbook.active

    def read_links(self) -> list[tuple[int, str]]:
        with self.lock:
            if not self.config.path.exists():
                raise FileNotFoundError(f"Workbook not found: {self.config.path}")

            load_workbook = require_dependency("openpyxl").load_workbook
            workbook = load_workbook(self.config.path)
            sheet = self._sheet(workbook)
            links: list[tuple[int, str]] = []
            row_number = self.config.start_row
            while row_number <= sheet.max_row:
                value = sheet.cell(row=row_number, column=self.config.link_column).value
                if value is not None:
                    text = str(value).strip()
                    if text:
                        links.append((row_number, text))
                row_number += 1
            workbook.close()
            return links

    def ensure_headers(self) -> None:
        if not self.config.write_headers:
            return
        with self.lock:
            load_workbook = require_dependency("openpyxl").load_workbook
            workbook = load_workbook(self.config.path)
            sheet = self._sheet(workbook)
            headers = {
                self.config.status_column: "Automation Status",
                self.config.id_column: "Job ID",
                self.config.download_column: "Downloaded ZIP",
                self.config.error_column: "Error",
            }
            for column, header in headers.items():
                if sheet.cell(row=1, column=column).value in (None, ""):
                    sheet.cell(row=1, column=column).value = header
            workbook.save(self.config.path)
            workbook.close()

    def mark_row(
        self,
        row_number: int,
        status: str,
        *,
        job_id: str | None = None,
        zip_path: str | None = None,
        error: str | None = None,
    ) -> None:
        with self.lock:
            load_workbook = require_dependency("openpyxl").load_workbook
            workbook = load_workbook(self.config.path)
            sheet = self._sheet(workbook)
            sheet.cell(row=row_number, column=self.config.status_column).value = status
            if job_id is not None:
                sheet.cell(row=row_number, column=self.config.id_column).value = job_id
            if zip_path is not None:
                sheet.cell(row=row_number, column=self.config.download_column).value = zip_path
            if error is not None:
                sheet.cell(row=row_number, column=self.config.error_column).value = error
            elif status in {STATUS_SUBMITTED, STATUS_POLLING, STATUS_DOWNLOADED, STATUS_QUEUED}:
                sheet.cell(row=row_number, column=self.config.error_column).value = None
            workbook.save(self.config.path)
            workbook.close()


class ExtensionRequestHandler(BaseHTTPRequestHandler):
    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self) -> None:
        if self.path == "/job":
            self.server.last_poll_time = time.monotonic()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            
            job = self.server.active_job
            if job is None:
                self.wfile.write(json.dumps({"status": "idle"}).encode("utf-8"))
            else:
                checkboxes = [
                    {"selector": cb.selector, "checked": cb.checked}
                    for cb in self.server.app_config.browser.checkboxes
                ]
                self.wfile.write(json.dumps({
                    "status": "pending",
                    "row_number": job.row_number,
                    "source_url": job.source_url,
                    "checkboxes": checkboxes,
                    "field_selector": self.server.app_config.browser.field_selector,
                    "submit_selector": self.server.app_config.browser.submit_selector,
                }).encode("utf-8"))
        else:
            self.send_response(404)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(b"Not Found")

    def do_POST(self) -> None:
        if self.path == "/token":
            content_length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(content_length)
            try:
                data = json.loads(body.decode("utf-8"))
            except Exception:
                self.send_response(400)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(b"Invalid JSON")
                return

            token = data.get("token")
            job_id = data.get("job_id")
            row_number = data.get("row_number")

            if not token or not job_id:
                self.send_response(400)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(b"Missing token or job_id")
                return

            active_job = self.server.active_job
            if active_job is None or (row_number is not None and active_job.row_number != int(row_number)):
                self.send_response(400)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(b"No active job matches this submission")
                return

            self.server.captured_token = token
            self.server.captured_job_id = job_id
            self.server.token_event.set()

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(json.dumps({"success": True}).encode("utf-8"))
        else:
            self.send_response(404)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(b"Not Found")

    def log_message(self, format: str, *args: Any) -> None:
        pass


class ExtensionServer(ThreadingHTTPServer):
    def __init__(self, server_address: tuple[str, int], app_config: AppConfig) -> None:
        super().__init__(server_address, ExtensionRequestHandler)
        self.app_config = app_config
        self.active_job: Job | None = None
        self.token_event = threading.Event()
        self.captured_token: str | None = None
        self.captured_job_id: str | None = None
        self.last_poll_time: float = 0.0


def start_extension_server(app_config: AppConfig, host: str, port: int) -> ExtensionServer:
    server = ExtensionServer((host, port), app_config)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


class BrowserTokenRefresher:
    def __init__(self, config: BrowserConfig, event_log: EventLog) -> None:
        self.config = config
        self.event_log = event_log
        self.response_pattern = re.compile(config.dl_response_url_regex)

    def obtain_token_and_job_id(self, source_url: str, row_number: int) -> tuple[str, str]:
        playwright_sync = require_dependency("playwright.sync_api", "playwright")
        playwright_timeout_error = playwright_sync.TimeoutError
        sync_playwright = playwright_sync.sync_playwright

        self._notify_user("Browser token refresh needed. Solve the Cloudflare challenge in the opened browser.")
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(
                headless=self.config.headless,
                slow_mo=self.config.slow_mo_ms,
            )
            context = browser.new_context()
            page = context.new_page()
            try:
                page.goto(self.config.form_url, wait_until="domcontentloaded")
                page.wait_for_selector(
                    self.config.field_selector,
                    timeout=self.config.form_ready_timeout_seconds * 1000,
                )
                self._pause(page, self.config.post_load_wait_seconds)
                field = page.locator(self.config.field_selector).first
                field.scroll_into_view_if_needed()
                self._pause(page)
                field.click()
                self._pause(page)
                field.fill(source_url)
                self._pause(page)
                for rule in self.config.checkboxes:
                    locator = page.locator(rule.selector).first
                    locator.wait_for(timeout=self.config.form_ready_timeout_seconds * 1000)
                    locator.scroll_into_view_if_needed()
                    self._pause(page)
                    if locator.is_checked() != rule.checked:
                        try:
                            locator.click()
                        except Exception:
                            locator.set_checked(rule.checked)
                        self._pause(page)
                    if locator.is_checked() != rule.checked:
                        locator.set_checked(rule.checked)
                        self._pause(page)

                self._notify_user("Form submitted. Complete the captcha if Cloudflare asks.")
                submit = page.locator(self.config.submit_selector).first
                submit.scroll_into_view_if_needed()
                self._pause(page, self.config.pre_submit_wait_seconds)
                with page.expect_response(self._matches_initial_dl_response, timeout=self.config.manual_solve_timeout_seconds * 1000) as response_info:
                    submit.click()
                response = response_info.value
                payload = response.json()
                self._validate_browser_payload(payload)
                job_id = str(payload[self.config.job_id_field])
                short_token = str(payload[self.config.captcha_token_field])
                self.event_log.write(
                    "info",
                    "browser_token_captured",
                    f"Captured token {mask_secret(short_token)} and job id {job_id}",
                    row_number,
                )
                return short_token, job_id
            except playwright_timeout_error as exc:
                raise JobFailed(f"Timed out waiting for captcha-protected dl response: {exc}") from exc
            finally:
                context.close()
                browser.close()

    def _matches_initial_dl_response(self, response: Any) -> bool:
        if not self.response_pattern.search(response.url):
            return False
        query = parse_qs(urlparse(response.url).query)
        return self.config.captcha_query_param in query

    def _validate_browser_payload(self, payload: Any) -> None:
        if not isinstance(payload, dict):
            raise JobFailed("Initial dl response was not a JSON object")
        success_value = payload.get(self.config.success_field)
        if is_failure_value(success_value):
            raise JobFailed(f"Initial dl response failed: {payload}")
        if not is_success_value(success_value):
            raise JobFailed(f"Initial dl response did not report success: {payload}")
        if not payload.get(self.config.job_id_field):
            raise JobFailed(f"Initial dl response did not contain {self.config.job_id_field}")
        if not payload.get(self.config.captcha_token_field):
            raise JobFailed(f"Initial dl response did not contain {self.config.captcha_token_field}")

    def _notify_user(self, message: str) -> None:
        print("\a", end="")
        if os.name == "nt":
            try:
                import winsound

                winsound.Beep(880, 250)
                winsound.Beep(660, 250)
            except Exception:
                pass
        self.event_log.write("info", "manual_action", message)

    def _pause(self, page: Any, seconds: float | None = None) -> None:
        delay_seconds = self.config.action_delay_seconds if seconds is None else seconds
        if delay_seconds > 0:
            page.wait_for_timeout(int(delay_seconds * 1000))


class ApiClient:
    def __init__(self, config: ApiConfig, runtime: RuntimeConfig, event_log: EventLog) -> None:
        self.config = config
        self.runtime = runtime
        self.event_log = event_log
        self.session: Any | None = None

    def _session(self) -> Any:
        if self.session is None:
            requests = require_dependency("requests")
            self.session = requests.Session()
        return self.session

    def submit_with_token(self, source_url: str, token: str) -> str:
        request_url = render_template(
            self.config.token_dl_url_template,
            source_url=source_url,
            token=token,
            fmt=self.config.fmt,
        )
        response = self._session().get(request_url, timeout=self.config.request_timeout_seconds)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise JobFailed("Token dl response was not a JSON object")

        success_value = payload.get(self.config.success_field)
        if is_failure_value(success_value):
            raise TokenExpired(f"Token rejected by API: {payload}")
        if success_value is not None and not is_success_value(success_value):
            raise JobFailed(f"Token dl response did not report success: {payload}")

        job_id = payload.get(self.config.job_id_field)
        if not job_id:
            raise JobFailed(f"Token dl response did not contain {self.config.job_id_field}: {payload}")
        return str(job_id)

    def poll_until_complete(self, job_id: str) -> str:
        deadline = time.monotonic() + self.config.poll_timeout_seconds
        last_payload: Any = None
        while time.monotonic() < deadline:
            poll_url = render_template(self.config.poll_url_template, job_id=job_id, fmt=self.config.fmt)
            response = self._session().get(poll_url, timeout=self.config.request_timeout_seconds)
            response.raise_for_status()
            payload = response.json()
            last_payload = payload
            if isinstance(payload, dict):
                success_value = payload.get(self.config.success_field)
                if is_failure_value(success_value):
                    raise JobFailed(f"Polling failed for {job_id}: {payload}")
                complete_url = get_dotted(payload, self.config.complete_url_field)
                if complete_url:
                    return str(complete_url)
            time.sleep(self.config.poll_interval_seconds)
        raise JobFailed(f"Polling timed out for {job_id}. Last response: {last_payload}")

    def download_zip(self, result_url: str, job_id: str) -> Path:
        final_url = urljoin(self.config.download_base_url.rstrip("/") + "/", result_url)
        output_dir = self.runtime.output_dir
        output_dir.mkdir(parents=True, exist_ok=True)
        output_path = output_dir / f"{job_id}.zip"

        num_connections = getattr(self.runtime, "download_connections", 4)
        if num_connections <= 1:
            return self._download_zip_single(final_url, output_path)

        try:
            head_resp = self._session().head(final_url, timeout=self.config.request_timeout_seconds)
            head_resp.raise_for_status()
            content_length_str = head_resp.headers.get("Content-Length")
            accept_ranges = head_resp.headers.get("Accept-Ranges")
            
            if not content_length_str or accept_ranges != "bytes":
                return self._download_zip_single(final_url, output_path)
            
            content_length = int(content_length_str)
        except Exception as exc:
            self.event_log.write(
                "warning",
                "download_head_failed",
                f"HEAD request failed or server doesn't support ranges. Falling back to single-threaded download. Details: {exc}"
            )
            return self._download_zip_single(final_url, output_path)

        chunk_size = content_length // num_connections
        ranges = []
        for i in range(num_connections):
            start = i * chunk_size
            end = (i + 1) * chunk_size - 1 if i < num_connections - 1 else content_length - 1
            ranges.append((i, start, end))

        from concurrent.futures import ThreadPoolExecutor
        parts_paths = [output_path.with_suffix(f".zip.part{i}") for i in range(num_connections)]
        
        self.event_log.write(
            "info",
            "download_parallel_start",
            f"Downloading {job_id}.zip ({content_length / (1024*1024):.1f} MB) in parallel using {num_connections} connections."
        )

        def download_chunk(part_idx: int, start: int, end: int) -> None:
            part_path = parts_paths[part_idx]
            headers = {"Range": f"bytes={start}-{end}"}
            import requests
            session = requests.Session()
            with session.get(final_url, headers=headers, stream=True, timeout=self.config.request_timeout_seconds) as r:
                r.raise_for_status()
                with part_path.open("wb") as f:
                    for chunk in r.iter_content(chunk_size=65536):
                        if chunk:
                            f.write(chunk)

        try:
            with ThreadPoolExecutor(max_workers=num_connections) as executor:
                futures = [
                    executor.submit(download_chunk, part_idx, start, end)
                    for part_idx, start, end in ranges
                ]
                for future in futures:
                    future.result()

            with output_path.open("wb") as final_file:
                for part_path in parts_paths:
                    with part_path.open("rb") as pf:
                        while True:
                            data = pf.read(1024 * 1024)
                            if not data:
                                break
                            final_file.write(data)
                            
        except Exception as exc:
            self.event_log.write(
                "warning",
                "download_parallel_failed",
                f"Parallel download failed. Cleaning up and falling back to single-threaded download. Details: {exc}"
            )
            for part_path in parts_paths:
                if part_path.exists():
                    try:
                        part_path.unlink()
                    except Exception:
                        pass
            if output_path.exists():
                try:
                    output_path.unlink()
                except Exception:
                    pass
            return self._download_zip_single(final_url, output_path)
        finally:
            for part_path in parts_paths:
                if part_path.exists():
                    try:
                        part_path.unlink()
                    except Exception:
                        pass

        return output_path

    def _download_zip_single(self, final_url: str, output_path: Path) -> Path:
        with self._session().get(final_url, stream=True, timeout=self.config.request_timeout_seconds) as response:
            response.raise_for_status()
            with output_path.open("wb") as handle:
                for chunk in response.iter_content(chunk_size=self.runtime.download_chunk_size):
                    if chunk:
                        handle.write(chunk)
        return output_path


class Runner:
    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.event_log = EventLog(config.runtime.log_path)
        self.state = StateStore(config.runtime.database_path, self.event_log)
        self.workbook = WorkbookTracker(config.spreadsheet)
        self.browser = BrowserTokenRefresher(config.browser, self.event_log)
        self.api = ApiClient(config.api, config.runtime, self.event_log)
        self.extension_server: ExtensionServer | None = None
        self.stop_event = threading.Event()
        self.token_lock = threading.Lock()
        self.attempt_lock = threading.Lock()
        self.attempted_this_run = 0

    def close(self) -> None:
        self.state.close()
        if self.extension_server is not None:
            try:
                self.extension_server.shutdown()
                self.extension_server.server_close()
            except Exception:
                pass
            self.extension_server = None

    def sync_workbook(self) -> int:
        self.workbook.ensure_headers()
        links = self.workbook.read_links()
        self.state.upsert_jobs(links)
        self.state.event("info", "workbook_synced", f"Synced {len(links)} workbook links")
        return len(links)

    def run(self) -> None:
        self.sync_workbook()
        self.attempted_this_run = 0
        self.stop_event.clear()

        if self.config.runtime.token_refresh_mode == "extension":
            host = self.config.runtime.extension_server_host
            port = self.config.runtime.extension_server_port
            self.event_log.write("info", "extension_server_start", f"Starting local extension server on {host}:{port}")
            try:
                self.extension_server = start_extension_server(self.config, host, port)
            except OSError as exc:
                raise ConfigError(
                    f"Failed to start local extension server on {host}:{port}. "
                    "Make sure the port is not already in use by another running workflow instance, "
                    f"or change extension_server_port in config.toml. Details: {exc}"
                ) from exc

        concurrency = getattr(self.config.runtime, "concurrency", 1)
        if concurrency < 1:
            concurrency = 1

        self.event_log.write("info", "runner_start", f"Starting runner with concurrency = {concurrency}")

        from concurrent.futures import ThreadPoolExecutor

        try:
            with ThreadPoolExecutor(max_workers=concurrency) as executor:
                futures = [executor.submit(self._worker_loop) for _ in range(concurrency)]
                while any(f.running() for f in futures):
                    time.sleep(0.5)
                for f in futures:
                    if f.done() and not f.cancelled():
                        f.result()
        except KeyboardInterrupt:
            self.event_log.write("info", "runner_interrupt", "KeyboardInterrupt detected, stopping workers...")
            self.stop_event.set()
        finally:
            if self.extension_server is not None:
                self.event_log.write("info", "extension_server_stop", "Stopping local extension server")
                try:
                    self.extension_server.shutdown()
                    self.extension_server.server_close()
                except Exception:
                    pass
                self.extension_server = None

    def _worker_loop(self) -> None:
        while not self.stop_event.is_set():
            if self.config.runtime.max_jobs_per_run > 0:
                with self.attempt_lock:
                    if self.attempted_this_run >= self.config.runtime.max_jobs_per_run:
                        break

            job = self.state.next_job()
            if job is None:
                break

            attempts = self.state.increment_attempts(job)
            with self.attempt_lock:
                self.attempted_this_run += 1

            if attempts > self.config.runtime.max_attempts_per_row:
                self._fail_job(job, f"Exceeded max attempts ({self.config.runtime.max_attempts_per_row})")
                continue

            try:
                self._run_job_process(job)
            except DependencyError:
                raise
            except Exception as exc:
                self._fail_job(job, str(exc))

    def _get_or_refresh_token(self, job: Job) -> tuple[ActiveToken, str | None]:
        # 1. Check active token first
        token = self.state.get_active_token(
            self.config.runtime.max_jobs_per_token,
            self.config.runtime.max_token_age_seconds,
        )
        if token is not None:
            return token, None

        # 2. Acquire lock to perform refresh or wait for someone else to refresh
        with self.token_lock:
            # Recheck active token inside the lock
            token = self.state.get_active_token(
                self.config.runtime.max_jobs_per_token,
                self.config.runtime.max_token_age_seconds,
            )
            if token is not None:
                return token, None

            # No valid token, must refresh!
            if self.config.runtime.token_refresh_mode == "browser":
                token, job_id = self._submit_with_browser(job)
            elif self.config.runtime.token_refresh_mode == "extension":
                token, job_id = self._submit_with_extension(job)
            else:
                token = self._prompt_for_manual_token(job.row_number)
                job_id = None  # For manual, we just get the token, caller needs to submit

            return token, job_id

    def _run_job_process(self, job: Job) -> None:
        token_retries = 0
        while not self.stop_event.is_set():
            if token_retries >= 3:
                raise JobFailed("Failed to submit job after 3 token refresh attempts")

            token, job_id = self._get_or_refresh_token(job)

            if job_id is not None:
                # This job was already submitted during browser/extension refresh!
                self.state.record_token_use(token.token_id)
                self._poll_and_download(job, job_id)
                return

            try:
                job_id = self._submit_with_saved_token(job, token)
                self.state.record_token_use(token.token_id)
                self._poll_and_download(job, job_id)
                return
            except TokenExpired as exc:
                token_retries += 1
                was_valid = self.state.invalidate_token(token.token_id, str(exc))
                if was_valid:
                    self.state.event(
                        "info",
                        "token_expired_retry",
                        f"Token {mask_secret(token.token)} expired. Invalidating and retrying job submission (attempt {token_retries}/3).",
                        job.row_number,
                    )
                else:
                    self.state.event(
                        "info",
                        "token_expired_retry",
                        f"Token {mask_secret(token.token)} was already invalidated. Retrying job submission (attempt {token_retries}/3).",
                        job.row_number,
                    )

    def _prompt_for_manual_token(self, row_number: int | None = None) -> ActiveToken:
        self.state.event(
            "info",
            "manual_token_needed",
            "Manual token refresh mode is enabled; paste a short captchaToken from Chrome",
            row_number,
        )
        short_token = prompt_for_token()
        token = self.state.save_token(short_token, row_number)
        self.state.event(
            "info",
            "manual_token_saved",
            f"Saved manual token {mask_secret(short_token)}",
            row_number,
            token_id=token.token_id,
        )
        return token

    def _submit_with_browser(self, job: Job) -> tuple[ActiveToken, str]:
        self.state.event("info", "browser_submit_start", "Opening browser for manual captcha solve", job.row_number)
        short_token, job_id = self.browser.obtain_token_and_job_id(job.source_url, job.row_number)
        token = self.state.save_token(short_token, job.row_number)
        self.state.set_job_status(job.row_number, STATUS_SUBMITTED, job_id=job_id)
        self.workbook.mark_row(job.row_number, STATUS_SUBMITTED, job_id=job_id)
        self.state.event(
            "info",
            "browser_submit_done",
            f"Browser submission created job {job_id} with token {mask_secret(short_token)}",
            job.row_number,
        )
        return token, job_id

    def _submit_with_extension(self, job: Job) -> tuple[ActiveToken, str]:
        if self.extension_server is None:
            raise RuntimeError("Extension server is not running")

        self.extension_server.active_job = job
        self.extension_server.token_event.clear()
        self.extension_server.captured_token = None
        self.extension_server.captured_job_id = None

        self.state.event(
            "info",
            "extension_token_needed",
            "Extension token refresh needed. Solve the Cloudflare challenge in the browser.",
            job.row_number,
        )
        print("\a", end="")
        if os.name == "nt":
            try:
                import winsound
                winsound.Beep(880, 250)
                winsound.Beep(660, 250)
            except Exception:
                pass

        # Open the default web browser to the form URL if the extension hasn't polled recently
        # (meaning the browser or extension isn't running). Otherwise, the extension will handle
        # opening the tab in the background without stealing focus.
        last_poll_elapsed = time.monotonic() - self.extension_server.last_poll_time
        if last_poll_elapsed > 5.0:
            self.state.event(
                "info",
                "extension_open_browser",
                f"No recent extension poll (elapsed: {last_poll_elapsed:.1f}s). Opening browser.",
                job.row_number,
            )
            webbrowser.open(self.config.browser.form_url)
        else:
            self.state.event(
                "info",
                "extension_active",
                "Extension is active and polling. Waiting for extension to open the tab in background.",
                job.row_number,
            )

        # Wait for the token to be captured by the extension (using a sleep loop to remain responsive to Ctrl+C)
        timeout = self.config.browser.manual_solve_timeout_seconds
        deadline = time.monotonic() + timeout
        while not self.extension_server.token_event.is_set():
            if self.stop_event.is_set():
                raise KeyboardInterrupt
            if time.monotonic() >= deadline:
                self.extension_server.active_job = None
                raise JobFailed(f"Timed out waiting for extension token refresh after {timeout} seconds")
            time.sleep(0.5)

        token_val = self.extension_server.captured_token
        job_id = self.extension_server.captured_job_id
        
        if token_val is None or job_id is None:
            raise JobFailed("Extension server captured invalid token data")

        self.extension_server.active_job = None

        token = self.state.save_token(token_val, job.row_number)
        self.state.set_job_status(job.row_number, STATUS_SUBMITTED, job_id=job_id)
        self.workbook.mark_row(job.row_number, STATUS_SUBMITTED, job_id=job_id)
        
        self.state.event(
            "info",
            "extension_token_saved",
            f"Saved extension token {mask_secret(token_val)} and job ID {job_id}",
            job.row_number,
            token_id=token.token_id,
        )
        return token, job_id

    def _submit_with_saved_token(self, job: Job, token: ActiveToken) -> str:
        self.state.event(
            "info",
            "api_submit_start",
            f"Submitting row with saved token {mask_secret(token.token)}",
            job.row_number,
            token_id=token.token_id,
        )
        job_id = self.api.submit_with_token(job.source_url, token.token)
        self.state.set_job_status(job.row_number, STATUS_SUBMITTED, job_id=job_id)
        self.workbook.mark_row(job.row_number, STATUS_SUBMITTED, job_id=job_id)
        self.state.event("info", "api_submit_done", f"API submission created job {job_id}", job.row_number)
        return job_id

    def _poll_and_download(self, job: Job, job_id: str) -> None:
        self.state.set_job_status(job.row_number, STATUS_POLLING, job_id=job_id)
        self.workbook.mark_row(job.row_number, STATUS_POLLING, job_id=job_id)
        self.state.event("info", "poll_start", f"Polling job {job_id}", job.row_number)
        result_url = self.api.poll_until_complete(job_id)
        output_path = self.api.download_zip(result_url, job_id)
        self.state.set_job_status(
            job.row_number,
            STATUS_DOWNLOADED,
            job_id=job_id,
            result_url=result_url,
            zip_path=str(output_path),
            error=None,
        )
        self.workbook.mark_row(job.row_number, STATUS_DOWNLOADED, job_id=job_id, zip_path=str(output_path))
        self.state.event("info", "download_done", f"Downloaded {output_path}", job.row_number)

    def _fail_job(self, job: Job, error: str) -> None:
        self.state.set_job_status(job.row_number, STATUS_FAILED, error=error)
        self.workbook.mark_row(job.row_number, STATUS_FAILED, error=error)
        self.state.event("error", "job_failed", error, job.row_number)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Captcha-assisted private batch downloader.")
    parser.add_argument("--config", default="config.toml", help="Path to config TOML file.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_config_argument(command_parser: argparse.ArgumentParser) -> None:
        command_parser.add_argument(
            "--config",
            default=argparse.SUPPRESS,
            help="Path to config TOML file.",
        )

    for name, help_text in {
        "run": "Process queued workbook rows.",
        "sync": "Sync workbook links into the state database.",
        "status": "Show queue counts and recent failures.",
        "reset-failed": "Set failed jobs back to queued.",
    }.items():
        command_parser = subparsers.add_parser(name, help=help_text)
        add_config_argument(command_parser)

    token_parser = subparsers.add_parser("add-token", help="Save a manually captured short token.")
    add_config_argument(token_parser)
    token_parser.add_argument("--token", help="Short captchaToken from your normal Chrome browser.")
    token_parser.add_argument("--source-row", type=int, default=None, help="Optional workbook row used to get the token.")
    return parser


def print_status(state: StateStore) -> None:
    print("Queue counts:")
    counts = state.counts()
    if not counts:
        print("  no jobs synced yet")
    for status, count in counts:
        print(f"  {status}: {count}")

    failures = state.recent_failures()
    if failures:
        print("\nRecent failures:")
        for row in failures:
            source_url = str(row["source_url"])
            if len(source_url) > 90:
                source_url = source_url[:87] + "..."
            print(f"  row {row['row_number']}: {row['error']} ({source_url})")

    tokens = state.get_recent_tokens(5)
    if tokens:
        print("\nRecent tokens:")
        for t in tokens:
            status = "VALID" if t["valid"] else f"INVALIDATED ({t['invalidated_at']})"
            token_str = str(t["token"])
            print(f"  ID {t['id']}: {token_str}")
            print(f"    Status: {status} | Uses: {t['uses']} | Created: {t['created_at']} | Source Row: {t['source_row']}")
    else:
        print("\nNo tokens saved yet.")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config_path = Path(args.config).resolve()
    if not config_path.exists():
        print(f"Config not found: {config_path}", file=sys.stderr)
        print("Copy config.example.toml to config.toml and fill your private values.", file=sys.stderr)
        return 2

    try:
        config = AppConfig.from_file(config_path)
        runner = Runner(config)
        try:
            if args.command == "run":
                runner.run()
            elif args.command == "sync":
                runner.sync_workbook()
            elif args.command == "status":
                print_status(runner.state)
            elif args.command == "reset-failed":
                row_numbers = runner.state.reset_failed()
                for row_number in row_numbers:
                    runner.workbook.mark_row(row_number, STATUS_QUEUED)
                print(f"Reset {len(row_numbers)} failed jobs to queued.")
            elif args.command == "add-token":
                short_token = args.token.strip() if args.token else prompt_for_token()
                if not short_token:
                    raise ConfigError("No captchaToken provided")
                token = runner.state.save_token(short_token, args.source_row)
                runner.state.event(
                    "info",
                    "manual_token_saved",
                    f"Saved manual token {mask_secret(short_token)}",
                    args.source_row,
                    token_id=token.token_id,
                )
                print(f"Saved token {mask_secret(short_token)}.")
            else:
                parser.error(f"Unknown command: {args.command}")
        finally:
            runner.close()
        return 0
    except (ConfigError, DependencyError, FileNotFoundError) as exc:
        print(f"Setup error: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Interrupted.")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
