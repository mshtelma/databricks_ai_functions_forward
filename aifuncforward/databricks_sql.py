"""Forward ``ai_parse_document`` through the Databricks SQL Statement API.

This module intentionally uses only the Python standard library so the demo can
run in Databricks jobs without adding a wheel dependency.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Mapping


TERMINAL_FAILED_STATES = {"FAILED", "CANCELED", "CLOSED"}


class StatementExecutionError(RuntimeError):
    """Raised when the remote Databricks SQL statement cannot be completed."""


@dataclass(frozen=True)
class DatabricksSqlConfig:
    """Connection details for the target Databricks SQL warehouse."""

    host: str
    token: str
    warehouse_id: str
    wait_timeout: str = "50s"
    poll_interval_seconds: float = 2.0
    poll_timeout_seconds: float = 600.0
    http_timeout_seconds: float = 60.0
    catalog: str | None = None
    schema: str | None = None

    @classmethod
    def from_env(cls, prefix: str = "AIFUNC_FORWARD") -> "DatabricksSqlConfig":
        """Build config from environment variables.

        Preferred names are ``AIFUNC_FORWARD_*``. ``DATABRICKS_HOST`` and
        ``DATABRICKS_TOKEN`` are accepted as same-workspace demo fallbacks.
        """

        host = _required_env(
            f"{prefix}_HOST",
            fallback_names=("DATABRICKS_HOST",),
        )
        token = _required_env(
            f"{prefix}_TOKEN",
            fallback_names=("DATABRICKS_TOKEN",),
        )
        warehouse_id = _required_env(
            f"{prefix}_WAREHOUSE_ID",
            fallback_names=("DATABRICKS_SQL_WAREHOUSE_ID",),
        )
        return cls(
            host=host,
            token=token,
            warehouse_id=warehouse_id,
            wait_timeout=os.getenv(f"{prefix}_WAIT_TIMEOUT", "50s"),
            poll_interval_seconds=float(os.getenv(f"{prefix}_POLL_INTERVAL_SECONDS", "2")),
            poll_timeout_seconds=float(os.getenv(f"{prefix}_POLL_TIMEOUT_SECONDS", "600")),
            http_timeout_seconds=float(os.getenv(f"{prefix}_HTTP_TIMEOUT_SECONDS", "60")),
            catalog=os.getenv(f"{prefix}_CATALOG") or None,
            schema=os.getenv(f"{prefix}_SCHEMA") or None,
        )

    @property
    def normalized_host(self) -> str:
        host = self.host.rstrip("/")
        if host.startswith("http://") or host.startswith("https://"):
            return host
        return f"https://{host}"


class AiParseDocumentForwarder:
    """Client that calls ``ai_parse_document`` in a target workspace."""

    def __init__(self, config: DatabricksSqlConfig):
        self.config = config

    def parse_document_json(
        self,
        content: bytes | bytearray | memoryview | None,
        options: Mapping[str, Any] | None = None,
    ) -> str | None:
        """Return the full ``ai_parse_document`` result as a JSON string.

        Spark callers can wrap this with ``parse_json(...)`` to recover a
        ``VARIANT`` value with the same field-access behavior as the built-in
        function result.
        """

        if content is None:
            return None

        payload = build_execute_payload(
            warehouse_id=self.config.warehouse_id,
            content=content,
            options=options,
            wait_timeout=self.config.wait_timeout,
            catalog=self.config.catalog,
            schema=self.config.schema,
        )
        response = self._post("/api/2.0/sql/statements/", payload)
        response = self._wait_for_completion(response)
        return _extract_json_result(response)

    def parse_documents_at_path_json(
        self,
        source_path: str,
        options: Mapping[str, Any] | None = None,
        file_name_pattern: str | None = None,
    ) -> list[dict[str, str | None]]:
        """Parse documents that the target workspace can read from ``source_path``.

        This avoids the Statement Execution API parameter-size limit because
        document bytes stay in storage and SQL reads them with ``read_files``.
        """

        payload = build_path_execute_payload(
            warehouse_id=self.config.warehouse_id,
            source_path=source_path,
            options=options,
            file_name_pattern=file_name_pattern,
            wait_timeout=self.config.wait_timeout,
            catalog=self.config.catalog,
            schema=self.config.schema,
        )
        response = self._post("/api/2.0/sql/statements/", payload)
        response = self._wait_for_completion(response)
        return _extract_path_json_results(response)

    def _wait_for_completion(self, response: Mapping[str, Any]) -> Mapping[str, Any]:
        state = _statement_state(response)
        if state == "SUCCEEDED":
            return response
        if state in TERMINAL_FAILED_STATES:
            raise StatementExecutionError(_format_statement_error(response))

        statement_id = response.get("statement_id")
        if not statement_id:
            raise StatementExecutionError(
                f"Statement did not finish and no statement_id was returned: {response}"
            )

        deadline = time.monotonic() + self.config.poll_timeout_seconds
        while time.monotonic() < deadline:
            time.sleep(self.config.poll_interval_seconds)
            response = self._get(f"/api/2.0/sql/statements/{statement_id}")
            state = _statement_state(response)
            if state == "SUCCEEDED":
                return response
            if state in TERMINAL_FAILED_STATES:
                raise StatementExecutionError(_format_statement_error(response))

        raise StatementExecutionError(
            f"Timed out waiting for statement {statement_id} after "
            f"{self.config.poll_timeout_seconds}s"
        )

    def _post(self, path: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        return self._request("POST", path, payload=payload)

    def _get(self, path: str) -> Mapping[str, Any]:
        return self._request("GET", path)

    def _request(
        self,
        method: str,
        path: str,
        payload: Mapping[str, Any] | None = None,
    ) -> Mapping[str, Any]:
        url = f"{self.config.normalized_host}{path}"
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(
            url,
            data=body,
            method=method,
            headers={
                "Authorization": f"Bearer {self.config.token}",
                "Content-Type": "application/json",
            },
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=self.config.http_timeout_seconds,
            ) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            error_body = exc.read().decode("utf-8", errors="replace")
            raise StatementExecutionError(
                f"Databricks SQL API returned HTTP {exc.code}: {error_body}"
            ) from exc
        except urllib.error.URLError as exc:
            raise StatementExecutionError(f"Databricks SQL API request failed: {exc}") from exc


def build_execute_payload(
    *,
    warehouse_id: str,
    content: bytes | bytearray | memoryview,
    options: Mapping[str, Any] | None = None,
    wait_timeout: str = "50s",
    catalog: str | None = None,
    schema: str | None = None,
) -> dict[str, Any]:
    """Build a Statement Execution API payload for ``ai_parse_document``."""

    normalized_options = _normalize_options(options)
    statement = _build_statement(option_count=len(normalized_options))
    parameters = [
        {
            "name": "content_hex",
            "value": bytes(content).hex(),
            "type": "STRING",
        }
    ]
    for index, (key, value) in enumerate(normalized_options.items()):
        parameters.extend(
            [
                {"name": f"option_key_{index}", "value": key, "type": "STRING"},
                {"name": f"option_value_{index}", "value": value, "type": "STRING"},
            ]
        )

    payload: dict[str, Any] = {
        "statement": statement,
        "warehouse_id": warehouse_id,
        "parameters": parameters,
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
        "wait_timeout": wait_timeout,
        "on_wait_timeout": "CONTINUE",
    }
    if catalog:
        payload["catalog"] = catalog
    if schema:
        payload["schema"] = schema
    return payload


def build_path_execute_payload(
    *,
    warehouse_id: str,
    source_path: str,
    options: Mapping[str, Any] | None = None,
    file_name_pattern: str | None = None,
    wait_timeout: str = "50s",
    catalog: str | None = None,
    schema: str | None = None,
) -> dict[str, Any]:
    """Build a Statement Execution API payload that parses files by path."""

    normalized_options = _normalize_options(options)
    statement = _build_path_statement(option_count=len(normalized_options))
    parameters = [
        {
            "name": "source_path",
            "value": source_path,
            "type": "STRING",
        },
        {
            "name": "file_name_pattern",
            "value": file_name_pattern or "*",
            "type": "STRING",
        },
    ]
    for index, (key, value) in enumerate(normalized_options.items()):
        parameters.extend(
            [
                {"name": f"option_key_{index}", "value": key, "type": "STRING"},
                {"name": f"option_value_{index}", "value": value, "type": "STRING"},
            ]
        )

    payload: dict[str, Any] = {
        "statement": statement,
        "warehouse_id": warehouse_id,
        "parameters": parameters,
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
        "wait_timeout": wait_timeout,
        "on_wait_timeout": "CONTINUE",
    }
    if catalog:
        payload["catalog"] = catalog
    if schema:
        payload["schema"] = schema
    return payload


def _build_statement(option_count: int) -> str:
    if option_count:
        option_args = []
        for index in range(option_count):
            option_args.append(f":option_key_{index}")
            option_args.append(f":option_value_{index}")
        call = f"ai_parse_document(unhex(:content_hex), map({', '.join(option_args)}))"
    else:
        call = "ai_parse_document(unhex(:content_hex))"
    return f"SELECT to_json({call}) AS parsed_json"


def _build_path_statement(option_count: int) -> str:
    if option_count:
        option_args = []
        for index in range(option_count):
            option_args.append(f":option_key_{index}")
            option_args.append(f":option_value_{index}")
        call = f"ai_parse_document(content, map({', '.join(option_args)}))"
    else:
        call = "ai_parse_document(content)"
    return f"""
        SELECT
          path,
          to_json({call}) AS parsed_json
        FROM read_files(
          :source_path,
          format => 'binaryFile',
          fileNamePattern => :file_name_pattern
        )
        ORDER BY path
    """


def _normalize_options(options: Mapping[str, Any] | None) -> dict[str, str]:
    if not options:
        return {}
    normalized = {}
    for key, value in options.items():
        if key is None or value is None:
            continue
        normalized[str(key)] = str(value)
    return normalized


def _extract_json_result(response: Mapping[str, Any]) -> str | None:
    result = response.get("result") or {}
    data = result.get("data_array") or []
    if not data:
        return None
    row = data[0]
    if not row:
        return None
    return row[0]


def _extract_path_json_results(response: Mapping[str, Any]) -> list[dict[str, str | None]]:
    result = response.get("result") or {}
    data = result.get("data_array") or []
    rows = []
    for row in data:
        rows.append(
            {
                "path": row[0] if len(row) > 0 else None,
                "parsed_json": row[1] if len(row) > 1 else None,
            }
        )
    return rows


def _statement_state(response: Mapping[str, Any]) -> str | None:
    status = response.get("status") or {}
    return status.get("state")


def _format_statement_error(response: Mapping[str, Any]) -> str:
    status = response.get("status") or {}
    error = status.get("error") or {}
    message = error.get("message") or status.get("state") or "unknown error"
    statement_id = response.get("statement_id")
    if statement_id:
        return f"Statement {statement_id} failed: {message}"
    return f"Statement failed: {message}"


def _required_env(name: str, fallback_names: tuple[str, ...] = ()) -> str:
    for candidate in (name, *fallback_names):
        value = os.getenv(candidate)
        if value:
            return value
    names = ", ".join((name, *fallback_names))
    raise ValueError(f"Missing required environment variable. Set one of: {names}")
