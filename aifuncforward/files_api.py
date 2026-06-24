"""Minimal Databricks Files API client for demo file staging."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass

from .databricks_sql import DatabricksSqlConfig, StatementExecutionError


@dataclass(frozen=True)
class DatabricksFilesClient:
    """Upload local bytes to target workspace files or UC volumes."""

    config: DatabricksSqlConfig

    def upload_bytes(
        self,
        target_path: str,
        content: bytes | bytearray | memoryview,
        *,
        overwrite: bool = True,
    ) -> None:
        encoded_path = _encode_api_path(target_path)
        overwrite_value = "true" if overwrite else "false"
        self._request(
            "PUT",
            f"/api/2.0/fs/files/{encoded_path}?overwrite={overwrite_value}",
            body=bytes(content),
            content_type="application/octet-stream",
        )

    def create_directory(self, target_path: str, *, ignore_exists: bool = True) -> None:
        encoded_path = _encode_api_path(target_path)
        try:
            self._request(
                "PUT",
                f"/api/2.0/fs/directories/{encoded_path}",
                body=b"",
                content_type="application/octet-stream",
            )
        except StatementExecutionError as exc:
            message = str(exc).lower()
            if ignore_exists and (
                "already exist" in message or "already_exist" in message
            ):
                return
            raise

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: bytes,
        content_type: str,
    ) -> None:
        request = urllib.request.Request(
            f"{self.config.normalized_host}{path}",
            data=body,
            method=method,
            headers={
                "Authorization": f"Bearer {self.config.token}",
                "Content-Type": content_type,
            },
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=self.config.http_timeout_seconds,
            ) as response:
                response.read()
        except urllib.error.HTTPError as exc:
            error_body = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(error_body)
                message = parsed.get("message") or error_body
            except json.JSONDecodeError:
                message = error_body
            raise StatementExecutionError(
                f"Databricks Files API returned HTTP {exc.code}: {message}"
            ) from exc
        except urllib.error.URLError as exc:
            raise StatementExecutionError(f"Databricks Files API request failed: {exc}") from exc


def _encode_api_path(path: str) -> str:
    return urllib.parse.quote(path.lstrip("/"), safe="/")
