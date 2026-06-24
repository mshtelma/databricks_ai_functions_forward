"""High-level helpers for forwarding ``ai_parse_document`` calls."""

from __future__ import annotations

import posixpath
import urllib.parse
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping
from uuid import uuid4

from .databricks_sql import AiParseDocumentForwarder
from .files_api import DatabricksFilesClient


DEFAULT_DIRECT_BYTES_MAX = 400 * 1024
DEFAULT_FILE_NAME_PATTERN = "*"
DEFAULT_PARSE_OPTIONS = {
    "version": "2.0",
    "descriptionElementTypes": "",
}
DIRECT_PARAMETER = "direct_parameter"
STAGED_VOLUME = "staged_volume"
SUPPORTED_EXTENSIONS = frozenset(
    {
        ".pdf",
        ".jpg",
        ".jpeg",
        ".png",
        ".tif",
        ".tiff",
        ".doc",
        ".docx",
        ".ppt",
        ".pptx",
    }
)


class DocumentForwardingError(RuntimeError):
    """Raised when document forwarding cannot produce a complete result set."""


@dataclass(frozen=True)
class LocalDocument:
    """A local input file plus the transport selected for it."""

    path: Path
    content: bytes
    transport: str

    @property
    def file_name(self) -> str:
        return self.path.name

    @property
    def local_path(self) -> str:
        return str(self.path)

    @property
    def document_bytes(self) -> int:
        return len(self.content)

    def summary(self) -> dict[str, str | int]:
        return {
            "local_path": self.local_path,
            "document_bytes": self.document_bytes,
            "transport": self.transport,
        }


@dataclass(frozen=True)
class _StagedUpload:
    document: LocalDocument
    target_path: str


@dataclass(frozen=True)
class ForwardedParseResult:
    """Normalized parse result returned to notebooks or jobs."""

    local_path: str
    target_path: str | None
    document_bytes: int
    transport: str
    parsed_json: str | None

    @property
    def display_path(self) -> str:
        return self.target_path or self.local_path

    def as_dict(self) -> dict[str, Any]:
        row = asdict(self)
        row["path"] = self.display_path
        return row


def resolve_input_folder(folder: str | Path, *, start: Path | None = None) -> Path:
    """Resolve a local input folder, searching upward from ``start`` if needed."""

    input_folder = Path(folder)
    if input_folder.is_absolute():
        return input_folder

    root = start or Path.cwd()
    for candidate in (root, *root.parents):
        resolved = candidate / input_folder
        if resolved.exists():
            return resolved
    return root / input_folder


def discover_supported_files(
    folder: str | Path,
    *,
    supported_extensions: Iterable[str] = SUPPORTED_EXTENSIONS,
) -> list[Path]:
    """Return supported files directly inside ``folder``."""

    input_folder = Path(folder)
    if not input_folder.exists():
        raise FileNotFoundError(f"Input folder does not exist: {input_folder}")

    extensions = {extension.lower() for extension in supported_extensions}
    files = sorted(
        path
        for path in input_folder.iterdir()
        if path.is_file() and path.suffix.lower() in extensions
    )
    if not files:
        supported = ", ".join(sorted(extensions))
        raise FileNotFoundError(
            f"No supported files found in input folder: {input_folder}. "
            f"Supported extensions: {supported}"
        )
    return files


def load_local_documents(
    paths: Iterable[Path],
    *,
    direct_bytes_max: int = DEFAULT_DIRECT_BYTES_MAX,
) -> list[LocalDocument]:
    """Read local files and classify each one by forwarding transport."""

    documents = []
    for path in paths:
        content = path.read_bytes()
        if len(content) <= direct_bytes_max:
            transport = DIRECT_PARAMETER
        else:
            transport = STAGED_VOLUME
        documents.append(LocalDocument(path=path, content=content, transport=transport))
    return documents


class HybridAiParseDocumentForwarder:
    """Forward documents directly when small and through a staged volume when large."""

    def __init__(
        self,
        *,
        forwarder: AiParseDocumentForwarder,
        files_client: DatabricksFilesClient | None = None,
        target_volume_dir: str | None = None,
        direct_bytes_max: int = DEFAULT_DIRECT_BYTES_MAX,
        parse_options: Mapping[str, Any] | None = None,
        file_name_pattern: str = DEFAULT_FILE_NAME_PATTERN,
        run_id_factory: Callable[[], str] | None = None,
    ):
        self.forwarder = forwarder
        self.files_client = files_client
        self.target_volume_dir = target_volume_dir.rstrip("/") if target_volume_dir else None
        self.direct_bytes_max = direct_bytes_max
        if parse_options is None:
            self.parse_options = dict(DEFAULT_PARSE_OPTIONS)
        else:
            self.parse_options = dict(parse_options)
        self.file_name_pattern = file_name_pattern
        self.run_id_factory = run_id_factory or (lambda: uuid4().hex)

    def parse_files(self, paths: Iterable[Path]) -> list[ForwardedParseResult]:
        """Read and parse local files with the hybrid transport strategy."""

        documents = load_local_documents(paths, direct_bytes_max=self.direct_bytes_max)
        if not documents:
            raise DocumentForwardingError("No documents were provided for parsing.")
        return self.parse_documents(documents)

    def parse_documents(
        self,
        documents: Iterable[LocalDocument],
    ) -> list[ForwardedParseResult]:
        documents = list(documents)
        if not documents:
            raise DocumentForwardingError("No documents were provided for parsing.")

        direct_documents = [
            document for document in documents if document.transport == DIRECT_PARAMETER
        ]
        staged_documents = [
            document for document in documents if document.transport == STAGED_VOLUME
        ]

        results = []
        results.extend(self._parse_direct_documents(direct_documents))
        results.extend(self._parse_staged_documents(staged_documents))
        self._validate_complete(documents, results)
        return sorted(results, key=lambda result: result.local_path)

    def _parse_direct_documents(
        self,
        documents: Iterable[LocalDocument],
    ) -> list[ForwardedParseResult]:
        results = []
        for document in documents:
            parsed_json = self.forwarder.parse_document_json(
                document.content,
                options=self.parse_options,
            )
            if parsed_json is None:
                raise DocumentForwardingError(
                    "Remote SQL returned no inline parse result for direct document. "
                    f"local_path={document.local_path!r}; "
                    f"document_bytes={document.document_bytes}"
                )
            results.append(
                ForwardedParseResult(
                    local_path=document.local_path,
                    target_path=None,
                    document_bytes=document.document_bytes,
                    transport=DIRECT_PARAMETER,
                    parsed_json=parsed_json,
                )
            )
        return results

    def _parse_staged_documents(
        self,
        documents: Iterable[LocalDocument],
    ) -> list[ForwardedParseResult]:
        documents = list(documents)
        if not documents:
            return []
        if not self.target_volume_dir:
            raise ValueError(
                "At least one file is larger than direct_bytes_max. Set "
                "target_volume_dir to a UC Volume directory in the target workspace."
            )
        if self.files_client is None:
            raise ValueError("files_client is required for staged volume forwarding.")

        target_run_dir = f"{self.target_volume_dir}/{self.run_id_factory()}"
        self.files_client.create_directory(self.target_volume_dir)
        self.files_client.create_directory(target_run_dir)

        staged_uploads = []
        staged_by_key = {}
        for document in documents:
            target_path = f"{target_run_dir}/{document.file_name}"
            self.files_client.upload_bytes(target_path, document.content, overwrite=True)
            upload = _StagedUpload(document=document, target_path=target_path)
            staged_uploads.append(upload)
            for key in _path_match_keys(target_path):
                staged_by_key.setdefault(key, upload)

        staged_rows = self.forwarder.parse_documents_at_path_json(
            target_run_dir,
            options=self.parse_options,
            file_name_pattern=self.file_name_pattern,
        )
        if not staged_rows:
            raise DocumentForwardingError(
                _format_no_staged_rows_error(
                    staged_uploads=staged_uploads,
                    target_run_dir=target_run_dir,
                    file_name_pattern=self.file_name_pattern,
                )
            )

        results = []
        unmatched_rows = []
        matched_target_paths = set()
        for row in staged_rows:
            upload = _find_staged_upload(row.get("path"), staged_by_key)
            if upload is None:
                unmatched_rows.append(row)
                continue
            matched_target_paths.add(upload.target_path)
            results.append(
                ForwardedParseResult(
                    local_path=upload.document.local_path,
                    target_path=upload.target_path,
                    document_bytes=upload.document.document_bytes,
                    transport=STAGED_VOLUME,
                    parsed_json=row.get("parsed_json"),
                )
            )
        missing_uploads = [
            upload
            for upload in staged_uploads
            if upload.target_path not in matched_target_paths
        ]
        if missing_uploads:
            raise DocumentForwardingError(
                _format_unmatched_staged_rows_error(
                    missing_uploads=missing_uploads,
                    unmatched_rows=unmatched_rows,
                    staged_rows=staged_rows,
                    target_run_dir=target_run_dir,
                    file_name_pattern=self.file_name_pattern,
                )
            )
        return results

    @staticmethod
    def _validate_complete(
        documents: Iterable[LocalDocument],
        results: Iterable[ForwardedParseResult],
    ) -> None:
        documents = list(documents)
        results = list(results)
        if not results:
            raise DocumentForwardingError(
                "No documents were parsed. "
                f"document_count={len(documents)}; "
                f"transport_counts={_format_transport_counts(documents)}"
            )

        parsed_local_paths = {result.local_path for result in results}
        missing = sorted(
            document.local_path
            for document in documents
            if document.local_path not in parsed_local_paths
        )
        if missing:
            raise DocumentForwardingError(
                "Document forwarding incomplete. "
                f"parsed_count={len(results)}; document_count={len(documents)}; "
                f"missing_documents={_format_sample(missing)}"
            )


def parse_supported_files(
    *,
    input_folder: str | Path,
    forwarder: AiParseDocumentForwarder,
    files_client: DatabricksFilesClient | None = None,
    target_volume_dir: str | None = None,
    direct_bytes_max: int = DEFAULT_DIRECT_BYTES_MAX,
    parse_options: Mapping[str, Any] | None = None,
    file_name_pattern: str = DEFAULT_FILE_NAME_PATTERN,
) -> tuple[list[LocalDocument], list[ForwardedParseResult]]:
    """Discover supported local files and parse them with hybrid forwarding."""

    resolved_folder = resolve_input_folder(input_folder)
    paths = discover_supported_files(resolved_folder)
    documents = load_local_documents(paths, direct_bytes_max=direct_bytes_max)
    hybrid_forwarder = HybridAiParseDocumentForwarder(
        forwarder=forwarder,
        files_client=files_client,
        target_volume_dir=target_volume_dir,
        direct_bytes_max=direct_bytes_max,
        parse_options=parse_options,
        file_name_pattern=file_name_pattern,
    )
    results = hybrid_forwarder.parse_documents(documents)
    return documents, results


def build_options_map_sql(options: Mapping[str, Any]) -> str:
    """Build a Spark SQL ``map(...)`` expression for local comparison calls."""

    return "map(" + ", ".join(
        item
        for key, value in options.items()
        for item in (_sql_string(str(key)), _sql_string(str(value)))
    ) + ")"


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _find_staged_upload(
    returned_path: str | None,
    staged_by_key: Mapping[str, _StagedUpload],
) -> _StagedUpload | None:
    for key in _path_match_keys(returned_path):
        upload = staged_by_key.get(key)
        if upload is not None:
            return upload
    return None


def _path_match_keys(path: str | None) -> set[str]:
    """Build stable match keys for Databricks file paths.

    ``read_files`` can return URI-prefixed or URL-encoded paths depending on
    runtime and storage location. Matching on all normalized forms keeps the
    demo independent of that formatting detail.
    """

    if not path:
        return set()

    candidates = {path}
    candidates.add(urllib.parse.unquote(path))

    for candidate in tuple(candidates):
        parsed = urllib.parse.urlparse(candidate)
        if parsed.scheme in {"dbfs", "file"} and parsed.path:
            candidates.add(parsed.path)
        if candidate.startswith("dbfs:"):
            candidates.add(candidate.removeprefix("dbfs:"))
        if candidate.startswith("file:"):
            candidates.add(candidate.removeprefix("file:"))
        if candidate.startswith("/dbfs/"):
            candidates.add(candidate.removeprefix("/dbfs"))

    keys = set()
    for candidate in candidates:
        decoded = urllib.parse.unquote(candidate).rstrip("/")
        normalized = candidate.rstrip("/")
        for value in (normalized, decoded):
            if not value:
                continue
            keys.add(value)
            basename = posixpath.basename(value)
            if basename:
                keys.add(basename)
    return keys


def _format_no_staged_rows_error(
    *,
    staged_uploads: Iterable[_StagedUpload],
    target_run_dir: str,
    file_name_pattern: str,
) -> str:
    return (
        "No staged documents were returned by remote read_files/ai_parse_document. "
        f"target_run_dir={target_run_dir!r}; "
        f"file_name_pattern={file_name_pattern!r}; "
        f"uploaded_files={_format_uploads(staged_uploads)}. "
        "Check that TARGET_VOLUME_DIR is a UC Volume path in the target workspace, "
        "the target token can write it, and the target SQL warehouse can read it."
    )


def _format_unmatched_staged_rows_error(
    *,
    missing_uploads: Iterable[_StagedUpload],
    unmatched_rows: Iterable[Mapping[str, str | None]],
    staged_rows: Iterable[Mapping[str, str | None]],
    target_run_dir: str,
    file_name_pattern: str,
) -> str:
    unmatched_paths = [row.get("path") for row in unmatched_rows if row.get("path")]
    returned_paths = [row.get("path") for row in staged_rows if row.get("path")]
    return (
        "Remote staged parse rows could not be matched to uploaded documents. "
        f"target_run_dir={target_run_dir!r}; "
        f"file_name_pattern={file_name_pattern!r}; "
        f"returned_paths={_format_sample(unmatched_paths or returned_paths)}; "
        f"missing_uploads={_format_uploads(missing_uploads)}. "
        "This usually means the target SQL warehouse read a different directory "
        "or returned paths in an unexpected format."
    )


def _format_uploads(staged_uploads: Iterable[_StagedUpload]) -> str:
    values = [
        (
            f"{upload.document.file_name} "
            f"({upload.document.document_bytes} bytes -> {upload.target_path})"
        )
        for upload in staged_uploads
    ]
    return _format_sample(values)


def _format_transport_counts(documents: Iterable[LocalDocument]) -> str:
    counts: dict[str, int] = {}
    for document in documents:
        counts[document.transport] = counts.get(document.transport, 0) + 1
    return ", ".join(
        f"{transport}={count}"
        for transport, count in sorted(counts.items())
    ) or "none"


def _format_sample(values: Iterable[Any], *, limit: int = 10) -> str:
    values = [str(value) for value in values]
    shown = values[:limit]
    suffix = "" if len(values) <= limit else f", ... ({len(values) - limit} more)"
    return "[" + ", ".join(repr(value) for value in shown) + suffix + "]"
