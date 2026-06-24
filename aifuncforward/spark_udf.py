"""Spark UDF registration for forwarded Databricks AI functions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from .databricks_sql import AiParseDocumentForwarder, DatabricksSqlConfig


_CLIENT_CACHE: dict[DatabricksSqlConfig, AiParseDocumentForwarder] = {}


@dataclass(frozen=True)
class RegisteredAiParseDocumentForwarder:
    """Names registered in Spark for the forwarded parse-document function."""

    json_function_name: str
    variant_function_name: str | None = None

    def sql_call(self, content_sql: str, options_sql: str) -> str:
        """Return a SQL expression that yields the same ``VARIANT`` shape."""

        if self.variant_function_name:
            return f"{self.variant_function_name}({content_sql}, {options_sql})"
        return f"parse_json({self.json_function_name}({content_sql}, {options_sql}))"


def register_forwarded_ai_parse_document(
    spark: Any,
    *,
    config: DatabricksSqlConfig | None = None,
    function_name: str = "forwarded_ai_parse_document",
    json_function_name: str | None = None,
    env_prefix: str = "AIFUNC_FORWARD",
    create_variant_wrapper: bool = True,
    logger: Any | None = None,
) -> RegisteredAiParseDocumentForwarder:
    """Register a Spark SQL UDF for forwarding ``ai_parse_document``.

    The Python UDF returns JSON because Python UDFs are widely compatible with
    ``StringType``. When possible, a SQL wrapper with the requested
    ``function_name`` is created so callers can use
    ``forwarded_ai_parse_document(content, map(...))`` and receive ``VARIANT``.
    """

    from pyspark.sql.types import StringType

    resolved_config = config or DatabricksSqlConfig.from_env(prefix=env_prefix)
    resolved_json_name = json_function_name or f"{function_name}_json"

    def _forwarded_ai_parse_document_json(
        content: bytes | bytearray | memoryview | None,
        options: Mapping[str, Any] | None = None,
    ) -> str | None:
        client = _get_client(resolved_config)
        return client.parse_document_json(content, options)

    spark.udf.register(
        resolved_json_name,
        _forwarded_ai_parse_document_json,
        StringType(),
    )

    variant_function_name = None
    if create_variant_wrapper:
        try:
            spark.sql(
                f"""
                CREATE OR REPLACE TEMPORARY FUNCTION {function_name}(
                  content BINARY,
                  options MAP<STRING, STRING>
                )
                RETURNS VARIANT
                RETURN parse_json({resolved_json_name}(content, options))
                """
            )
            variant_function_name = function_name
        except Exception as exc:
            if logger is not None:
                logger.warning(
                    f"Could not create VARIANT SQL wrapper {function_name}; callers "
                    f"will use parse_json({resolved_json_name}(...)) instead. "
                    f"Error: {exc}"
                )

    return RegisteredAiParseDocumentForwarder(
        json_function_name=resolved_json_name,
        variant_function_name=variant_function_name,
    )


def _get_client(config: DatabricksSqlConfig) -> AiParseDocumentForwarder:
    client = _CLIENT_CACHE.get(config)
    if client is None:
        client = AiParseDocumentForwarder(config)
        _CLIENT_CACHE[config] = client
    return client
