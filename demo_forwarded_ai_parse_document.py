# Databricks notebook source
# MAGIC %md
# MAGIC # Demo: Forward `ai_parse_document` to another Databricks workspace
# MAGIC
# MAGIC This notebook stages large local demo files into a UC Volume and calls
# MAGIC `ai_parse_document` through the Databricks SQL Statement Execution API in a
# MAGIC target workspace. Small files are sent directly. Put supported files in
# MAGIC `files_to_convert`; for a first demo, leave `TARGET_HOST` blank and use the
# MAGIC current workspace context.

# COMMAND ----------

# MAGIC %pip install .

# COMMAND ----------

# Restart Python so the notebook driver and Spark Python workers see the
# package installed by %pip.
dbutils.library.restartPython()

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, LongType, StringType, StructField, StructType

from aifuncforward import (
    DEFAULT_DIRECT_BYTES_MAX,
    DEFAULT_PARSE_OPTIONS,
    AiParseDocumentForwarder,
    DatabricksFilesClient,
    DatabricksSqlConfig,
    build_options_map_sql,
    parse_supported_files,
)

# COMMAND ----------

# Edit these values for the demo.
INPUT_FOLDER = "files_to_convert"
TARGET_HOST = ""  # Empty means current workspace, or use https://<workspace-host>.
TARGET_WAREHOUSE_ID = "d837825f69a03500"
TARGET_VOLUME_DIR = "/Volumes/main/dbdemos_ai_agent/raw_data/tmp/ai_function_forward_demo"

DIRECT_BYTES_MAX = DEFAULT_DIRECT_BYTES_MAX
PARSE_OPTIONS = dict(DEFAULT_PARSE_OPTIONS)
COMPARE_WITH_LOCAL = False

# Leave both empty to use the current notebook context token in same-workspace
# demos. For a different workspace, store a PAT/OAuth token in a secret and set
# both constants.
TOKEN_SECRET_SCOPE = ""
TOKEN_SECRET_KEY = ""

if not TARGET_WAREHOUSE_ID or "<" in TARGET_WAREHOUSE_ID:
    raise ValueError("Set TARGET_WAREHOUSE_ID to a SQL warehouse ID.")

# COMMAND ----------

def _current_workspace_host():
    context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    return context.apiUrl().get()


def _current_context_token():
    context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    try:
        return context.apiToken().get()
    except Exception:
        return ""


def _target_token():
    if TOKEN_SECRET_SCOPE and TOKEN_SECRET_KEY:
        return dbutils.secrets.get(TOKEN_SECRET_SCOPE, TOKEN_SECRET_KEY)

    token = _current_context_token()
    if token:
        return token

    raise ValueError(
        "No token available from the notebook context. Set TOKEN_SECRET_SCOPE "
        "and TOKEN_SECRET_KEY to a secret containing a target workspace token."
    )


def _usable_volume_dir(value: str) -> str | None:
    if not value or "<" in value:
        return None
    return value


target_volume_dir = _usable_volume_dir(TARGET_VOLUME_DIR)
config = DatabricksSqlConfig(
    host=TARGET_HOST or _current_workspace_host(),
    token=_target_token(),
    warehouse_id=TARGET_WAREHOUSE_ID,
    wait_timeout="50s",
    poll_interval_seconds=2,
    poll_timeout_seconds=600,
    http_timeout_seconds=60,
)

print(f"Target host             : {config.normalized_host}")
print(f"Target warehouse ID     : {config.warehouse_id}")
print(f"Target volume directory : {target_volume_dir or '(required only for staged files)'}")
print(f"Direct byte threshold   : {DIRECT_BYTES_MAX:,} bytes")

# COMMAND ----------

documents, results = parse_supported_files(
    input_folder=INPUT_FOLDER,
    forwarder=AiParseDocumentForwarder(config),
    files_client=DatabricksFilesClient(config) if target_volume_dir else None,
    target_volume_dir=target_volume_dir,
    direct_bytes_max=DIRECT_BYTES_MAX,
    parse_options=PARSE_OPTIONS,
)

display(spark.createDataFrame([document.summary() for document in documents]))

# COMMAND ----------

result_schema = StructType(
    [
        StructField("local_path", StringType(), nullable=False),
        StructField("path", StringType(), nullable=False),
        StructField("target_path", StringType(), nullable=True),
        StructField("document_bytes", LongType(), nullable=False),
        StructField("transport", StringType(), nullable=False),
        StructField("parsed_json", StringType(), nullable=True),
    ]
)

forwarded_df = (
    spark.createDataFrame([result.as_dict() for result in results], schema=result_schema)
    .select(
        "local_path",
        "target_path",
        "document_bytes",
        "transport",
        "parsed_json",
        F.expr("parse_json(parsed_json)").alias("parsed"),
    )
)

display(forwarded_df.select("local_path", "target_path", "document_bytes", "transport"))

display(
    forwarded_df.select(
        "local_path",
        "target_path",
        "transport",
        F.expr("try_cast(parsed:error_status AS STRING)").alias("error_status"),
        F.expr("size(try_cast(parsed:document:pages AS ARRAY<VARIANT>))").alias("page_count"),
        F.expr("size(try_cast(parsed:document:elements AS ARRAY<VARIANT>))").alias("element_count"),
    )
)

# COMMAND ----------

display(
    forwarded_df.select(
        "local_path",
        "target_path",
        F.expr(
            """
            substring(
              concat_ws(
                '\\n\\n',
                transform(
                  try_cast(parsed:document:elements AS ARRAY<VARIANT>),
                  el -> try_cast(el:content AS STRING)
                )
              ),
              1,
              4000
            )
            """
        ).alias("content_preview"),
    )
)

# COMMAND ----------

display(
    forwarded_df.select(
        "local_path",
        "target_path",
        F.expr("to_json(parsed:document)").alias("raw_document_json"),
    )
)

# COMMAND ----------

if COMPARE_WITH_LOCAL:
    options_sql = build_options_map_sql(PARSE_OPTIONS)
    document_schema = StructType(
        [
            StructField("local_path", StringType(), nullable=False),
            StructField("content", BinaryType(), nullable=False),
        ]
    )
    documents_df = spark.createDataFrame(
        [(document.local_path, document.content) for document in documents],
        schema=document_schema,
    )
    local_df = documents_df.select(
        "local_path",
        F.expr(f"ai_parse_document(content, {options_sql})").alias("local_parsed"),
    )

    comparison_df = (
        forwarded_df.alias("forwarded")
        .join(local_df.alias("local"), on="local_path", how="inner")
        .select(
            "local_path",
            "target_path",
            F.expr("try_cast(forwarded.parsed:error_status AS STRING)").alias("forwarded_error_status"),
            F.expr("try_cast(local.local_parsed:error_status AS STRING)").alias("local_error_status"),
            F.expr("size(try_cast(forwarded.parsed:document:pages AS ARRAY<VARIANT>))").alias("forwarded_page_count"),
            F.expr("size(try_cast(local.local_parsed:document:pages AS ARRAY<VARIANT>))").alias("local_page_count"),
            F.expr("size(try_cast(forwarded.parsed:document:elements AS ARRAY<VARIANT>))").alias("forwarded_element_count"),
            F.expr("size(try_cast(local.local_parsed:document:elements AS ARRAY<VARIANT>))").alias("local_element_count"),
        )
    )

    display(comparison_df)
