# Forwarding `ai_parse_document`

This package contains demo helpers that let a Spark job or notebook call
`ai_parse_document` in another Databricks workspace.

The high-level notebook path is:

```text
local files_to_convert
  -> parse_supported_files(...)
     -> small files: send bytes directly as SQL parameters
     -> large files: upload to a UC Volume path in the target workspace
          -> remote SQL reads bytes with read_files(..., format => 'binaryFile')
     -> remote SQL calls ai_parse_document(content, map(...))
  -> notebook receives parsed JSON and uses parse_json(...) for display
```

For demo purposes the target can be the same workspace. Use the same host/token
and a SQL warehouse ID from the current workspace.

The lower-level Spark UDF path is still available for tiny documents or existing
Spark SQL call sites:

```text
Spark job
  -> forwarded_ai_parse_document(content, map(...))
  -> Python UDF returns JSON
  -> Databricks SQL Statement Execution API in target workspace
  -> SELECT to_json(ai_parse_document(unhex(:content_hex), map(...)))
  -> parse_json(...) restores the VARIANT shape for Spark SQL field access
```

The high-level helper avoids the Statement Execution API parameter-size limit
for real documents while keeping tiny-file demos simple. Passing document bytes
as a parameter is only suitable for small files because the demo hex-encodes
bytes before sending them to SQL.

## Job Configuration

Set these environment variables on the job cluster or task:

```bash
AIFUNC_FORWARD_ENABLED=true
AIFUNC_FORWARD_HOST=https://<target-workspace-host>
AIFUNC_FORWARD_TOKEN=<pat-or-oauth-token>
AIFUNC_FORWARD_WAREHOUSE_ID=<sql-warehouse-id>
```

Same-workspace fallback variable names are also accepted:

```bash
DATABRICKS_HOST=https://<workspace-host>
DATABRICKS_TOKEN=<token>
DATABRICKS_SQL_WAREHOUSE_ID=<sql-warehouse-id>
```

Optional settings:

```bash
AIFUNC_FORWARD_FUNCTION_NAME=forwarded_ai_parse_document
AIFUNC_FORWARD_WAIT_TIMEOUT=50s
AIFUNC_FORWARD_POLL_INTERVAL_SECONDS=2
AIFUNC_FORWARD_POLL_TIMEOUT_SECONDS=600
AIFUNC_FORWARD_CATALOG=<catalog>
AIFUNC_FORWARD_SCHEMA=<schema>
```

When `AIFUNC_FORWARD_ENABLED` is not true, `aon_job/parsing_enrichment.py`
continues to call the built-in local `ai_parse_document` directly.

## Why SQL API Instead of Model Serving

`ai_parse_document` is a Databricks SQL/PySpark function. A custom Model
Serving endpoint can wrap this package and expose an HTTP API, but that serving
endpoint would still need to call SQL internally to preserve the exact
`ai_parse_document` return shape.

Use a serving wrapper only when you want an additional stable HTTP facade or
centralized credential boundary. For same-signature Spark usage, the SQL
Statement Execution API is the direct path.

## Demo Limitations

- Document bytes are sent as a hex string parameter and decoded with
  `unhex(:content_hex)` in the target workspace. This is simple and safe for a
  tiny demo, but it doubles payload size and hits Databricks SQL parameter-size
  limits for normal documents.
- `demo_forwarded_ai_parse_document.py` sends small files directly and stages
  larger files into a UC Volume before parsing them by path. The target token
  must be allowed to write that volume path, and the target SQL warehouse must
  be allowed to read it.
- Results are returned inline from the Statement Execution API. Large documents
  may exceed inline response limits. A production version should stage document
  bytes and/or output in a table or volume visible to the target workspace.
- The UDF runs one remote SQL statement per input row. For high throughput,
  batch with a staging table in the target workspace instead of row-by-row UDF
  calls.
