import unittest

from aifuncforward.databricks_sql import (
    AiParseDocumentForwarder,
    DatabricksSqlConfig,
    StatementExecutionError,
    build_path_execute_payload,
    build_execute_payload,
)
from aifuncforward.files_api import _encode_api_path


class BuildExecutePayloadTest(unittest.TestCase):
    def test_builds_parameterized_ai_parse_document_statement(self):
        payload = build_execute_payload(
            warehouse_id="abc123",
            content=b"%PDF",
            options={
                "version": "2.0",
                "descriptionElementTypes": "",
                "imageOutputPath": "/Volumes/catalog/schema/volume/pages",
            },
            catalog="main",
            schema="default",
        )

        self.assertEqual(payload["warehouse_id"], "abc123")
        self.assertEqual(payload["format"], "JSON_ARRAY")
        self.assertEqual(payload["disposition"], "INLINE")
        self.assertEqual(payload["catalog"], "main")
        self.assertEqual(payload["schema"], "default")
        self.assertIn("ai_parse_document(unhex(:content_hex), map(", payload["statement"])
        self.assertIn("SELECT to_json(", payload["statement"])

        parameters = {item["name"]: item for item in payload["parameters"]}
        self.assertEqual(parameters["content_hex"]["value"], b"%PDF".hex())
        self.assertEqual(parameters["content_hex"]["type"], "STRING")
        self.assertEqual(parameters["option_key_0"]["value"], "version")
        self.assertEqual(parameters["option_value_0"]["value"], "2.0")
        self.assertEqual(parameters["option_key_2"]["value"], "imageOutputPath")
        self.assertEqual(
            parameters["option_value_2"]["value"],
            "/Volumes/catalog/schema/volume/pages",
        )

    def test_omits_options_argument_when_no_options_are_supplied(self):
        payload = build_execute_payload(
            warehouse_id="abc123",
            content=b"abc",
            options=None,
        )

        self.assertEqual(payload["statement"], "SELECT to_json(ai_parse_document(unhex(:content_hex))) AS parsed_json")
        self.assertEqual(len(payload["parameters"]), 1)

    def test_builds_path_based_read_files_statement(self):
        payload = build_path_execute_payload(
            warehouse_id="abc123",
            source_path="/Volumes/catalog/schema/volume/demo",
            options={"version": "2.0"},
            file_name_pattern="*.pdf",
        )

        self.assertIn("FROM read_files(", payload["statement"])
        self.assertIn("format => 'binaryFile'", payload["statement"])
        self.assertIn("fileNamePattern => :file_name_pattern", payload["statement"])
        self.assertIn("ai_parse_document(content, map(", payload["statement"])

        parameters = {item["name"]: item for item in payload["parameters"]}
        self.assertEqual(parameters["source_path"]["value"], "/Volumes/catalog/schema/volume/demo")
        self.assertEqual(parameters["file_name_pattern"]["value"], "*.pdf")
        self.assertEqual(parameters["option_key_0"]["value"], "version")
        self.assertEqual(parameters["option_value_0"]["value"], "2.0")


class FakeForwarder(AiParseDocumentForwarder):
    def __init__(self, response):
        super().__init__(
            DatabricksSqlConfig(
                host="https://example.cloud.databricks.com",
                token="token",
                warehouse_id="warehouse",
                poll_interval_seconds=0,
            )
        )
        self.response = response
        self.last_payload = None

    def _post(self, path, payload):
        self.last_payload = payload
        return self.response


class AiParseDocumentForwarderTest(unittest.TestCase):
    def test_parse_document_json_returns_first_inline_result(self):
        forwarder = FakeForwarder(
            {
                "status": {"state": "SUCCEEDED"},
                "result": {"data_array": [['{"document":{"elements":[]}}']]},
            }
        )

        result = forwarder.parse_document_json(b"abc", {"version": "2.0"})

        self.assertEqual(result, '{"document":{"elements":[]}}')
        self.assertEqual(forwarder.last_payload["warehouse_id"], "warehouse")

    def test_parse_document_json_returns_none_for_null_content(self):
        forwarder = FakeForwarder(
            {
                "status": {"state": "SUCCEEDED"},
                "result": {"data_array": [["should-not-be-used"]]},
            }
        )

        self.assertIsNone(forwarder.parse_document_json(None, {"version": "2.0"}))
        self.assertIsNone(forwarder.last_payload)

    def test_failed_statement_raises_with_remote_message(self):
        forwarder = FakeForwarder(
            {
                "statement_id": "stmt-1",
                "status": {
                    "state": "FAILED",
                    "error": {"message": "remote parse failed"},
                },
            }
        )

        with self.assertRaisesRegex(
            StatementExecutionError,
            "Statement stmt-1 failed: remote parse failed",
        ):
            forwarder.parse_document_json(b"abc", {"version": "2.0"})

    def test_parse_documents_at_path_json_returns_all_inline_rows(self):
        forwarder = FakeForwarder(
            {
                "status": {"state": "SUCCEEDED"},
                "result": {
                    "data_array": [
                        ["/Volumes/demo/a.pdf", '{"document":{"elements":[]}}'],
                        ["/Volumes/demo/b.docx", '{"error_status":null}'],
                    ]
                },
            }
        )

        result = forwarder.parse_documents_at_path_json(
            "/Volumes/demo",
            {"version": "2.0"},
            "*.pdf",
        )

        self.assertEqual(
            result,
            [
                {"path": "/Volumes/demo/a.pdf", "parsed_json": '{"document":{"elements":[]}}'},
                {"path": "/Volumes/demo/b.docx", "parsed_json": '{"error_status":null}'},
            ],
        )
        self.assertEqual(
            {item["name"]: item["value"] for item in forwarder.last_payload["parameters"]}["source_path"],
            "/Volumes/demo",
        )


class FilesApiTest(unittest.TestCase):
    def test_encode_api_path_preserves_path_slashes_and_escapes_spaces(self):
        self.assertEqual(
            _encode_api_path("/Volumes/cat/schema/vol/demo file.pdf"),
            "Volumes/cat/schema/vol/demo%20file.pdf",
        )


if __name__ == "__main__":
    unittest.main()
