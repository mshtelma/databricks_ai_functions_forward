import tempfile
import unittest
from pathlib import Path

from aifuncforward import (
    DIRECT_PARAMETER,
    STAGED_VOLUME,
    DocumentForwardingError,
    HybridAiParseDocumentForwarder,
    build_options_map_sql,
    discover_supported_files,
    load_local_documents,
)


class FakeForwarder:
    def __init__(self):
        self.direct_calls = []
        self.path_calls = []

    def parse_document_json(self, content, options=None):
        self.direct_calls.append((bytes(content), dict(options or {})))
        return '{"document":{"elements":[{"content":"direct"}]}}'

    def parse_documents_at_path_json(self, source_path, options=None, file_name_pattern=None):
        self.path_calls.append((source_path, dict(options or {}), file_name_pattern))
        return [
            {
                "path": f"{source_path}/large.pdf",
                "parsed_json": '{"document":{"elements":[{"content":"staged"}]}}',
            }
        ]


class FakeFilesClient:
    def __init__(self):
        self.created_directories = []
        self.uploads = []

    def create_directory(self, target_path):
        self.created_directories.append(target_path)

    def upload_bytes(self, target_path, content, *, overwrite=True):
        self.uploads.append((target_path, bytes(content), overwrite))


class FileDiscoveryTest(unittest.TestCase):
    def test_discovers_supported_files_only(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            folder = Path(tmpdir)
            (folder / "a.pdf").write_bytes(b"a")
            (folder / "b.DOCX").write_bytes(b"b")
            (folder / "ignore.txt").write_text("ignore")

            files = discover_supported_files(folder)

            self.assertEqual([path.name for path in files], ["a.pdf", "b.DOCX"])

    def test_load_local_documents_classifies_by_size(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            folder = Path(tmpdir)
            small = folder / "small.pdf"
            large = folder / "large.pdf"
            small.write_bytes(b"abc")
            large.write_bytes(b"abcdef")

            documents = load_local_documents([small, large], direct_bytes_max=3)

            self.assertEqual(documents[0].transport, DIRECT_PARAMETER)
            self.assertEqual(documents[1].transport, STAGED_VOLUME)


class HybridForwarderTest(unittest.TestCase):
    def test_routes_small_direct_and_large_through_staged_volume(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            folder = Path(tmpdir)
            small = folder / "small.pdf"
            large = folder / "large.pdf"
            small.write_bytes(b"abc")
            large.write_bytes(b"abcdef")
            documents = load_local_documents([small, large], direct_bytes_max=3)

            forwarder = FakeForwarder()
            files_client = FakeFilesClient()
            hybrid = HybridAiParseDocumentForwarder(
                forwarder=forwarder,
                files_client=files_client,
                target_volume_dir="/Volumes/cat/schema/vol/demo",
                direct_bytes_max=3,
                parse_options={"version": "2.0"},
                run_id_factory=lambda: "run-1",
            )

            results = hybrid.parse_documents(documents)

            self.assertEqual(len(results), 2)
            self.assertEqual(len(forwarder.direct_calls), 1)
            self.assertEqual(forwarder.direct_calls[0][0], b"abc")
            self.assertEqual(
                files_client.created_directories,
                ["/Volumes/cat/schema/vol/demo", "/Volumes/cat/schema/vol/demo/run-1"],
            )
            self.assertEqual(
                files_client.uploads,
                [("/Volumes/cat/schema/vol/demo/run-1/large.pdf", b"abcdef", True)],
            )
            self.assertEqual(
                forwarder.path_calls,
                [
                    (
                        "/Volumes/cat/schema/vol/demo/run-1",
                        {"version": "2.0"},
                        "*",
                    )
                ],
            )
            self.assertEqual(
                [(result.local_path.endswith(".pdf"), result.transport) for result in results],
                [(True, STAGED_VOLUME), (True, DIRECT_PARAMETER)],
            )

    def test_empty_parse_options_are_preserved(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "small.pdf"
            path.write_bytes(b"abc")
            documents = load_local_documents([path], direct_bytes_max=3)

            forwarder = FakeForwarder()
            hybrid = HybridAiParseDocumentForwarder(
                forwarder=forwarder,
                parse_options={},
            )

            hybrid.parse_documents(documents)

            self.assertEqual(forwarder.direct_calls[0][1], {})

    def test_large_file_requires_target_volume_dir(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "large.pdf"
            path.write_bytes(b"abcdef")
            documents = load_local_documents([path], direct_bytes_max=3)

            hybrid = HybridAiParseDocumentForwarder(
                forwarder=FakeForwarder(),
                direct_bytes_max=3,
            )

            with self.assertRaisesRegex(ValueError, "target_volume_dir"):
                hybrid.parse_documents(documents)

    def test_missing_staged_result_raises(self):
        class MissingResultForwarder(FakeForwarder):
            def parse_documents_at_path_json(self, source_path, options=None, file_name_pattern=None):
                return []

        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "large.pdf"
            path.write_bytes(b"abcdef")
            documents = load_local_documents([path], direct_bytes_max=3)

            hybrid = HybridAiParseDocumentForwarder(
                forwarder=MissingResultForwarder(),
                files_client=FakeFilesClient(),
                target_volume_dir="/Volumes/cat/schema/vol/demo",
                direct_bytes_max=3,
                run_id_factory=lambda: "run-1",
            )

            with self.assertRaisesRegex(
                DocumentForwardingError,
                "No staged documents were returned.*target_run_dir=.*run-1.*large.pdf",
            ):
                hybrid.parse_documents(documents)

    def test_staged_result_matches_uri_prefixed_encoded_path(self):
        class EncodedUriForwarder(FakeForwarder):
            def parse_documents_at_path_json(self, source_path, options=None, file_name_pattern=None):
                return [
                    {
                        "path": f"file:{source_path}/large%20file.pdf",
                        "parsed_json": '{"document":{"elements":[{"content":"staged"}]}}',
                    }
                ]

        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "large file.pdf"
            path.write_bytes(b"abcdef")
            documents = load_local_documents([path], direct_bytes_max=3)

            hybrid = HybridAiParseDocumentForwarder(
                forwarder=EncodedUriForwarder(),
                files_client=FakeFilesClient(),
                target_volume_dir="/Volumes/cat/schema/vol/demo",
                direct_bytes_max=3,
                run_id_factory=lambda: "run-1",
            )

            results = hybrid.parse_documents(documents)

            self.assertEqual(len(results), 1)
            self.assertEqual(results[0].local_path, str(path))
            self.assertEqual(
                results[0].target_path,
                "/Volumes/cat/schema/vol/demo/run-1/large file.pdf",
            )

    def test_unmatched_staged_result_raises_with_remote_paths(self):
        class UnmatchedResultForwarder(FakeForwarder):
            def parse_documents_at_path_json(self, source_path, options=None, file_name_pattern=None):
                return [
                    {
                        "path": f"{source_path}/other.pdf",
                        "parsed_json": '{"document":{"elements":[]}}',
                    }
                ]

        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "large.pdf"
            path.write_bytes(b"abcdef")
            documents = load_local_documents([path], direct_bytes_max=3)

            hybrid = HybridAiParseDocumentForwarder(
                forwarder=UnmatchedResultForwarder(),
                files_client=FakeFilesClient(),
                target_volume_dir="/Volumes/cat/schema/vol/demo",
                direct_bytes_max=3,
                run_id_factory=lambda: "run-1",
            )

            with self.assertRaisesRegex(
                DocumentForwardingError,
                "Remote staged parse rows could not be matched.*other.pdf.*large.pdf",
            ):
                hybrid.parse_documents(documents)


class SqlExpressionTest(unittest.TestCase):
    def test_build_options_map_sql_escapes_quotes(self):
        self.assertEqual(
            build_options_map_sql({"version": "2.0", "note": "Bob's doc"}),
            "map('version', '2.0', 'note', 'Bob''s doc')",
        )


if __name__ == "__main__":
    unittest.main()
