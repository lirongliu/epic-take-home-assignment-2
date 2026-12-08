"""Declared-type extraction and failure classification, without infrastructure."""

import unittest

from intake_pipeline.processing.extract import ContentError, extract


class ExtractionTests(unittest.TestCase):
    def test_text_is_preserved(self):
        for extension, content in [
            ("txt", b"hello\n"),
            ("json", b'{"a": 1}\n'),
            ("csv", b"a,b\n1,2\n"),
        ]:
            with self.subTest(extension=extension):
                self.assertEqual(extract(content, extension), content.decode())
        self.assertIsNone(extract(b"binary image content", "png"))

    def test_errors_are_terminal_and_machine_readable(self):
        for content, extension, state in [
            (b"", "txt", "empty_content"),
            (b"\x89PNG\r\n\x1a\n", "json", "decode_failed"),
            (b"{", "json", "decode_failed"),
            (b"\xff", "txt", "decode_failed"),
            (b"\x00", "txt", "decode_failed"),
            (b'"unterminated', "csv", "decode_failed"),
            (b"data", "pdf", "failed"),
        ]:
            with self.subTest(content=content, extension=extension):
                with self.assertRaises(ContentError) as raised:
                    extract(content, extension)
                self.assertEqual(raised.exception.state, state)
                self.assertTrue(raised.exception.error["code"])
                self.assertTrue(raised.exception.error["message"])
