"""Corpus contract tests, runnable with unittest or pytest."""

from collections import Counter
import csv
import hashlib
import io
import json
from pathlib import Path
import struct
import subprocess
import tempfile
import unittest
import zlib

from intake_pipeline.corpus.generator import build_corpus, canonical_json, generate, verify


class CorpusTests(unittest.TestCase):
    def test_counts_duplicates_and_manifest_for_every_supported_size(self):
        for size in range(50, 501):
            manifest, files = build_corpus(42, size, "tenant-a")
            self.assertEqual(len(files), size)
            self.assertEqual(len(manifest["files"]), size)
            duplicates = sum(count - 1 for count in Counter(files.values()).values())
            self.assertLessEqual(abs(duplicates - size / 10), 2)
            self.assertEqual(duplicates, size // 10)
            self.assertEqual(sum(not e["expects_annotation"] for e in manifest["files"]), 2)
            self.assertEqual(manifest["totals"]["bytes"], sum(map(len, files.values())))
            for entry in manifest["files"]:
                data = files[entry["path"]]
                self.assertEqual(entry["sha256"], hashlib.sha256(data).hexdigest())
                self.assertEqual(entry["bytes"], len(data))
                if entry["duplicate_of"]:
                    self.assertEqual(data, files[entry["duplicate_of"]])
                    self.assertEqual(Path(entry["path"]).suffix,
                                     Path(entry["duplicate_of"]).suffix)
            digest = manifest.pop("digest")
            self.assertEqual(digest, hashlib.sha256(canonical_json(manifest)).hexdigest())

    def test_determinism_and_tenant_independence(self):
        first = build_corpus(-123, 500, "tenant-a")
        self.assertEqual(first, build_corpus(-123, 500, "tenant-a"))
        other = build_corpus(-123, 500, "tenant-b")
        self.assertEqual(first[1], other[1])
        self.assertNotEqual(first[0]["corpus_id"], other[0]["corpus_id"])
        self.assertNotEqual(first[1], build_corpus(124, 500, "tenant-a")[1])
        self.assertNotEqual(first[1]["document-0000.txt"],
                            build_corpus(-123, 400, "tenant-a")[1]["document-0000.txt"])

    def test_formats_and_edge_cases(self):
        manifest, files = build_corpus(7, 50, "tenant-a")
        for entry in manifest["files"]:
            data = files[entry["path"]]
            if entry["edge_case"] == "empty_content":
                self.assertEqual(data, b"")
                continue
            if entry["edge_case"] == "decode_failed":
                with self.assertRaises((UnicodeDecodeError, json.JSONDecodeError)):
                    json.loads(data)
            elif entry["extension"] == "json":
                self.assertIn("content", json.loads(data))
            elif entry["extension"] == "csv":
                self.assertEqual(len(list(csv.DictReader(io.StringIO(data.decode())))), 1)
            elif entry["extension"] == "txt":
                self.assertIn("Content:", data.decode())
            if entry["extension"] == "png" or entry["edge_case"] == "decode_failed":
                self.assertEqual(data[:8], b"\x89PNG\r\n\x1a\n")
                offset, chunks = 8, {}
                while offset < len(data):
                    length = struct.unpack(">I", data[offset:offset + 4])[0]
                    kind = data[offset + 4:offset + 8]
                    body = data[offset + 8:offset + 8 + length]
                    crc = struct.unpack(">I", data[offset + 8 + length:offset + 12 + length])[0]
                    self.assertEqual(crc, zlib.crc32(kind + body))
                    chunks[kind] = body
                    offset += length + 12
                self.assertEqual(struct.unpack(">IIBBBBB", chunks[b"IHDR"]),
                                 (8, 8, 8, 2, 0, 0, 0))
                raw = zlib.decompress(chunks[b"IDAT"])
                self.assertEqual(len(raw), 8 * 25)
                self.assertEqual(raw[::25], b"\x00" * 8)
                self.assertEqual(chunks[b"IEND"], b"")

    def test_write_verify_and_force(self):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "corpus"
            generate(out, 42, 50, "tenant-a")
            self.assertTrue(verify(out)["verified"])
            with self.assertRaises(ValueError):
                generate(out, 42, 50, "tenant-a")
            (out / "files/document-0000.txt").write_bytes(b"changed")
            (out / "files/document-0001.json").unlink()
            (out / "extra.txt").write_text("extra")
            result = verify(out)
            self.assertFalse(result["verified"])
            self.assertEqual(result["changed"], ["files/document-0000.txt"])
            self.assertEqual(result["missing"], ["files/document-0001.json"])
            self.assertEqual(result["extra"], ["extra.txt"])
            generate(out, 42, 50, "tenant-a", force=True)
            self.assertTrue(verify(out)["verified"])
            manifest_path = out / "manifest.json"
            manifest = json.loads(manifest_path.read_bytes())
            manifest["digest"] = "tampered"
            manifest_path.write_bytes(canonical_json(manifest) + b"\n")
            self.assertEqual(verify(out)["changed"], ["manifest.json"])

    def test_invalid_arguments(self):
        for seed, size, tenant in [(1, 49, "a"), (1, 501, "a"), (True, 50, "a"),
                                   (1, 50, ""), (1, 50, None)]:
            with self.assertRaises(ValueError):
                build_corpus(seed, size, tenant)

    def test_cli_round_trip(self):
        executable = str(Path(__file__).resolve().parents[1] / "intake")
        with tempfile.TemporaryDirectory() as directory:
            out = str(Path(directory) / "corpus")
            result = subprocess.run([executable, "corpus", "--seed", "42", "--size", "50",
                                     "--tenant", "tenant-a", "--out", out],
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout)["items"], 50)
            result = subprocess.run([executable, "corpus", "--out", out, "--verify"],
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(json.loads(result.stdout)["verified"])
            (Path(out) / "files/edge/empty.txt").write_text("changed")
            result = subprocess.run([executable, "corpus", "--out", out, "--verify"],
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            self.assertFalse(json.loads(result.stdout)["verified"])


if __name__ == "__main__":
    unittest.main()
