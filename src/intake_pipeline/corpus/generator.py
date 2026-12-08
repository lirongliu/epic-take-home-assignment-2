"""Small, deterministic test corpora. No runtime dependencies or random state."""

import hashlib
import json
from pathlib import Path
import shutil
import struct
import zlib


def canonical_json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def png(pixels: bytes) -> bytes:
    """Encode an 8x8 RGB PNG using one uncompressed DEFLATE block.

    Avoid a compression algorithm whose output might change between library versions.
    """
    def chunk(kind: bytes, data: bytes) -> bytes:
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data)))

    scanlines = b"".join(b"\x00" + pixels[row * 24:(row + 1) * 24] for row in range(8))
    length = len(scanlines)
    compressed = (b"\x78\x01\x01" + struct.pack("<HH", length, length ^ 0xFFFF)
                  + scanlines + struct.pack(">I", zlib.adler32(scanlines)))
    return (b"\x89PNG\r\n\x1a\n"
            + chunk(b"IHDR", struct.pack(">IIBBBBB", 8, 8, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", compressed) + chunk(b"IEND", b""))


def build_corpus(seed: int, size: int, tenant: str) -> tuple[dict, dict[str, bytes]]:
    """Return the manifest and files, with paths relative to files/."""
    if type(seed) is not int or type(size) is not int or not 50 <= size <= 500:
        raise ValueError("seed must be an integer and size must be an integer from 50 to 500")
    if not isinstance(tenant, str) or not tenant.strip():
        raise ValueError("tenant must be a non-empty string")

    files = {}
    entries = []

    def add(path: str, data: bytes, *, duplicate_of=None, edge_case=None):
        files[path] = data
        entries.append({
            "order": len(entries), "path": path, "extension": path.rsplit(".", 1)[1],
            "bytes": len(data), "sha256": sha256(data),
            "role": "edge_case" if edge_case else "duplicate" if duplicate_of else "original",
            "duplicate_of": duplicate_of, "edge_case": edge_case,
            "expected_outcome": edge_case or "success", "expects_annotation": edge_case is None,
        })

    duplicate_count = size // 10
    for index in range(size - duplicate_count - 2):
        token = hashlib.sha256(f"{seed}:{size}:{index}".encode()).digest()
        extension = ("txt", "json", "csv", "png")[index % 4]
        if extension == "txt":
            data = f"Document {index}\nContent: {token.hex()}\n".encode()
        elif extension == "json":
            data = canonical_json({"index": index, "content": token.hex()}) + b"\n"
        elif extension == "csv":
            data = f"index,content\n{index},{token.hex()}\n".encode()
        else:
            data = png(token * 6)
        add(f"document-{index:04d}.{extension}", data)

    originals = list(files)
    for index in range(duplicate_count):
        source = originals[index]
        add(f"duplicates/copy-{index:04d}.{source.rsplit('.', 1)[1]}",
            files[source], duplicate_of=source)

    add("edge/empty.txt", b"", edge_case="empty_content")
    edge_pixels = hashlib.sha256(f"{seed}:{size}:malformed".encode()).digest() * 6
    add("edge/malformed.json", png(edge_pixels), edge_case="decode_failed")
    arguments = {"seed": seed, "size": size, "tenant": tenant}
    manifest = {
        "corpus_id": sha256(canonical_json(arguments)), "arguments": arguments,
        "totals": {"items": size, "bytes": sum(map(len, files.values())),
                   "duplicates": duplicate_count, "edge_cases": 2,
                   "expects_annotation": size - 2},
        "edge_cases": {entry["edge_case"]: entry["path"] for entry in entries if entry["edge_case"]},
        "files": entries,
    }
    manifest["digest"] = sha256(canonical_json(manifest))
    return manifest, files


def generate(out: Path, seed: int, size: int, tenant: str, force: bool = False) -> dict:
    manifest, files = build_corpus(seed, size, tenant)
    if out.is_symlink():
        raise ValueError("output directory must not be a symlink")
    resolved = out.resolve()
    if resolved == Path.cwd() or resolved in Path.cwd().parents:
        raise ValueError("output directory must not be the working directory or its ancestor")
    if out.exists():
        if not out.is_dir():
            raise ValueError("output path is not a directory")
        if any(out.iterdir()):
            if not force:
                raise ValueError("output directory is not empty; use --force to overwrite it")
            shutil.rmtree(out)
    out.mkdir(parents=True, exist_ok=True)
    for relative, data in files.items():
        path = out / "files" / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    (out / "manifest.json").write_bytes(canonical_json(manifest) + b"\n")
    return {"corpus_id": manifest["corpus_id"], "items": size, "out": str(out)}


def verify(out: Path) -> dict:
    """Compare the complete corpus to regenerated bytes, including the manifest."""
    manifest = json.loads((out / "manifest.json").read_bytes())
    if not isinstance(manifest, dict) or not isinstance(manifest.get("arguments"), dict):
        raise ValueError("manifest must contain an arguments object")
    arguments = manifest["arguments"]
    if set(arguments) != {"seed", "size", "tenant"}:
        raise ValueError("manifest arguments must contain exactly seed, size, and tenant")
    expected_manifest, files = build_corpus(**arguments)
    expected = {"files/" + name: data for name, data in files.items()}
    expected["manifest.json"] = canonical_json(expected_manifest) + b"\n"
    paths = list(out.rglob("*"))
    symlinks = sorted(str(path.relative_to(out)) for path in paths if path.is_symlink())
    actual = {str(path.relative_to(out)) for path in paths if path.is_file()}
    missing = sorted(expected.keys() - actual)
    extra = sorted(actual - expected.keys())
    changed = sorted(name for name in expected.keys() & actual
                     if (out / name).is_symlink() or (out / name).read_bytes() != expected[name])
    return {"verified": not (missing or extra or changed or symlinks),
            "missing": missing, "extra": extra, "changed": changed, "symlinks": symlinks}
