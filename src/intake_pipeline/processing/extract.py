"""Declared-type parsing for the four supported corpus formats."""

import csv
import io
import json


class ContentError(Exception):
    def __init__(self, state: str, code: str, message: str):
        super().__init__(message)
        self.state = state
        self.error = {"code": code, "message": message}


def extract(content: bytes, extension: str) -> str | None:
    """Validate text formats and preserve their original UTF-8 text.

    PNG carries no extracted text. There is no OCR or byte-sniffing fallback.
    """
    if not content:
        raise ContentError("empty_content", "empty_content", "File has zero bytes")
    if extension == "png":
        return None
    if extension not in {"txt", "json", "csv"}:
        raise ContentError("failed", "unsupported_type", f"Unsupported extension: {extension}")
    try:
        text = content.decode("utf-8")
        if extension == "json":
            json.loads(text)
        elif extension == "csv":
            list(csv.reader(io.StringIO(text), strict=True))
        # PostgreSQL text cannot represent NUL; classify it before making a DB write.
        if "\x00" in text:
            raise ValueError("Text contains a NUL character")
        return text
    except (UnicodeError, ValueError, csv.Error) as exc:
        raise ContentError("decode_failed", "decode_failed", str(exc)) from exc
