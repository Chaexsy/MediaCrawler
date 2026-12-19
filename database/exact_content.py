"""Stable identity of a post's text, independent of its platform ID and metadata."""

import hashlib
import json
import unicodedata


def normalized_text(value: str | None) -> str:
    text = (value or "").strip().replace("\r\n", "\n").replace("\r", "\n")
    return unicodedata.normalize("NFC", text)


def text_digest(title: str | None, body: str | None) -> str | None:
    body = normalized_text(body)
    if not body:
        # A shared title alone is insufficient for a photo-only or incomplete post.
        return None
    pair = json.dumps([normalized_text(title), body], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(pair.encode("utf-8")).hexdigest()
