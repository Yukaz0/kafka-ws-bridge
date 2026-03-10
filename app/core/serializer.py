"""
app/core/serializer.py
─────────────────────────────────────────────
Utility serializer menggunakan orjson (5-10x lebih cepat dari json stdlib).
Mendukung encoding/decoding bytes dan dict.
"""
from typing import Any, Union

import orjson


def encode(data: Any) -> bytes:
    """
    Serialize data ke bytes menggunakan orjson.
    Mendukung: dict, list, int, float, str, datetime, UUID, dll.
    """
    return orjson.dumps(
        data,
        option=(
            orjson.OPT_SERIALIZE_UUID
            | orjson.OPT_SERIALIZE_NUMPY
            | orjson.OPT_NON_STR_KEYS
        ),
    )


def decode(data: Union[bytes, str, None]) -> Any:
    """
    Deserialize bytes/str ke Python object.
    Mengembalikan None jika data kosong atau invalid JSON.
    """
    if not data:
        return None
    try:
        if isinstance(data, str):
            data = data.encode("utf-8")
        return orjson.loads(data)
    except orjson.JSONDecodeError:
        # Kalau bukan JSON, kembalikan sebagai string mentah
        return data.decode("utf-8", errors="replace") if isinstance(data, bytes) else data


def safe_encode(data: Any) -> bytes:
    """
    Encode data dengan fallback ke string jika tipe tidak didukung.
    Berguna untuk data yang mungkin mengandung tipe custom.
    """
    try:
        return encode(data)
    except TypeError:
        return encode(str(data))
