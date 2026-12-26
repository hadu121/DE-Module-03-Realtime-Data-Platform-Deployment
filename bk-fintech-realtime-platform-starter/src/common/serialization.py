import json
from typing import Any, Dict


def serialize_event(event_data: Dict[str, Any]) -> bytes:
    """Serialize dictionary event to UTF-8 encoded JSON bytes.

    Ensures Vietnamese / Unicode characters are preserved correctly without ascii escaping.
    """
    if not isinstance(event_data, dict):
        raise TypeError(f"event_data must be a dict, got {type(event_data).__name__}")

    return json.dumps(event_data, ensure_ascii=False).encode("utf-8")


def deserialize_event(raw_bytes: bytes) -> Dict[str, Any]:
    """Deserialize raw bytes into a Python dictionary.

    Raises:
        TypeError: If input is not bytes or bytearray.
        ValueError: If input is not valid UTF-8 or not valid JSON object.
    """
    if not isinstance(raw_bytes, (bytes, bytearray)):
        raise TypeError(f"Expected bytes or bytearray, got {type(raw_bytes).__name__}")

    try:
        text = bytes(raw_bytes).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"Invalid UTF-8 format: {exc}") from exc

    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON format: {exc}") from exc

    if not isinstance(parsed, dict):
        raise ValueError(f"Invalid JSON format: expected object/dict, got {type(parsed).__name__}")

    return parsed