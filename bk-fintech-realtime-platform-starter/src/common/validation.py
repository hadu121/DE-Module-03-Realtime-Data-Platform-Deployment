from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from typing import Any, Dict
import jsonschema


class ValidationError(Exception):
    """Custom exception raised when an event violates schema or business logic."""

    def __init__(self, message: str, error_type: str = "VALIDATION_ERROR"):
        super().__init__(message)
        self.error_type = error_type


_SCHEMA_CACHE: Dict[str, Dict[str, Any]] = {}


def load_schema(schema_name: str) -> Dict[str, Any]:
    """Loads and caches a JSON schema from the contracts directory."""
    if schema_name not in _SCHEMA_CACHE:
        current_dir = Path(__file__).resolve().parent
        repo_root = current_dir.parent.parent
        schema_path = repo_root / "contracts" / schema_name

        if not schema_path.exists():
            raise FileNotFoundError(f"Schema not found at {schema_path}")

        with open(schema_path, "r", encoding="utf-8") as f:
            _SCHEMA_CACHE[schema_name] = json.load(f)

    return _SCHEMA_CACHE[schema_name]


def _validate_utc_timestamp(value: Any, field_name: str = "event_time") -> None:
    if not isinstance(value, str) or not value:
        raise ValidationError(f"Business invariant failed: {field_name} must be a UTC timestamp", "INVALID_TIMESTAMP")

    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValidationError(f"Business invariant failed: invalid {field_name}: {value}", "INVALID_TIMESTAMP") from exc

    if dt.tzinfo is None or dt.utcoffset() != timezone.utc.utcoffset(dt):
        raise ValidationError(f"Business invariant failed: {field_name} must be UTC: {value}", "INVALID_TIMESTAMP")


def _assert_not_bool(value: Any, field_name: str) -> None:
    if isinstance(value, bool):
        raise ValidationError(f"Business invariant failed: boolean not allowed in '{field_name}'", "INVALID_TYPE")


def _to_decimal(value: Any, field_name: str) -> Decimal:
    _assert_not_bool(value, field_name)
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValidationError(f"Business invariant failed: invalid number in '{field_name}'", "INVALID_NUMBER") from exc


def validate_order_created(event: Dict[str, Any]) -> None:
    """Validates an OrderCreated event against both JSON Schema and business invariants."""
    if not isinstance(event, dict):
        raise ValidationError("Business invariant failed: event must be a dict", "INVALID_ENVELOPE")

    def _scan_bools(obj: Any, path: str = "") -> None:
        if isinstance(obj, bool):
            raise ValidationError(f"Business invariant failed: boolean at '{path}'", "INVALID_TYPE")
        if isinstance(obj, dict):
            for k, v in obj.items():
                _scan_bools(v, f"{path}.{k}" if path else k)
        elif isinstance(obj, list):
            for i, v in enumerate(obj):
                _scan_bools(v, f"{path}[{i}]")

    _scan_bools(event)

    schema = load_schema("order_created.schema.json")
    try:
        jsonschema.validate(instance=event, schema=schema)
    except jsonschema.ValidationError as exc:
        raise ValidationError(f"Schema validation failed: {exc.message}", "SCHEMA_VALIDATION_ERROR") from exc

    _validate_utc_timestamp(event.get("event_time"), "event_time")

    container = event.get("payload") if isinstance(event.get("payload"), dict) else event
    items = container.get("items")
    if not isinstance(items, list) or len(items) == 0:
        raise ValidationError("Business invariant failed: items must be a non-empty list", "INVALID_ITEMS")

    computed_total = Decimal("0")
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            raise ValidationError(f"Business invariant failed: items[{idx}] must be a dict", "INVALID_ITEM")

        qty_raw = item.get("quantity")
        _assert_not_bool(qty_raw, f"items[{idx}].quantity")
        if not isinstance(qty_raw, int):
            raise ValidationError(f"Business invariant failed: items[{idx}].quantity must be int", "INVALID_TYPE")

        unit_price = _to_decimal(item.get("unit_price"), f"items[{idx}].unit_price")
        computed_total += Decimal(qty_raw) * unit_price

    total_amount = _to_decimal(container.get("total_amount"), "total_amount")
    if total_amount != computed_total:
        raise ValidationError(
            f"Business invariant failed: total_amount ({total_amount}) != sum(quantity * unit_price) ({computed_total})",
            "INVARIANT_VIOLATION",
        )


def validate_product_viewed(event: Dict[str, Any]) -> None:
    """Validates a ProductViewed event against JSON Schema and UTC timestamp rule."""
    if not isinstance(event, dict):
        raise ValidationError("Business invariant failed: event must be a dict", "INVALID_ENVELOPE")

    schema = load_schema("product_viewed.schema.json")
    try:
        jsonschema.validate(instance=event, schema=schema)
    except jsonschema.ValidationError as exc:
        raise ValidationError(f"Schema validation failed: {exc.message}", "SCHEMA_VALIDATION_ERROR") from exc

    _validate_utc_timestamp(event.get("event_time"), "event_time")