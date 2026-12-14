"""InfluxDB line protocol, written by hand so it can be tested without a server.

https://docs.influxdata.com/influxdb/v2/reference/syntax/line-protocol/
"""
from __future__ import annotations

import math
from collections.abc import Mapping


def _escape_key(text: str) -> str:
    return text.replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def _escape_measurement(text: str) -> str:
    return text.replace("\\", "\\\\").replace(",", "\\,").replace(" ", "\\ ")


def _field_value(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return f"{value}i"
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return repr(value)
    text = str(value).replace("\\", "\\\\").replace('"', '\\"')
    return f'"{text}"'


def to_line(
    measurement: str,
    tags: Mapping[str, object],
    fields: Mapping[str, object],
    ts_ms: int,
) -> str | None:
    """One point with a millisecond timestamp, or None if it has no usable field."""
    field_parts = []
    for key, value in fields.items():
        encoded = _field_value(value)
        if encoded is not None:
            field_parts.append(f"{_escape_key(key)}={encoded}")
    if not field_parts:
        return None
    tag_parts = [
        f"{_escape_key(k)}={_escape_key(str(v))}"
        for k, v in sorted(tags.items())
        if v is not None and str(v) != ""
    ]
    head = ",".join([_escape_measurement(measurement), *tag_parts])
    return f"{head} {','.join(field_parts)} {int(ts_ms)}"
