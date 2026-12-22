"""Parsing and validation. Bad input becomes a dead letter, never an exception."""

from __future__ import annotations

import json
from typing import NamedTuple

SCHEMA_VERSION = 1
CHANNELS = {"POS", "ATM", "ECOM"}


class Txn(NamedTuple):
    txn_id: str
    card_token: str
    merchant_id: str
    amount_minor: int
    channel: str
    lat: float
    lon: float
    event_time_ms: int


class Rejected(NamedTuple):
    reason: str
    raw: str


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and -(2**63) <= value < 2**63


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def parse(raw: str) -> Txn | Rejected:
    try:
        d = json.loads(raw)
    except ValueError:
        return Rejected("invalid_json", raw)
    if not isinstance(d, dict):
        return Rejected("not_an_object", raw)
    version = d.get("schema_version")
    if not _is_int(version) or version != SCHEMA_VERSION:
        return Rejected("unknown_schema_version", raw)
    try:
        t = Txn(d["txn_id"], d["card_token"], d["merchant_id"], d["amount_minor"],
                d["channel"], d["lat"], d["lon"], d["event_time_ms"])
    except KeyError as missing:
        return Rejected(f"missing_field:{missing.args[0]}", raw)
    if not (isinstance(t.txn_id, str) and isinstance(t.card_token, str) and isinstance(t.merchant_id, str)
            and _is_number(t.lat) and _is_number(t.lon)
            and _is_int(t.amount_minor) and _is_int(t.event_time_ms)):
        return Rejected("bad_type", raw)
    if t.amount_minor <= 0:
        return Rejected("non_positive_amount", raw)
    if not isinstance(t.channel, str) or t.channel not in CHANNELS:
        return Rejected("unknown_channel", raw)
    if not (-90 <= t.lat <= 90 and -180 <= t.lon <= 180):
        return Rejected("bad_coordinates", raw)
    return t
