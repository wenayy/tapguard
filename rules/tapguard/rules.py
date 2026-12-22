"""Fraud rules and the per-card state they need.

This is the reference implementation. The production one is the Java operator
in job/. The two are written separately on purpose: tools/verify_flink.py runs
the same stream through both and fails on any difference.
"""

from __future__ import annotations

import math
from bisect import insort
from typing import NamedTuple

from .model import Txn


class Rules(NamedTuple):
    version: int = 1
    history_ms: int = 60 * 60_000        # how much of a card's recent past is kept
    max_history: int = 64                # hard cap so one hot card cannot grow state forever
    late_ms: int = 5 * 60_000            # older than this behind the card's newest event = late
    velocity_window_ms: int = 60_000
    velocity_count: int = 5
    velocity_points: int = 60
    geo_max_kmh: float = 900.0
    geo_min_km: float = 100.0
    geo_points: int = 80
    probe_window_ms: int = 10 * 60_000
    probe_max_minor: int = 5_000
    probe_count: int = 3
    probe_cashout_minor: int = 200_000
    probe_points: int = 90
    amount_min_samples: int = 15
    amount_sigmas: float = 4.5
    amount_points: int = 40
    review_at: int = 40
    block_at: int = 80


class Seen(NamedTuple):
    """What we remember about one earlier transaction. Sorts by event time."""

    ts: int
    txn_id: str
    amount: int
    present: bool
    lat: float
    lon: float


class CardState(NamedTuple):
    recent: tuple = ()
    n: int = 0          # Welford running stats over log(amount)
    mean: float = 0.0
    m2: float = 0.0


class Verdict(NamedTuple):
    kind: str           # ok | alert | duplicate | late
    score: int = 0
    decision: str = "APPROVE"
    reasons: tuple = ()


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2)
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def score(state: CardState | None, t: Txn, r: Rules) -> tuple[CardState, Verdict]:
    """Score one transaction and return the card's next state."""
    state = state or CardState()
    recent = state.recent
    ts = t.event_time_ms

    if any(s.txn_id == t.txn_id for s in recent):
        return state, Verdict("duplicate")
    if recent and ts < recent[-1].ts - r.late_ms:
        return state, Verdict("late")

    points, reasons = 0, []

    in_window = 1 + sum(1 for s in recent if ts - r.velocity_window_ms < s.ts <= ts)
    if in_window >= r.velocity_count:
        points += r.velocity_points
        reasons.append(f"velocity:{in_window}_in_{r.velocity_window_ms // 1000}s")

    present = t.channel != "ECOM"
    if present:
        prev = next((s for s in reversed(recent) if s.present and s.ts <= ts), None)
        if prev:
            km = haversine_km(prev.lat, prev.lon, t.lat, t.lon)
            hours = max(ts - prev.ts, 1000) / 3_600_000
            if km >= r.geo_min_km and km / hours > r.geo_max_kmh:
                points += r.geo_points
                reasons.append(f"impossible_travel:{km:.0f}km_in_{hours * 60:.0f}min")

    if t.amount_minor >= r.probe_cashout_minor:
        probes = sum(1 for s in recent
                     if ts - r.probe_window_ms < s.ts <= ts and s.amount <= r.probe_max_minor)
        if probes >= r.probe_count:
            points += r.probe_points
            reasons.append(f"card_testing:{probes}_probes")

    x = math.log(t.amount_minor)
    if state.n >= r.amount_min_samples:
        sd = max(math.sqrt(state.m2 / (state.n - 1)), 0.1)
        z = (x - state.mean) / sd
        if z > r.amount_sigmas:
            points += r.amount_points
            reasons.append(f"unusual_amount:{z:.1f}_sigma")

    points = min(points, 100)
    decision = "BLOCK" if points >= r.block_at else "REVIEW" if points >= r.review_at else "APPROVE"

    n, mean, m2 = state.n, state.mean, state.m2
    if decision == "APPROVE":  # a fraudster must not be able to teach us a new normal
        n += 1
        delta = x - mean
        mean += delta / n
        m2 += delta * (x - mean)

    kept = [s for s in recent if s.ts > ts - r.history_ms]
    # A blocked payment did not happen, so it must not move the card on the map.
    insort(kept, Seen(ts, t.txn_id, t.amount_minor, present and decision != "BLOCK", t.lat, t.lon))
    new_state = CardState(tuple(kept[-r.max_history:]), n, mean, m2)
    kind = "ok" if decision == "APPROVE" else "alert"
    return new_state, Verdict(kind, points, decision, tuple(reasons))
