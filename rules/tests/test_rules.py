import json

import pytest

from tapguard.model import Rejected, Txn, parse
from tapguard.rules import Rules, score

T0 = 1_767_225_600_000
MUMBAI, DELHI = (19.076, 72.877), (28.704, 77.102)


def txn(i, at_s=0, amount=40_000, channel="ECOM", where=MUMBAI):
    return Txn(f"t{i}", "card", "mer", amount, channel, *where, T0 + int(at_s * 1000))


def run(txns, rules=Rules(), state=None):
    out = []
    for t in txns:
        state, v = score(state, t, rules)
        out.append(v)
    return out, state


def decisions(verdicts):
    return [v.decision for v in verdicts]


def test_fifth_payment_inside_a_minute_is_flagged():
    v, _ = run([txn(i, i * 10) for i in range(5)])
    assert decisions(v) == ["APPROVE"] * 4 + ["REVIEW"]
    assert v[4].reasons == ("velocity:5_in_60s",)


def test_the_window_slides_and_does_not_reset_on_the_minute():
    v, _ = run([txn(0, 50), txn(1, 55), txn(2, 65), txn(3, 70), txn(4, 75)])
    assert v[-1].decision == "REVIEW"


def test_payments_exactly_a_minute_apart_do_not_share_a_window():
    v, _ = run([txn(i, i * 60) for i in range(10)])
    assert set(decisions(v)) == {"APPROVE"}


def test_same_card_in_two_cities_ten_minutes_apart_is_blocked():
    v, _ = run([txn(1, 0, channel="POS"), txn(2, 600, channel="POS", where=DELHI)])
    assert v[1].decision == "BLOCK" and v[1].reasons[0].startswith("impossible_travel")


def test_a_real_flight_is_fine():
    v, _ = run([txn(1, 0, channel="POS"), txn(2, 3 * 3600, channel="POS", where=DELHI)])
    assert v[1].decision == "APPROVE"


def test_online_payments_have_no_location_to_compare():
    v, _ = run([txn(1, 0, channel="POS"), txn(2, 60, where=DELHI)])
    assert v[1].decision == "APPROVE"


def test_blocked_clone_does_not_get_the_real_owner_blocked():
    v, _ = run([txn(1, 0, channel="POS"), txn(2, 600, channel="POS", where=DELHI), txn(3, 700, channel="POS")])
    assert decisions(v) == ["APPROVE", "BLOCK", "APPROVE"]


def test_small_probes_then_a_large_payment_is_blocked():
    v, _ = run([txn(i, i * 30, amount=150) for i in range(3)] + [txn(9, 120, amount=900_000)])
    assert decisions(v) == ["APPROVE"] * 3 + ["BLOCK"]


def test_unusual_amount_needs_history_first():
    history = [txn(i, i * 3600, amount=40_000 + i * 500) for i in range(20)]
    big = txn(99, 21 * 3600, amount=4_000_000)
    assert run([big])[0][0].decision == "APPROVE"
    assert run(history + [big])[0][-1].decision == "REVIEW"


def test_flagged_amounts_do_not_become_the_new_normal():
    _, before = run([txn(i, i * 3600, amount=40_000 + i * 500) for i in range(20)])
    _, after = run([txn(99, 21 * 3600, amount=4_000_000)], state=before)
    assert (after.n, after.mean, after.m2) == (before.n, before.mean, before.m2)


def test_duplicates_and_late_events_leave_state_alone():
    _, state = run([txn(1, 1000)])
    for t, kind in [(txn(1, 1000), "duplicate"), (txn(2, 1000 - 301), "late")]:
        after, v = score(state, t, Rules())
        assert v.kind == kind and after == state


def test_slightly_out_of_order_gives_the_same_state():
    a, b = txn(1, 0), txn(2, 20)
    assert run([a, b])[1].recent == run([b, a])[1].recent


def test_state_cannot_grow_without_limit():
    _, state = run([txn(i, i) for i in range(500)])
    assert len(state.recent) == Rules().max_history


def test_thresholds_come_from_the_rules():
    v, _ = run([txn(i, i) for i in range(3)], Rules(velocity_count=3))
    assert v[-1].decision == "REVIEW"


GOOD = {"schema_version": 1, "txn_id": "a", "card_token": "c", "merchant_id": "m", "amount_minor": 5,
        "channel": "POS", "lat": 1, "lon": 2, "event_time_ms": 3}


def test_unknown_fields_are_ignored_so_producers_can_add_them():
    assert isinstance(parse(json.dumps(GOOD | {"new_field": 1})), Txn)


@pytest.mark.parametrize("change,reason", [
    ({"schema_version": 2}, "unknown_schema_version"), ({"amount_minor": 0}, "non_positive_amount"),
    ({"amount_minor": 1.5}, "bad_type"), ({"amount_minor": True}, "bad_type"), ({"lat": "1"}, "bad_type"),
    ({"channel": "FAX"}, "unknown_channel"), ({"lat": 91}, "bad_coordinates"),
])
def test_bad_records_are_rejected_with_a_reason(change, reason):
    r = parse(json.dumps(GOOD | change))
    assert isinstance(r, Rejected) and r.reason == reason


def test_missing_field_is_named():
    r = parse(json.dumps({k: v for k, v in GOOD.items() if k != "lat"}))
    assert r.reason == "missing_field:lat"
