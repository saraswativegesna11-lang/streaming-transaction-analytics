import json

from streaming.transforms import StreamConfig, fraud_signals, parse_events


def test_parse_flags_malformed_and_invalid(spark):
    good = json.dumps({"event_id": "E1", "account_id": "A1", "amount": 10.5, "currency": "USD",
                       "merchant_category": "FUEL", "country": "US", "event_time": "2026-03-01T09:00:00"})
    negative = good.replace('"E1"', '"E2"').replace("10.5", "-3")
    raw = spark.createDataFrame([(good,), (negative,), ("not json",)], ["value"])
    out = {r._raw: r._is_valid for r in parse_events(raw).collect()}
    assert out[good] is True
    assert out[negative] is False
    assert out["not json"] is False


def test_fraud_signals(spark):
    rows = [("A1", 6, 9000.0, 1), ("A2", 1, 20.0, 2), ("A3", 1, 20.0, 1)]
    df = spark.createDataFrame(rows, "account_id string, txn_count long, total_amount double, country_count long")
    res = {r.account_id: set(r.risk_flags) for r in fraud_signals(df, StreamConfig()).collect()}
    assert res == {"A1": {"HIGH_VELOCITY", "HIGH_SPEND"}, "A2": {"MULTI_COUNTRY"}, "A3": set()}
