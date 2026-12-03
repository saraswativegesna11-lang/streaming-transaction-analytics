from generate_events import make_events, write_files

from streaming.job import read_files, start
from streaming.transforms import StreamConfig


def test_stream_end_to_end(spark, tmp_path):
    lines = make_events(n=200)
    write_files(lines, tmp_path / "in", files=4)
    out = str(tmp_path / "out")

    for q in start(read_files(spark, str(tmp_path / "in")), out, "parquet", StreamConfig()):
        q.awaitTermination()

    events = spark.read.parquet(f"{out}/events")
    dead = spark.read.parquet(f"{out}/dead_letter")
    windows = spark.read.parquet(f"{out}/account_windows")

    # 200 base + 6 burst + 2 multi-country; 2 replays removed; 2 malformed to dead letter
    assert events.count() == 208
    assert events.select("event_id").distinct().count() == 208
    assert dead.count() == 2

    alerts = {r.account_id: set(r.risk_flags) for r in windows.filter("is_alert").collect()}
    assert {"HIGH_VELOCITY", "HIGH_SPEND"} <= alerts["A9999"]
    assert "MULTI_COUNTRY" in alerts["A8888"]


def test_checkpoint_makes_rerun_idempotent(spark, tmp_path):
    write_files(make_events(n=50), tmp_path / "in", files=2)
    out = str(tmp_path / "out")
    for _ in range(2):  # second run finds nothing new thanks to the checkpoint
        for q in start(read_files(spark, str(tmp_path / "in")), out, "parquet", StreamConfig()):
            q.awaitTermination()
    assert spark.read.parquet(f"{out}/events").count() == 58
