import json

import pyarrow as pa

from helpers import make_run
from wisen_sparkreplay.models import EventOrigin


def test_event_log_import_correlates_job_groups(replay, tmp_path):
    make_run(replay.repo, "run_x", tables={"out": pa.table({"id": [1]})})
    events = [
        {
            "Event": "SparkListenerJobStart",
            "Job ID": 7,
            "Submission Time": 1767225600000,
            "Stage IDs": [11],
            "Properties": {"spark.jobGroup.id": "wsr:run_x:a0001"},
        },
        {
            "Event": "SparkListenerJobStart",
            "Job ID": 8,
            "Submission Time": 1767225600000,
            "Stage IDs": [12],
            "Properties": {"spark.jobGroup.id": "someone-else"},
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 11,
            "Task End Reason": {"Reason": "ExceptionFailure"},
            "Task Info": {
                "Task ID": 3,
                "Attempt": 0,
                "Finish Time": 1767225601000,
                "Executor ID": "1",
                "Speculative": False,
            },
        },
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {"Stage ID": 11, "Number of Tasks": 4, "Completion Time": 1767225602000},
        },
        {
            "Event": "SparkListenerJobEnd",
            "Job ID": 7,
            "Completion Time": 1767225603000,
            "Job Result": {"Result": "JobSucceeded"},
        },
    ]
    log = tmp_path / "app-1"
    log.write_text("\n".join(json.dumps(e) for e in events) + "\nnot json\n")
    counts = replay.import_event_log("run_x", log)
    assert counts["jobs"] == 1 and counts["failed_tasks"] == 1 and counts["stages"] == 1
    tl = replay.timeline("run_x")
    spark_events = tl.entries(origin=EventOrigin.SPARK_EVENT_LOG.value)
    assert [e.kind for e in spark_events] == [
        "spark.job_started",
        "spark.task_failed",
        "spark.stage_finished",
        "spark.job_finished",
    ]
    assert all(e.action == "a0001" for e in spark_events)
    assert spark_events[0].ts.startswith("2026-01-01T00:00:00")
    assert tl.failures()[0].kind == "spark.task_failed"
    assert tl.entries(text="ExceptionFailure")


def test_timeline_compare_ignores_ids(replay):
    make_run(replay.repo, "a", tables={"out": pa.table({"id": [1]})})
    make_run(replay.repo, "b", tables={"out": pa.table({"id": [1]})})
    for rid in ("a", "b"):
        replay.repo.store.add_event(rid, "action.started", node_id="n00002", data={"op": "count"})
    cmp = replay.timeline("a").compare(replay.timeline("b"))
    assert cmp["identical_sequence"]
