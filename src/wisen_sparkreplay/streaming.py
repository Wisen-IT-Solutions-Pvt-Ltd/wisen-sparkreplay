"""Structured Streaming recording and isolated micro-batch replay.

Recording (explicit, opt-in):

    recorder = replay.streaming.recorder("orders_stream", capture_inputs=True)
    query = (stream_df.writeStream
             .foreachBatch(recorder.wrap(process_batch))
             .option("checkpointLocation", my_checkpoint)
             .start())
    ...
    recorder.close()

``wrap`` captures each micro-batch's *input* DataFrame as a full snapshot in the replay
repository (a Spark job per batch: the cost is explicit) and then calls your function.
``attach(spark)`` additionally records ``StreamingQueryListener`` progress (offsets,
watermarks, state operators, row counts). Your checkpoint location is never read or modified.

Replay (``replay_batch``) loads a captured batch as a *batch* DataFrame and applies a
registered (or supplied) function in an isolated session, capturing the result as a snapshot
of a new run. What this is and is not:

* input event replay: yes, for captured batches;
* stateless transformation replay: yes;
* stateful reconstruction: no. State stores are not restored, so aggregations, deduplication
  and stream joins see one batch in isolation. The result is labelled accordingly;
* exactly-once guarantees towards external systems are not preserved by replay (nothing is
  written outside the repository).
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .exceptions import NotFoundError, ReplayError, SparkUnavailableError
from .ids import new_id, validate_name
from .models import EventOrigin, RecordingLevel, RunKind, SnapshotKind, SnapshotRole
from .recording.breakpoints import BreakpointManager
from .recording.session import RecordingSession
from .security.redaction import redact_value

if TYPE_CHECKING:
    from .replay_api import SparkReplay

log = logging.getLogger("wisen_sparkreplay.streaming")


class StreamRecorder:
    def __init__(
        self,
        replay: SparkReplay,
        name: str,
        *,
        capture_inputs: bool = True,
        max_batches: int | None = None,
        run_id: str | None = None,
    ) -> None:
        self.replay = replay
        self.name = validate_name(name, "stream name")
        self.capture_inputs = capture_inputs
        self.max_batches = max_batches
        self.captured = 0
        self._lock = threading.Lock()
        self._listener: Any = None
        self.session = RecordingSession(
            repo=replay.repo,
            policy=replay.policy,
            registry=replay.registry,
            breakpoints=BreakpointManager(),
            spark=replay.spark,
            pipeline=self.name,
            run_id=run_id or new_id("stream"),
            level=RecordingLevel.SELECTIVE,
            kind=RunKind.STREAMING,
            description=f"streaming recording of {self.name}",
        )
        self.session.start()

    @property
    def run_id(self) -> str:
        return self.session.run_id

    def wrap(self, func: Callable[[Any, int], Any] | None = None) -> Callable[[Any, int], Any]:
        """A ``foreachBatch`` function that captures the batch input, then calls ``func``."""

        def handler(batch_df: Any, batch_id: int) -> Any:
            data: dict[str, Any] = {"batch_id": int(batch_id)}
            with self._lock:
                capture = self.capture_inputs and (self.max_batches is None or self.captured < self.max_batches)
                if capture:
                    self.captured += 1
            if capture:
                tracked = self.session.track(batch_df, name=f"{self.name}_batch_{batch_id}")
                info = self.session.snapshot(
                    tracked, f"{self.name}_batch_{batch_id}", kind="full", role=SnapshotRole.STREAM_BATCH
                )
                data["snapshot_id"] = info.snapshot_id
                data["num_rows"] = info.row_count
            self.replay.repo.store.put_stream_batch(
                self.run_id, self.name, int(batch_id), {**data, "captured": capture}
            )
            self.session._event("streaming.batch", data=data, origin=EventOrigin.DRIVER)
            if func is not None:
                return func(batch_df, batch_id)
            return None

        return handler

    def attach(self, spark: Any = None) -> None:
        """Record StreamingQueryListener progress events (PySpark 3.4+)."""
        from pyspark.sql.streaming import StreamingQueryListener

        recorder = self
        store = self.replay.repo.store

        class _Listener(StreamingQueryListener):  # type: ignore[misc]
            def onQueryStarted(self, event: Any) -> None:
                recorder.session._event(
                    "streaming.started",
                    data={"query_id": str(event.id), "run_id": str(event.runId), "name": event.name},
                    origin=EventOrigin.STREAMING_LISTENER,
                )

            def onQueryProgress(self, event: Any) -> None:
                try:
                    import json

                    p = json.loads(event.progress.json)
                except Exception:  # noqa: BLE001
                    return
                p = redact_value(p)
                batch = int(p.get("batchId", -1))
                existing = store.list_stream_batches(run_id=recorder.run_id, query=recorder.name, batch_id=batch)
                prev = existing[0]["data"] if existing else {}
                store.put_stream_batch(
                    recorder.run_id,
                    recorder.name,
                    batch,
                    {
                        **prev,
                        "query_id": p.get("id"),
                        "query_run_id": p.get("runId"),
                        "num_rows": prev.get("num_rows", p.get("numInputRows")),
                        "progress": p,
                    },
                )
                recorder.session._event(
                    "streaming.progress",
                    data={
                        "batch_id": batch,
                        "rows": p.get("numInputRows"),
                        "watermark": (p.get("eventTime") or {}).get("watermark"),
                    },
                    origin=EventOrigin.STREAMING_LISTENER,
                )

            def onQueryIdle(self, event: Any) -> None:
                return None

            def onQueryTerminated(self, event: Any) -> None:
                recorder.session._event(
                    "streaming.terminated",
                    data={"query_id": str(event.id), "exception": event.exception},
                    origin=EventOrigin.STREAMING_LISTENER,
                    force=True,
                )

        target = spark or self.replay.spark
        if target is None:
            raise SparkUnavailableError("attach() needs a Spark session")
        self._listener = _Listener()
        target.streams.addListener(self._listener)
        self._listener_spark = target

    def close(self, error: BaseException | None = None) -> Any:
        if self._listener is not None:
            try:
                self._listener_spark.streams.removeListener(self._listener)
            except Exception:  # noqa: BLE001
                pass
        return self.session.finish(error=error)


@dataclass
class StreamingReplayResult:
    query: str
    batch_id: int
    status: str
    run_id: str | None
    classification: list[str] = field(default_factory=list)
    limitations: list[str] = field(default_factory=list)
    output_snapshot: str | None = None
    rows: int | None = None

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


class StreamingReplay:
    def __init__(self, replay: SparkReplay) -> None:
        self.replay = replay

    def recorder(self, name: str, **kw: Any) -> StreamRecorder:
        return StreamRecorder(self.replay, name, **kw)

    def batches(self, query: str | None = None, run_id: str | None = None) -> list[dict[str, Any]]:
        return self.replay.repo.store.list_stream_batches(run_id=run_id, query=query)

    def replay_batch(
        self,
        *,
        query_id: str,
        batch_id: int,
        function: str | Callable[[Any], Any] | None = None,
        output_mode: str = "isolated",
    ) -> StreamingReplayResult:
        if output_mode != "isolated":
            raise ReplayError("streaming replay writes only to isolated outputs (output_mode='isolated')")
        spark = self.replay.spark
        if spark is None:
            raise SparkUnavailableError("streaming replay needs SparkReplay(spark=...)")
        rows = self.replay.repo.store.list_stream_batches(query=query_id, batch_id=batch_id)
        if not rows:
            raise NotFoundError(f"no recorded batch {batch_id} for stream {query_id}")
        rec = rows[-1]
        limitations = [
            "state stores are not restored: stateful operators see this batch in isolation",
            "nothing is written to external sinks; exactly-once semantics do not apply",
        ]
        progress = rec["data"].get("progress") or {}
        if progress.get("stateOperators"):
            limitations.insert(
                0,
                "the recorded query had stateful operators: the result is NOT a reproduction of the historical micro-batch output",
            )
        sid = rec.get("snapshot_id") or rec["data"].get("snapshot_id")
        if not sid:
            return StreamingReplayResult(
                query_id,
                batch_id,
                "unsupported",
                None,
                [],
                ["the batch input was not captured (capture_inputs=False or max_batches reached)", *limitations],
            )
        snap = self.replay.repo.store.get_snapshot(sid)
        session = spark.newSession()
        self.replay.registry.install(session)
        run = RecordingSession(
            repo=self.replay.repo,
            policy=self.replay.policy,
            registry=self.replay.registry,
            breakpoints=BreakpointManager(),
            spark=session,
            pipeline=rec["query_name"],
            run_id=new_id("streplay"),
            level=RecordingLevel.SELECTIVE,
            kind=RunKind.REPLAY,
            parent_run=rec["run_id"],
            params={"stream": rec["query_name"], "batch_id": batch_id},
        )
        with run:
            batch = run.track(self.replay.snapshots.load(snap, session), name=f"batch_{batch_id}")
            out = batch
            if function is not None:
                out = run._apply_function(function, [batch], (), {}, name="batch_transform")
            info = run.snapshot(out, f"replayed_batch_{batch_id}", kind="full")
        classification = ["input event replay (captured batch)"]
        if function is not None:
            classification.append("stateless transformation replay")
        return StreamingReplayResult(
            query_id, batch_id, "completed", run.run_id, classification, limitations, info.snapshot_id, info.row_count
        )

    def kafka_batch_options(self, *, query_id: str, batch_id: int) -> dict[str, str]:
        """Bounded Kafka read options reproducing a recorded batch's offsets (if still retained)."""
        import json

        rows = self.replay.repo.store.list_stream_batches(query=query_id, batch_id=batch_id)
        if not rows:
            raise NotFoundError(f"no recorded batch {batch_id} for {query_id}")
        sources = (rows[-1]["data"].get("progress") or {}).get("sources") or []
        kafka = [s for s in sources if "kafka" in str(s.get("description", "")).lower()]
        if not kafka:
            raise ReplayError("the recorded batch has no Kafka source offsets")
        s = kafka[0]
        start, end = s.get("startOffset"), s.get("endOffset")
        if not isinstance(start, dict) or not isinstance(end, dict):
            raise ReplayError("recorded Kafka offsets are not per-partition offset maps")
        return {
            "startingOffsets": json.dumps(start),
            "endingOffsets": json.dumps(end),
            "note": "bounded batch read; works only while the records are retained by Kafka",
        }


__all__ = ["SnapshotKind", "StreamRecorder", "StreamingReplay", "StreamingReplayResult"]
