from __future__ import annotations

import asyncio
import math
import os
import re
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from backend.ml.anomaly_model import predict
from backend.parser.log_parser import parse_line_dict
from backend.preprocessing.log_processor import clean_message
from backend.rules.rule_engine import combine_with_ml, run_rules_single
from backend.streaming.broker import StreamBroker, Subscriber

RESPONSE_TIME_RE = re.compile(r"\b(\d+(?:\.\d+)?)\s*ms\b", re.IGNORECASE)
DEFAULT_BACKEND_ROOT = Path(__file__).resolve().parent.parent


def _parse_positive_int_env(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
        return value if value > 0 else default
    except ValueError:
        return default


@dataclass
class _MinuteBucket:
    time_window: str
    total: int = 0
    errors: int = 0
    warns: int = 0
    infos: int = 0
    anomalies: int = 0
    anomaly_confidence_sum: float = 0.0
    unique_templates: set[str] = field(default_factory=set)
    rt_sum: float = 0.0
    rt_count: int = 0
    latest_anomaly: dict[str, Any] | None = None

    def record(self, entry: dict[str, Any]) -> None:
        self.total += 1
        level = str(entry.get("log_level") or "INFO").upper()
        if level == "ERROR":
            self.errors += 1
        elif level == "WARN":
            self.warns += 1
        else:
            self.infos += 1

        template = entry.get("cleaned_message") or entry.get("message") or ""
        if template and len(self.unique_templates) < 2000:
            self.unique_templates.add(template[:120])

        raw_text = f"{entry.get('message', '')} {entry.get('raw', '')}"
        rt_match = RESPONSE_TIME_RE.search(raw_text)
        if rt_match:
            try:
                self.rt_sum += float(rt_match.group(1))
                self.rt_count += 1
            except ValueError:
                pass

        if entry.get("prediction") == "Anomaly":
            self.anomalies += 1
            self.anomaly_confidence_sum += float(entry.get("confidence", 0.0))
            self.latest_anomaly = entry

    def to_feature_dict(self) -> dict[str, Any]:
        counts = (self.errors, self.warns, self.infos)
        mean = sum(counts) / 3.0
        variance = sum((c - mean) ** 2 for c in counts) / 3.0
        result: dict[str, Any] = {
            "timeWindow": self.time_window,
            "errorCount": self.errors,
            "warnCount": self.warns,
            "uniqueTemplates": len(self.unique_templates),
            "eventFrequency": round(self.total / 10.0, 2),
            "stdDeviation": round(math.sqrt(variance), 2),
        }
        if self.rt_count > 0:
            result["avgResponseTime"] = round(self.rt_sum / self.rt_count, 2)
        return result

    def to_anomaly_dict(self) -> dict[str, Any] | None:
        if self.anomalies == 0 and self.errors == 0:
            return None

        anomaly_score = 0.0
        if self.anomalies > 0 and self.total > 0:
            avg_conf = self.anomaly_confidence_sum / self.anomalies
            anomaly_score = min(avg_conf + (self.anomalies / self.total) * 0.3, 1.0)

        latest = self.latest_anomaly
        entry: dict[str, Any] = {
            "message": (
                latest.get("message", "")
                if latest
                else f"{self.errors} errors detected"
            )[:300],
            "prediction": "Anomaly",
            "confidence": round(
                anomaly_score
                if anomaly_score > 0
                else (float(latest.get("confidence", 0.5)) if latest else 0.5),
                4,
            ),
            "source": latest.get("source", "ML") if latest else "Statistical",
            "timestamp": self.time_window,
            "detection_reason": (
                latest.get("detection_reason", "")
                if latest
                else f"High error count ({self.errors})"
            ),
            "service": latest.get("service", "System") if latest else "System",
            "log_level": (
                "ERROR"
                if self.errors > 0
                else (latest.get("log_level", "INFO") if latest else "INFO")
            ),
            "errorCount": self.errors,
            "uniqueTemplates": len(self.unique_templates),
            "anomalyScore": round(anomaly_score, 4),
            "isAnomaly": True,
            "hybridDecision": "anomaly",
        }
        if self.rt_count > 0:
            entry["avgResponseTime"] = round(self.rt_sum / self.rt_count, 2)
        return entry


@dataclass
class _IngestBatchReceipt:
    remaining: int
    future: asyncio.Future[dict[str, int]]
    accepted: int = 0
    anomalies: int = 0


@dataclass
class _QueuedLine:
    line: str
    receipt: _IngestBatchReceipt


class StreamEngine:
    """Real-time log scoring engine with bounded ring buffer, micro-batching, and SSE pub/sub."""

    def __init__(
        self,
        *,
        buffer_size: int | None = None,
        context_size: int = 50,
        batch_max_lines: int = 64,
        batch_max_wait_s: float = 0.05,
        max_buckets: int = 120,
        model_path: Path | None = None,
        vectorizer_path: Path | None = None,
        broker: StreamBroker | None = None,
    ) -> None:
        self.buffer_size = (
            buffer_size
            if buffer_size is not None and buffer_size > 0
            else _parse_positive_int_env("STREAM_BUFFER_SIZE", 5000)
        )
        self.context_size = max(1, context_size)
        self.batch_max_lines = max(1, batch_max_lines)
        self.batch_max_wait_s = max(0.005, batch_max_wait_s)
        self.max_buckets = max(10, max_buckets)

        self.model_path = model_path or (
            DEFAULT_BACKEND_ROOT / "models" / "anomaly_model.pkl"
        )
        self.vectorizer_path = vectorizer_path or (
            DEFAULT_BACKEND_ROOT / "models" / "tfidf_vectorizer.pkl"
        )

        self.broker = broker or StreamBroker()
        self._lock = asyncio.Lock()
        self._buffer: deque[dict[str, Any]] = deque(maxlen=self.buffer_size)
        self._context_window: deque[dict[str, Any]] = deque(maxlen=self.context_size)
        self._buckets: OrderedDict[str, _MinuteBucket] = OrderedDict()

        self._seq: int = 0
        self._anomaly_count: int = 0
        self._normal_count: int = 0
        self._rate_window: deque[tuple[float, int]] = deque()
        self._rate_window_seconds: float = 5.0

        self._model: Any = None
        self._vectorizer: Any = None
        self._model_mtime_ns: int | None = None
        self._vec_mtime_ns: int | None = None

        self._line_queue: asyncio.Queue[_QueuedLine] = asyncio.Queue()
        self._worker_task: asyncio.Task[None] | None = None
        self._sources_provider: Any = None

    def set_sources_provider(self, provider: Any) -> None:
        self._sources_provider = provider

    @property
    def model_loaded(self) -> bool:
        return self._model is not None and self._vectorizer is not None

    def _load_models_sync(self) -> tuple[Any, Any, int | None, int | None]:
        if not self.model_path.exists() or not self.vectorizer_path.exists():
            return None, None, None, None
        try:
            import joblib

            model_stat = self.model_path.stat()
            vec_stat = self.vectorizer_path.stat()
            if (
                self._model is not None
                and self._vectorizer is not None
                and self._model_mtime_ns == model_stat.st_mtime_ns
                and self._vec_mtime_ns == vec_stat.st_mtime_ns
            ):
                return (
                    self._model,
                    self._vectorizer,
                    self._model_mtime_ns,
                    self._vec_mtime_ns,
                )
            model = joblib.load(self.model_path)
            vectorizer = joblib.load(self.vectorizer_path)
            return model, vectorizer, model_stat.st_mtime_ns, vec_stat.st_mtime_ns
        except Exception:
            return None, None, None, None

    def get_cached_ml_components_sync(self) -> tuple[Any, Any]:
        """Synchronously ensure cached ML components are loaded and up to date."""
        model, vec, m_mtime, v_mtime = self._load_models_sync()
        self._model = model
        self._vectorizer = vec
        self._model_mtime_ns = m_mtime
        self._vec_mtime_ns = v_mtime
        return model, vec

    async def _ensure_models_loaded(self) -> tuple[Any, Any]:
        if not self.model_path.exists() or not self.vectorizer_path.exists():
            self._model = None
            self._vectorizer = None
            self._model_mtime_ns = None
            self._vec_mtime_ns = None
            return None, None

        try:
            m_mtime = self.model_path.stat().st_mtime_ns
            v_mtime = self.vectorizer_path.stat().st_mtime_ns
        except OSError:
            return None, None

        if (
            self._model is not None
            and self._vectorizer is not None
            and self._model_mtime_ns == m_mtime
            and self._vec_mtime_ns == v_mtime
        ):
            return self._model, self._vectorizer

        model, vec, loaded_m_mtime, loaded_v_mtime = await asyncio.to_thread(
            self._load_models_sync
        )
        self._model = model
        self._vectorizer = vec
        self._model_mtime_ns = loaded_m_mtime
        self._vec_mtime_ns = loaded_v_mtime
        return model, vec

    async def start(self) -> None:
        await self._ensure_models_loaded()
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(
                self._batch_worker(), name="stream-engine-worker"
            )

    async def stop(self) -> None:
        if self._worker_task is not None:
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
            self._worker_task = None
        while not self._line_queue.empty():
            try:
                item = self._line_queue.get_nowait()
                if not item.receipt.future.done():
                    item.receipt.future.set_result(
                        {
                            "accepted": item.receipt.accepted,
                            "anomalies": item.receipt.anomalies,
                        }
                    )
            except asyncio.QueueEmpty:
                break

    def _ensure_worker_running(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(
                self._batch_worker(), name="stream-engine-worker"
            )

    async def ingest_lines(self, lines: list[str]) -> dict[str, int]:
        if not lines:
            return {"accepted": 0, "anomalies": 0}
        self._ensure_worker_running()
        loop = asyncio.get_running_loop()
        receipt = _IngestBatchReceipt(
            remaining=len(lines), future=loop.create_future()
        )
        for line in lines:
            await self._line_queue.put(_QueuedLine(line=line, receipt=receipt))
        return await receipt.future

    async def _batch_worker(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            first = await self._line_queue.get()
            batch: list[_QueuedLine] = [first]
            deadline = loop.time() + self.batch_max_wait_s

            while len(batch) < self.batch_max_lines:
                remaining_time = deadline - loop.time()
                if remaining_time <= 0:
                    break
                try:
                    item = await asyncio.wait_for(
                        self._line_queue.get(), timeout=remaining_time
                    )
                    batch.append(item)
                except asyncio.TimeoutError:
                    break

            try:
                await self._process_batch(batch)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                for item in batch:
                    item.receipt.remaining -= 1
                    if item.receipt.remaining <= 0 and not item.receipt.future.done():
                        item.receipt.future.set_exception(exc)

    async def _process_batch(self, batch: list[_QueuedLine]) -> None:
        parsed_items: list[tuple[_QueuedLine, dict[str, Any]]] = []
        for item in batch:
            parsed = parse_line_dict(item.line, seq=0)
            if parsed is not None:
                msg = parsed.get("message") or parsed.get("raw", "")
                level = parsed.get("log_level", "")
                parsed["cleaned_message"] = clean_message(f"{level} {msg}")
                parsed_items.append((item, parsed))

        if not parsed_items:
            for item in batch:
                item.receipt.remaining -= 1
                if item.receipt.remaining <= 0 and not item.receipt.future.done():
                    item.receipt.future.set_result(
                        {
                            "accepted": item.receipt.accepted,
                            "anomalies": item.receipt.anomalies,
                        }
                    )
            return

        model, vectorizer = await self._ensure_models_loaded()
        messages = [
            entry.get("cleaned_message") or entry.get("message", "")
            for _, entry in parsed_items
        ]
        if model is not None and vectorizer is not None:
            ml_preds = await asyncio.to_thread(predict, messages, model, vectorizer)
            has_model = True
        else:
            ml_preds = [{"prediction": "Normal", "confidence": 0.5} for _ in messages]
            has_model = False

        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        now_mono = time.monotonic()

        async with self._lock:
            for (item, entry), mp in zip(parsed_items, ml_preds):
                self._seq += 1
                seq = self._seq
                entry["id"] = f"live-{seq}"
                entry["seq"] = seq
                if not entry.get("timestamp"):
                    entry["timestamp"] = now_iso

                self._context_window.append(entry)
                ctx = list(self._context_window)
                rule_res = run_rules_single(entry, ctx, len(ctx) - 1)

                dataset_label = entry.get("dataset_label")
                if dataset_label in (0, 1):
                    final_pred = "Anomaly" if dataset_label else "Normal"
                    source = "Dataset label"
                    reason = "BGL benchmark label"
                    confidence = float(mp["confidence"])
                elif has_model:
                    final_pred, source, reason = combine_with_ml(
                        rule_res, mp["prediction"]
                    )
                    confidence = float(mp["confidence"])
                else:
                    if rule_res and rule_res.triggered:
                        final_pred = "Anomaly"
                        source = "Rules"
                        reason = rule_res.message or rule_res.rule_name
                        confidence = 0.85
                    else:
                        final_pred = "Normal"
                        source = "Rules"
                        reason = "Normal"
                        confidence = 0.5

                scored: dict[str, Any] = {
                    **entry,
                    "prediction": final_pred,
                    "confidence": confidence,
                    "source": source,
                    "detection_reason": reason,
                    "rule_triggered": bool(rule_res and rule_res.triggered),
                }

                self._append_scored_locked(scored)
                self.broker.publish_log(scored)

                item.receipt.accepted += 1
                if final_pred == "Anomaly":
                    item.receipt.anomalies += 1

            self._record_rate_locked(now_mono, len(parsed_items))

        for item in batch:
            item.receipt.remaining -= 1
            if item.receipt.remaining <= 0 and not item.receipt.future.done():
                item.receipt.future.set_result(
                    {
                        "accepted": item.receipt.accepted,
                        "anomalies": item.receipt.anomalies,
                    }
                )

    def _append_scored_locked(self, scored: dict[str, Any]) -> None:
        if len(self._buffer) == self._buffer.maxlen:
            evicted = self._buffer[0]
            if evicted.get("prediction") == "Anomaly":
                self._anomaly_count = max(0, self._anomaly_count - 1)
            else:
                self._normal_count = max(0, self._normal_count - 1)

        self._buffer.append(scored)
        if scored.get("prediction") == "Anomaly":
            self._anomaly_count += 1
        else:
            self._normal_count += 1

        ts = str(scored.get("timestamp") or "")
        bucket_key = (
            ts[:16]
            if len(ts) >= 16
            else (ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        )
        bucket = self._buckets.get(bucket_key)
        if bucket is None:
            bucket = _MinuteBucket(time_window=bucket_key)
            self._buckets[bucket_key] = bucket
            while len(self._buckets) > self.max_buckets:
                self._buckets.popitem(last=False)
        else:
            self._buckets.move_to_end(bucket_key)
        bucket.record(scored)

    def _record_rate_locked(self, now_mono: float, count: int) -> None:
        if count <= 0:
            return
        self._rate_window.append((now_mono, count))
        self._prune_rate_window_locked(now_mono)

    def _prune_rate_window_locked(self, now_mono: float) -> None:
        cutoff = now_mono - self._rate_window_seconds
        while self._rate_window and self._rate_window[0][0] < cutoff:
            self._rate_window.popleft()

    def _compute_lines_per_sec_locked(self) -> float:
        now_mono = time.monotonic()
        self._prune_rate_window_locked(now_mono)
        if not self._rate_window:
            return 0.0
        total_lines = sum(count for _, count in self._rate_window)
        return round(total_lines / self._rate_window_seconds, 2)

    async def clear(self) -> None:
        async with self._lock:
            self._buffer.clear()
            self._context_window.clear()
            self._buckets.clear()
            self._anomaly_count = 0
            self._normal_count = 0
            self._rate_window.clear()

    async def replace_with_scored(
        self, logs: list[dict[str, Any]], predictions: list[dict[str, Any]]
    ) -> None:
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        async with self._lock:
            self._buffer.clear()
            self._context_window.clear()
            self._buckets.clear()
            self._anomaly_count = 0
            self._normal_count = 0
            for log, pred in zip(logs, predictions):
                self._seq += 1
                seq = self._seq
                scored: dict[str, Any] = {
                    **log,
                    "id": f"live-{seq}",
                    "seq": seq,
                    "timestamp": log.get("timestamp") or now_iso,
                    "prediction": pred.get("prediction", "Normal"),
                    "confidence": pred.get("confidence", 0.0),
                    "source": pred.get("source", "ML"),
                    "detection_reason": pred.get("detection_reason", ""),
                    "rule_triggered": bool(pred.get("rule_triggered", False)),
                }
                self._context_window.append(scored)
                self._append_scored_locked(scored)
                self.broker.publish_log(scored)

    async def get_logs(self) -> list[dict[str, Any]]:
        async with self._lock:
            return list(self._buffer)

    async def get_stats(self) -> dict[str, Any]:
        async with self._lock:
            total = len(self._buffer)
            anomalies = self._anomaly_count
            normal = self._normal_count
            pct = round(100.0 * anomalies / total, 1) if total else 0.0
            return {
                "total_logs": total,
                "anomaly_count": anomalies,
                "normal_count": normal,
                "anomaly_percentage": pct,
                "lines_per_sec": self._compute_lines_per_sec_locked(),
            }

    async def get_features(self, limit: int = 50) -> list[dict[str, Any]]:
        async with self._lock:
            buckets = list(self._buckets.values())[-limit:]
            return [bucket.to_feature_dict() for bucket in buckets]

    async def get_recent_anomalies(self, limit: int = 50) -> list[dict[str, Any]]:
        async with self._lock:
            results: list[dict[str, Any]] = []
            for bucket in self._buckets.values():
                item = bucket.to_anomaly_dict()
                if item is not None:
                    results.append(item)
            return results[-limit:]

    async def get_status(self) -> dict[str, Any]:
        async with self._lock:
            sources = (
                self._sources_provider.list_sources()
                if self._sources_provider is not None
                else []
            )
            return {
                "connected_clients": self.broker.connected_clients,
                "buffer_size": len(self._buffer),
                "buffer_capacity": self.buffer_size,
                "lines_per_sec": self._compute_lines_per_sec_locked(),
                "dropped": self.broker.total_dropped,
                "model_loaded": self.model_loaded,
                "mode": "hybrid" if self.model_loaded else "rules_only",
                "sources": sources,
            }

    async def subscribe(
        self,
        *,
        min_level: str | None = None,
        only_anomalies: bool = False,
        last_event_id: int | None = None,
    ) -> Subscriber:
        async with self._lock:
            return self.broker.subscribe(
                min_level=min_level,
                only_anomalies=only_anomalies,
                last_event_id=last_event_id,
                replay_entries=self._buffer,
            )

    def unsubscribe(self, subscriber: Subscriber) -> None:
        self.broker.unsubscribe(subscriber)
