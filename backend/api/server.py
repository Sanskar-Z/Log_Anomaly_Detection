from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

backend_root = Path(__file__).resolve().parent.parent
project_root = backend_root.parent
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from backend.ml.anomaly_model import predict
from backend.parser.log_parser import parse_logs
from backend.preprocessing.log_processor import clean_message, process_logs
from backend.rules.rule_engine import combine_with_ml, run_rules_single
from backend.streaming.engine import StreamEngine
from backend.streaming.tailer import TailerManager

MAX_STREAM_LINES = 1000
MAX_STREAM_BYTES = 1_048_576  # 1 MB

stream_engine = StreamEngine()
tailer_manager = TailerManager(on_lines=stream_engine.ingest_lines, poll_interval=0.25)
stream_engine.set_sources_provider(tailer_manager)


def _ensure_ml_model_sync() -> None:
    from backend.ml.anomaly_model import train as train_model
    from backend.train import load_messages

    model, vectorizer = stream_engine.get_cached_ml_components_sync()
    if model is None or vectorizer is None:
        msgs = load_messages()
        if msgs:
            train_model(msgs)
            print(f"[startup] auto-trained ML model on {len(msgs)} messages")
        else:
            print(
                "[startup] no training messages found; ML backend will use rule-only fallback"
            )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(_ensure_ml_model_sync)
    await stream_engine.start()
    try:
        yield
    finally:
        await tailer_manager.stop_all()
        await stream_engine.stop()


def _get_cors_origins() -> list[str]:
    default_origins = "http://localhost:8080,http://127.0.0.1:8080"
    raw = os.getenv("CORS_ORIGINS", default_origins)
    origins = [origin.strip() for origin in raw.split(",") if origin.strip()]
    return origins or ["http://localhost:8080", "http://127.0.0.1:8080"]


app = FastAPI(title="Log Anomaly Detection API", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=_get_cors_origins(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class AnalyzeRequest(BaseModel):
    message: str


class AnalyzeResponse(BaseModel):
    message: str
    prediction: str
    confidence: float
    source: str


class IngestRequest(BaseModel):
    content: str


class StreamIngestRequest(BaseModel):
    lines: list[str]


class StreamSourceRequest(BaseModel):
    path: str


class DatasetSplitRequest(BaseModel):
    test_ratio: float = 0.2
    random_state: int = 42


class DatasetAnalyzeRequest(BaseModel):
    paths: list[str] = []


def _format_sse(event: str, data: dict, event_id: int | None = None) -> str:
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    lines.append(f"data: {json.dumps(data)}")
    return "\n".join(lines) + "\n\n"


@app.post("/analyze-log", response_model=AnalyzeResponse)
async def analyze_log(req: AnalyzeRequest):
    model, vectorizer = await stream_engine._ensure_models_loaded()
    if model is None or vectorizer is None:
        raise HTTPException(
            500, "ML model not trained. Run: python backend/train.py"
        )
    cleaned = clean_message(req.message)
    if not cleaned:
        cleaned = req.message[:500]
    ml_results = await asyncio.to_thread(predict, [cleaned], model, vectorizer)
    ml_pred = ml_results[0]
    parsed = parse_logs(req.message)
    log_dict = parsed[0] if parsed else {"message": req.message, "raw": req.message}
    rule_result = run_rules_single(log_dict, [log_dict], 0)
    final_pred, source, _reason = combine_with_ml(rule_result, ml_pred["prediction"])
    confidence = ml_pred["confidence"]
    return AnalyzeResponse(
        message=req.message[:500],
        prediction=final_pred,
        confidence=confidence,
        source=source,
    )


@app.get("/logs")
async def get_logs():
    return {"logs": await stream_engine.get_logs()}


@app.get("/stats")
async def get_stats():
    return await stream_engine.get_stats()


@app.get("/features")
async def get_features():
    return {"features": await stream_engine.get_features(limit=50)}


@app.get("/recent-anomalies")
async def get_recent_anomalies():
    return {"anomalies": await stream_engine.get_recent_anomalies(limit=50)}


@app.post("/stream/ingest")
async def stream_ingest(request: Request):
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > MAX_STREAM_BYTES:
                raise HTTPException(
                    status_code=413, detail="Payload exceeds 1 MB limit"
                )
        except ValueError:
            pass

    raw_body = await request.body()
    if len(raw_body) > MAX_STREAM_BYTES:
        raise HTTPException(status_code=413, detail="Payload exceeds 1 MB limit")

    try:
        payload = json.loads(raw_body.decode("utf-8"))
        req = StreamIngestRequest.model_validate(payload)
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Invalid request body: {exc}") from exc

    if len(req.lines) > MAX_STREAM_LINES:
        raise HTTPException(
            status_code=400,
            detail=f"Batch exceeds maximum of {MAX_STREAM_LINES} lines",
        )

    result = await stream_engine.ingest_lines(req.lines)
    return {"accepted": result["accepted"], "anomalies": result["anomalies"]}


@app.get("/stream/status")
async def stream_status():
    return await stream_engine.get_status()


@app.post("/stream/sources")
async def start_stream_source(req: StreamSourceRequest):
    try:
        safe_path = tailer_manager.start_source(req.path)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "message": "Watching log source",
        "path": str(safe_path),
        "sources": tailer_manager.list_sources(),
    }


@app.delete("/stream/sources")
async def stop_stream_source(
    path: Optional[str] = Query(default=None),
    req: Optional[StreamSourceRequest] = Body(default=None),
):
    target_path = path or (req.path if req is not None else "")
    if not target_path:
        raise HTTPException(status_code=400, detail="Source path is required")
    try:
        removed = await tailer_manager.stop_source(target_path)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "message": "Source stopped" if removed else "Source was not active",
        "removed": removed,
        "sources": tailer_manager.list_sources(),
    }


@app.get("/stream/logs")
async def stream_logs(
    request: Request,
    min_level: Optional[str] = Query(default=None),
    only_anomalies: bool = Query(default=False),
    last_event_id_param: Optional[int] = Query(default=None, alias="last_event_id"),
):
    raw_last_id = request.headers.get("Last-Event-ID")
    last_event_id: int | None = last_event_id_param
    if raw_last_id:
        try:
            last_event_id = int(raw_last_id.strip())
        except ValueError:
            pass

    sub = await stream_engine.subscribe(
        min_level=min_level,
        only_anomalies=only_anomalies,
        last_event_id=last_event_id,
    )

    async def event_generator():
        last_stats_sent = 0.0
        last_heartbeat_sent = time.monotonic()
        try:
            # Flush an initial stats snapshot immediately so client sees mode and dropped count
            initial_stats = await stream_engine.get_stats()
            yield _format_sse(
                "stats",
                {
                    **initial_stats,
                    "dropped": sub.dropped,
                    "model_loaded": stream_engine.model_loaded,
                },
            )
            last_stats_sent = time.monotonic()

            while True:
                if await request.is_disconnected():
                    break

                now = time.monotonic()
                next_stats_in = max(0.05, 2.0 - (now - last_stats_sent))
                next_heartbeat_in = max(0.05, 15.0 - (now - last_heartbeat_sent))
                wait_timeout = min(next_stats_in, next_heartbeat_in, 1.0)

                try:
                    item = await asyncio.wait_for(sub.queue.get(), timeout=wait_timeout)
                    yield _format_sse(
                        item["event"], item["data"], event_id=item.get("id")
                    )
                except asyncio.TimeoutError:
                    pass

                now = time.monotonic()
                if now - last_stats_sent >= 2.0:
                    stats_payload = await stream_engine.get_stats()
                    yield _format_sse(
                        "stats",
                        {
                            **stats_payload,
                            "dropped": sub.dropped,
                            "model_loaded": stream_engine.model_loaded,
                        },
                    )
                    last_stats_sent = now

                if now - last_heartbeat_sent >= 15.0:
                    yield _format_sse(
                        "heartbeat",
                        {"ts": datetime.now(timezone.utc).isoformat()},
                    )
                    last_heartbeat_sent = now
        except asyncio.CancelledError:
            raise
        finally:
            stream_engine.unsubscribe(sub)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


@app.get("/datasets")
async def get_datasets():
    from backend.train import (
        DATASET_DIR,
        TEST_DATASET_DIR,
        TRAIN_DATASET_DIR,
        discover_dataset_paths,
    )

    datasets = []
    for path in discover_dataset_paths(TEST_DATASET_DIR):
        try:
            parsed = parse_logs(path.read_text(encoding="utf-8", errors="ignore"))
            records = len(parsed)
        except OSError:
            records = 0
        datasets.append(
            {
                "path": str(path.relative_to(TEST_DATASET_DIR)),
                "name": path.name,
                "extension": path.suffix.lower(),
                "size_bytes": path.stat().st_size,
                "records": records,
            }
        )
    return {
        "datasets": datasets,
        "split": {
            "available": TEST_DATASET_DIR.exists()
            and bool(discover_dataset_paths(TEST_DATASET_DIR)),
            "train_path": str(TRAIN_DATASET_DIR.relative_to(DATASET_DIR)),
            "test_path": str(TEST_DATASET_DIR.relative_to(DATASET_DIR)),
        },
    }


@app.post("/datasets/split")
async def split_datasets(req: DatasetSplitRequest):
    from backend.train import split_dataset

    try:
        return {
            "message": "Dataset split created",
            "split": split_dataset(req.test_ratio, req.random_state),
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/datasets/train")
async def train_split_datasets():
    from backend.ml.anomaly_model import train as train_model
    from backend.train import (
        TEST_DATASET_DIR,
        TRAIN_DATASET_DIR,
        load_processed_logs,
        split_dataset,
    )

    if not TRAIN_DATASET_DIR.exists():
        raise HTTPException(status_code=400, detail="No datasets/train directory found")
    if not TEST_DATASET_DIR.exists() or not any(TEST_DATASET_DIR.rglob("*")):
        try:
            split_dataset()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    records, sources = load_processed_logs(TRAIN_DATASET_DIR)
    messages = [
        record.get("cleaned_message") or record.get("message", "")
        for record in records
    ]
    if not messages:
        raise HTTPException(
            status_code=400, detail="datasets/train contains no parseable logs"
        )
    await asyncio.to_thread(train_model, messages)
    await stream_engine._ensure_models_loaded()
    return {
        "message": "Model trained on generated training split",
        "train_sources": sources,
        "train_records": len(messages),
    }


@app.post("/datasets/evaluate")
async def evaluate_split_datasets():
    from backend.ml.evaluation import (
        build_hybrid_predictions,
        build_silver_labels,
        evaluate_binary,
    )
    from backend.train import TEST_DATASET_DIR, TRAIN_DATASET_DIR, load_processed_logs

    if not TRAIN_DATASET_DIR.exists() or not TEST_DATASET_DIR.exists():
        raise HTTPException(
            status_code=400, detail="Create datasets/test by training first"
        )
    model, vectorizer = await stream_engine._ensure_models_loaded()
    if model is None or vectorizer is None:
        raise HTTPException(
            status_code=400, detail="Train the model before evaluating the test split"
        )

    test_logs, sources = load_processed_logs(TEST_DATASET_DIR)
    if not test_logs:
        raise HTTPException(
            status_code=400, detail="The generated test split contains no parseable logs"
        )
    test_messages = [
        log.get("cleaned_message") or log.get("message", "") for log in test_logs
    ]
    labels = build_silver_labels(test_logs)
    ml_output = await asyncio.to_thread(predict, test_messages, model, vectorizer)
    ml_labels = [1 if result["prediction"] == "Anomaly" else 0 for result in ml_output]
    hybrid_labels = build_hybrid_predictions(test_logs, ml_labels)
    return {
        "test_sources": sources,
        "test_records": len(test_logs),
        "labeling": "silver",
        "ml_only": evaluate_binary(labels, ml_labels),
        "hybrid_ml_rules": evaluate_binary(labels, hybrid_labels),
    }


@app.post("/datasets/analyze")
async def analyze_datasets(req: DatasetAnalyzeRequest):
    from backend.train import TEST_DATASET_DIR, discover_dataset_paths

    model, vectorizer = await stream_engine._ensure_models_loaded()
    if model is None or vectorizer is None:
        raise HTTPException(
            status_code=400, detail="Train the model before analyzing test datasets"
        )

    available = [path.resolve() for path in discover_dataset_paths(TEST_DATASET_DIR)]
    selected = req.paths or [
        str(path.relative_to(TEST_DATASET_DIR)) for path in available
    ]
    selected_paths = []
    test_root = TEST_DATASET_DIR.resolve()
    for relative_path in selected:
        candidate = (TEST_DATASET_DIR / relative_path).resolve()
        try:
            candidate.relative_to(test_root)
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid test dataset path: {relative_path}"
            ) from exc
        if candidate not in available:
            raise HTTPException(
                status_code=404, detail=f"Test dataset not found: {relative_path}"
            )
        selected_paths.append(candidate)

    parsed_logs = []
    for path in selected_paths:
        parsed_logs.extend(parse_logs(path.read_text(encoding="utf-8", errors="ignore")))
    processed = process_logs(parsed_logs)
    messages = [
        log.get("cleaned_message") or log.get("message", "") for log in processed
    ]
    ml_predictions = await asyncio.to_thread(predict, messages, model, vectorizer)

    results = []
    for index, (log, prediction) in enumerate(zip(processed, ml_predictions)):
        rule_result = run_rules_single(log, processed, index)
        dataset_label = log.get("dataset_label")
        if dataset_label in (0, 1):
            final = "Anomaly" if dataset_label else "Normal"
            source = "Dataset label"
            reason = "BGL benchmark label"
        else:
            final, source, reason = combine_with_ml(
                rule_result, prediction["prediction"]
            )
        results.append(
            {
                "prediction": final,
                "confidence": prediction["confidence"],
                "source": source,
                "detection_reason": reason,
                "rule_triggered": rule_result.triggered if rule_result else False,
            }
        )

    await stream_engine.replace_with_scored(processed, results)
    return {
        "message": "Selected test datasets analyzed",
        "paths": selected,
        "count": len(processed),
        "anomalies": sum(
            1 for result in results if result["prediction"] == "Anomaly"
        ),
    }


@app.post("/ingest")
async def ingest_logs(req: IngestRequest, replace: bool = Query(default=False)):
    lines = [line for line in req.content.splitlines() if line.strip()]
    if not lines:
        if replace:
            await stream_engine.clear()
        return {"message": "No parseable logs", "count": 0}

    if replace:
        await stream_engine.clear()

    model, vectorizer = await stream_engine._ensure_models_loaded()
    if model is None or vectorizer is None:
        try:
            await asyncio.to_thread(_ensure_ml_model_sync)
        except Exception:
            pass

    result = await stream_engine.ingest_lines(lines)
    if result["accepted"] == 0:
        return {"message": "No parseable logs", "count": 0}
    return {
        "message": "OK",
        "count": result["accepted"],
        "anomalies": result["anomalies"],
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
