from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

import httpx
import pytest

from backend.api import server
from backend.ml.anomaly_model import train as train_model
from backend.streaming.broker import StreamBroker
from backend.streaming.engine import StreamEngine
from backend.streaming.tailer import FileTailer, resolve_safe_watch_path


def test_broker_drop_oldest_and_replay():
    async def _run():
        broker = StreamBroker(max_queue_size=3)
        sub = broker.subscribe()
        for seq in range(1, 6):
            broker.publish_log(
                {
                    "seq": seq,
                    "id": f"live-{seq}",
                    "log_level": "INFO",
                    "prediction": "Normal",
                    "message": f"msg {seq}",
                }
            )
        assert sub.dropped == 2
        assert broker.total_dropped == 2
        received = []
        while not sub.queue.empty():
            received.append((await sub.queue.get())["id"])
        assert received == [3, 4, 5]

        # Replay via Last-Event-ID
        replay_entries = [
            {"seq": i, "id": f"live-{i}", "log_level": "INFO", "prediction": "Normal"}
            for i in range(1, 6)
        ]
        resumed = broker.subscribe(last_event_id=2, replay_entries=replay_entries)
        resumed_ids = []
        while not resumed.queue.empty():
            resumed_ids.append((await resumed.queue.get())["id"])
        assert resumed_ids == [3, 4, 5]

        broker.unsubscribe(sub)
        broker.unsubscribe(resumed)
        assert broker.connected_clients == 0

    asyncio.run(_run())


def test_engine_ring_buffer_sequence_and_windowed_rules(tmp_path):
    async def _run():
        engine = StreamEngine(
            buffer_size=5,
            model_path=tmp_path / "missing_model.pkl",
            vectorizer_path=tmp_path / "missing_vec.pkl",
        )
        await engine.start()
        try:
            # 8 lines -> buffer caps at 5, seq reaches 8
            lines = [f"2026-01-01 12:00:0{i} INFO [APIGateway] Health check ok" for i in range(5)]
            lines.extend(
                [
                    "2026-01-01 12:00:05 WARN [AuthService] Authentication failed for user alice",
                    "2026-01-01 12:00:06 WARN [AuthService] Authentication failed for user bob",
                    "2026-01-01 12:00:07 WARN [AuthService] Authentication failed for user carol",
                ]
            )
            res = await engine.ingest_lines(lines)
            assert res["accepted"] == 8
            assert res["anomalies"] >= 1

            logs = await engine.get_logs()
            assert len(logs) == 5
            assert [log["seq"] for log in logs] == [4, 5, 6, 7, 8]
            assert [log["id"] for log in logs] == [f"live-{i}" for i in range(4, 9)]

            status = await engine.get_status()
            assert status["buffer_size"] == 5
            assert status["model_loaded"] is False
            assert status["mode"] == "rules_only"

            # Verify no fabricated avgResponseTime when no ms latency in logs
            features = await engine.get_features()
            assert len(features) >= 1
            assert "avgResponseTime" not in features[-1]

            # Verify measured avgResponseTime appears when ms duration exists
            await engine.ingest_lines(
                ["2026-01-01 12:01:00 INFO [APIGateway] Request completed in 42 ms"]
            )
            features_after = await engine.get_features()
            assert features_after[-1]["avgResponseTime"] == 42.0
        finally:
            await engine.stop()

    asyncio.run(_run())


def test_engine_hot_reloads_model_when_mtime_changes(tmp_path):
    async def _run():
        model_path = tmp_path / "anomaly_model.pkl"
        vec_path = tmp_path / "tfidf_vectorizer.pkl"
        engine = StreamEngine(
            buffer_size=50,
            model_path=model_path,
            vectorizer_path=vec_path,
        )
        await engine.start()
        try:
            assert engine.model_loaded is False
            train_model(
                [
                    "info user logged in",
                    "info cache hit session",
                    "info health check ok",
                    "info block replicated successfully",
                    "error connection refused database",
                ],
                model_path=model_path,
                vectorizer_path=vec_path,
            )
            res = await engine.ingest_lines(
                ["2026-01-01 12:00:00 INFO [APIGateway] User logged in"]
            )
            assert res["accepted"] == 1
            assert engine.model_loaded is True
        finally:
            await engine.stop()

    asyncio.run(_run())


def test_tailer_append_partial_truncation_rotation_and_utf8(tmp_path):
    async def _run():
        log_file = tmp_path / "app.log"
        log_file.write_text("2026-01-01 00:00:00 INFO initial line\n", encoding="utf-8")

        received: list[str] = []

        async def collect(lines: list[str]) -> None:
            received.extend(lines)

        tailer = FileTailer(log_file, on_lines=collect, poll_interval=0.05)
        tailer._initialize_position()

        # Initial poll at EOF reads nothing
        assert await tailer.poll_once() == []

        # Partial line should be buffered until newline arrives
        with open(log_file, "ab") as f:
            f.write(b"2026-01-01 00:00:01 INFO half ")
        assert await tailer.poll_once() == []
        assert received == []

        # Complete line + invalid UTF-8 bytes
        with open(log_file, "ab") as f:
            f.write(b"line \xff\xfe done\n")
        await tailer.poll_once()
        assert len(received) == 1
        assert "half line" in received[0] and "done" in received[0]

        # Truncation in place
        received.clear()
        log_file.write_text("2026-01-01 00:00:02 INFO truncated fresh\n", encoding="utf-8")
        await tailer.poll_once()
        assert received == ["2026-01-01 00:00:02 INFO truncated fresh"]

        # Rotation (unlink/rename and recreate new inode)
        received.clear()
        rotated = tmp_path / "app.log.1"
        log_file.replace(rotated)
        log_file.write_text("2026-01-01 00:00:03 ERROR rotated line\n", encoding="utf-8")
        await tailer.poll_once()
        assert received == ["2026-01-01 00:00:03 ERROR rotated line"]

    asyncio.run(_run())


def test_tailer_rejects_paths_outside_watch_dir(tmp_path):
    watch_dir = tmp_path / "watched"
    watch_dir.mkdir()
    inside = watch_dir / "app.log"
    inside.write_text("ok\n", encoding="utf-8")
    outside = tmp_path / "secret.log"
    outside.write_text("secret\n", encoding="utf-8")

    assert resolve_safe_watch_path("app.log", watch_dir=watch_dir) == inside.resolve()

    with pytest.raises(ValueError):
        resolve_safe_watch_path("../secret.log", watch_dir=watch_dir)

    with pytest.raises(ValueError):
        resolve_safe_watch_path(str(outside), watch_dir=watch_dir)

    with pytest.raises(ValueError):
        resolve_safe_watch_path("app.log", watch_dir="")

    # Symlink escape check (skip only if OS denies symlink creation)
    symlink_path = watch_dir / "escape.log"
    try:
        symlink_path.symlink_to(outside)
    except OSError:
        pass
    else:
        with pytest.raises(ValueError):
            resolve_safe_watch_path("escape.log", watch_dir=watch_dir)


def test_sse_endpoint_receives_log_event_and_cleans_up(tmp_path, monkeypatch):
    import socket
    import uvicorn

    async def _run():
        test_engine = StreamEngine(
            buffer_size=100,
            model_path=tmp_path / "none.pkl",
            vectorizer_path=tmp_path / "none_vec.pkl",
        )
        monkeypatch.setattr(server, "stream_engine", test_engine)
        monkeypatch.setattr(server, "_ensure_ml_model_sync", lambda: None)
        await test_engine.start()

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        config = uvicorn.Config(
            server.app, host="127.0.0.1", port=port, log_level="error"
        )
        uvi_server = uvicorn.Server(config)
        server_task = asyncio.create_task(uvi_server.serve())
        while not uvi_server.started:
            await asyncio.sleep(0.02)

        try:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", timeout=10.0
            ) as client:
                async with client.stream("GET", "/stream/logs") as sse_resp:
                    assert sse_resp.status_code == 200
                    assert sse_resp.headers["cache-control"] == "no-cache"
                    assert sse_resp.headers["x-accel-buffering"] == "no"

                    line_iter = sse_resp.aiter_lines()
                    first_event_lines = []
                    async for raw_line in line_iter:
                        first_event_lines.append(raw_line)
                        if raw_line == "":
                            break
                    assert any("event: stats" in l for l in first_event_lines)

                    ingest_resp = await client.post(
                        "/stream/ingest",
                        json={
                            "lines": [
                                "2026-01-01 12:00:00 ERROR [DatabaseService] Database connection refused"
                            ]
                        },
                    )
                    assert ingest_resp.status_code == 200
                    assert ingest_resp.json()["accepted"] == 1

                    event_lines = []
                    async for raw_line in line_iter:
                        event_lines.append(raw_line)
                        if raw_line == "":
                            break

                    event_text = "\n".join(event_lines)
                    assert "event: log" in event_text
                    assert "id: 1" in event_text
                    data_line = next(
                        l for l in event_lines if l.startswith("data: ")
                    )
                    payload = json.loads(data_line[6:])
                    assert payload["id"] == "live-1"
                    assert payload["prediction"] == "Anomaly"
                    assert payload["source"] == "Rules"

                # Wait briefly for server disconnect cleanup
                for _ in range(20):
                    status_resp = await client.get("/stream/status")
                    assert status_resp.status_code == 200
                    if status_resp.json()["connected_clients"] == 0:
                        break
                    await asyncio.sleep(0.05)
                assert status_resp.json()["connected_clients"] == 0
        finally:
            uvi_server.should_exit = True
            await server_task
            await test_engine.stop()

    asyncio.run(_run())


def test_stream_ingest_limits_and_legacy_ingest_append(tmp_path, monkeypatch):
    async def _run():
        test_engine = StreamEngine(
            buffer_size=100,
            model_path=tmp_path / "none.pkl",
            vectorizer_path=tmp_path / "none_vec.pkl",
        )
        monkeypatch.setattr(server, "stream_engine", test_engine)
        monkeypatch.setattr(server, "_ensure_ml_model_sync", lambda: None)
        await test_engine.start()
        try:
            transport = httpx.ASGITransport(app=server.app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://testserver"
            ) as client:
                # Over 1000 lines rejected
                over_lines = await client.post(
                    "/stream/ingest",
                    json={"lines": ["INFO ok"] * 1001},
                )
                assert over_lines.status_code == 400

                # Over 1 MB rejected
                big_line = "x" * (1_048_600)
                over_bytes = await client.post(
                    "/stream/ingest",
                    json={"lines": [big_line]},
                )
                assert over_bytes.status_code == 413

                # Legacy /ingest appends by default and replaces with ?replace=true
                r1 = await client.post(
                    "/ingest",
                    json={"content": "2026-01-01 12:00:00 INFO first"},
                )
                assert r1.status_code == 200
                r2 = await client.post(
                    "/ingest",
                    json={"content": "2026-01-01 12:00:01 INFO second"},
                )
                assert r2.status_code == 200
                logs = (await client.get("/logs")).json()["logs"]
                assert len(logs) == 2

                r3 = await client.post(
                    "/ingest?replace=true",
                    json={"content": "2026-01-01 12:00:02 INFO replaced"},
                )
                assert r3.status_code == 200
                logs_after = (await client.get("/logs")).json()["logs"]
                assert len(logs_after) == 1
                assert logs_after[0]["message"] == "replaced"
        finally:
            await test_engine.stop()

    asyncio.run(_run())


def test_stream_sources_endpoints_enforce_watch_dir(tmp_path, monkeypatch):
    async def _run():
        watch_dir = tmp_path / "logs"
        watch_dir.mkdir()
        target = watch_dir / "live.log"
        target.write_text("", encoding="utf-8")
        outside = tmp_path / "outside.log"
        outside.write_text("secret\n", encoding="utf-8")

        monkeypatch.setenv("LOG_WATCH_DIR", str(watch_dir))
        test_engine = StreamEngine(
            buffer_size=100,
            model_path=tmp_path / "none.pkl",
            vectorizer_path=tmp_path / "none_vec.pkl",
        )
        test_tailer_mgr = server.TailerManager(
            on_lines=test_engine.ingest_lines, poll_interval=0.05
        )
        test_engine.set_sources_provider(test_tailer_mgr)
        monkeypatch.setattr(server, "stream_engine", test_engine)
        monkeypatch.setattr(server, "tailer_manager", test_tailer_mgr)

        await test_engine.start()
        try:
            transport = httpx.ASGITransport(app=server.app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://testserver"
            ) as client:
                bad_resp = await client.post(
                    "/stream/sources", json={"path": str(outside)}
                )
                assert bad_resp.status_code == 400

                ok_resp = await client.post(
                    "/stream/sources", json={"path": "live.log"}
                )
                assert ok_resp.status_code == 200
                assert len(ok_resp.json()["sources"]) == 1

                del_resp = await client.delete(
                    "/stream/sources", params={"path": "live.log"}
                )
                assert del_resp.status_code == 200
                assert del_resp.json()["removed"] is True
                assert del_resp.json()["sources"] == []
        finally:
            await test_tailer_mgr.stop_all()
            await test_engine.stop()

    asyncio.run(_run())


def test_two_sse_clients_receive_stream_and_no_arbitrary_file_read(tmp_path, monkeypatch):
    import socket
    import uvicorn

    async def _run():
        secret_file = tmp_path / "secret.txt"
        secret_file.write_text("TOP_SECRET_LINE\n", encoding="utf-8")

        test_engine = StreamEngine(
            buffer_size=100,
            model_path=tmp_path / "none.pkl",
            vectorizer_path=tmp_path / "none_vec.pkl",
        )
        monkeypatch.setattr(server, "stream_engine", test_engine)
        monkeypatch.setattr(server, "_ensure_ml_model_sync", lambda: None)
        await test_engine.start()

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        config = uvicorn.Config(
            server.app, host="127.0.0.1", port=port, log_level="error"
        )
        uvi_server = uvicorn.Server(config)
        server_task = asyncio.create_task(uvi_server.serve())
        while not uvi_server.started:
            await asyncio.sleep(0.02)

        try:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", timeout=10.0
            ) as client:
                # Ensure sending a file path to /ingest or /stream/ingest does not read the file
                await client.post("/stream/ingest", json={"lines": [str(secret_file)]})
                logs_resp = (await client.get("/logs")).json()["logs"]
                assert all("TOP_SECRET_LINE" not in l["message"] for l in logs_resp)

                async with (
                    client.stream("GET", "/stream/logs") as s1,
                    client.stream("GET", "/stream/logs") as s2,
                ):
                    it1 = s1.aiter_lines()
                    it2 = s2.aiter_lines()
                    # Consume initial stats event on both clients
                    async for line in it1:
                        if line == "":
                            break
                    async for line in it2:
                        if line == "":
                            break

                    status_both = (await client.get("/stream/status")).json()
                    assert status_both["connected_clients"] == 2

                    await client.post(
                        "/stream/ingest",
                        json={"lines": ["2026-12-01 12:00:00 INFO [APIGateway] Dual tab ok"]},
                    )

                    ev1 = []
                    async for line in it1:
                        ev1.append(line)
                        if line == "":
                            break
                    ev2 = []
                    async for line in it2:
                        ev2.append(line)
                        if line == "":
                            break

                    assert any("Dual tab ok" in l for l in ev1)
                    assert any("Dual tab ok" in l for l in ev2)

                for _ in range(20):
                    status_after = (await client.get("/stream/status")).json()
                    if status_after["connected_clients"] == 0:
                        break
                    await asyncio.sleep(0.05)
                assert status_after["connected_clients"] == 0
        finally:
            uvi_server.should_exit = True
            await server_task
            await test_engine.stop()

    asyncio.run(_run())
