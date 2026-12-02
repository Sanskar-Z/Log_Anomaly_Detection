from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable


def resolve_safe_watch_path(
    raw_path: str, watch_dir: str | Path | None = None
) -> Path:
    """Resolve raw_path and ensure it stays strictly inside LOG_WATCH_DIR."""
    root_value = (
        str(watch_dir).strip()
        if watch_dir is not None
        else os.getenv("LOG_WATCH_DIR", "").strip()
    )
    if not root_value:
        raise ValueError("LOG_WATCH_DIR is not configured")

    root = Path(root_value).resolve()
    if not root.exists() or not root.is_dir():
        raise ValueError("LOG_WATCH_DIR does not exist or is not a directory")

    if not raw_path or not raw_path.strip():
        raise ValueError("Log source path must not be empty")

    candidate_input = Path(raw_path)
    candidate = (
        candidate_input if candidate_input.is_absolute() else (root / candidate_input)
    ).resolve()

    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"Path escapes LOG_WATCH_DIR: {raw_path}") from exc

    if candidate == root:
        raise ValueError("Watch path must point to a file, not the root directory")

    return candidate


@dataclass
class _FileIdentity:
    dev: int
    ino: int


class FileTailer:
    """Async polling file tailer handling append, rotation, truncation, and partial lines."""

    def __init__(
        self,
        path: Path,
        on_lines: Callable[[list[str]], Awaitable[object]],
        poll_interval: float = 0.25,
    ) -> None:
        self.path = path
        self.on_lines = on_lines
        self.poll_interval = poll_interval
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._offset: int = 0
        self._identity: _FileIdentity | None = None
        self._partial: bytes = b""

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self) -> None:
        if self.running:
            return
        self._stop_event.clear()
        self._initialize_position()
        self._task = asyncio.create_task(self._run(), name=f"tailer:{self.path.name}")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def _initialize_position(self) -> None:
        try:
            st = os.stat(self.path)
            self._identity = _FileIdentity(dev=st.st_dev, ino=st.st_ino)
            self._offset = st.st_size
        except FileNotFoundError:
            self._identity = None
            self._offset = 0

    def _poll_new_lines_sync(self) -> list[str]:
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            # File temporarily absent during rotation; reset partial state on next creation
            return []

        current_id = _FileIdentity(dev=st.st_dev, ino=st.st_ino)
        if self._identity is None:
            # File appeared after start; read from beginning
            self._identity = current_id
            self._offset = 0
            self._partial = b""
        elif current_id != self._identity:
            # Rotated/replaced file; start from offset 0 of new file
            self._identity = current_id
            self._offset = 0
            self._partial = b""
        elif st.st_size < self._offset:
            # Truncated in place; start from offset 0
            self._offset = 0
            self._partial = b""

        if st.st_size == self._offset:
            return []

        with open(self.path, "rb") as f:
            f.seek(self._offset)
            chunk = f.read()
            self._offset = f.tell()

        if not chunk:
            return []

        data = self._partial + chunk
        parts = data.split(b"\n")
        if data.endswith(b"\n"):
            self._partial = b""
            complete = parts[:-1]
        else:
            self._partial = parts[-1]
            complete = parts[:-1]

        lines: list[str] = []
        for raw_line in complete:
            text = raw_line.decode("utf-8", errors="ignore").rstrip("\r")
            if text.strip():
                lines.append(text)
        return lines

    async def poll_once(self) -> list[str]:
        lines = await asyncio.to_thread(self._poll_new_lines_sync)
        if lines:
            await self.on_lines(lines)
        return lines

    async def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"[tailer] error reading {self.path}: {exc}")
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self.poll_interval
                )
            except asyncio.TimeoutError:
                continue


class TailerManager:
    """Manages active FileTailer instances restricted to LOG_WATCH_DIR."""

    def __init__(
        self,
        on_lines: Callable[[list[str]], Awaitable[object]],
        poll_interval: float = 0.25,
    ) -> None:
        self._on_lines = on_lines
        self._poll_interval = poll_interval
        self._tailers: dict[Path, FileTailer] = {}

    def start_source(
        self, raw_path: str, watch_dir: str | Path | None = None
    ) -> Path:
        safe_path = resolve_safe_watch_path(raw_path, watch_dir=watch_dir)
        if not safe_path.exists():
            raise FileNotFoundError(f"Log file not found: {safe_path.name}")
        if not safe_path.is_file():
            raise ValueError(f"Target is not a file: {safe_path.name}")
        if safe_path not in self._tailers:
            tailer = FileTailer(
                safe_path,
                on_lines=self._on_lines,
                poll_interval=self._poll_interval,
            )
            tailer.start()
            self._tailers[safe_path] = tailer
        return safe_path

    async def stop_source(
        self, raw_path: str, watch_dir: str | Path | None = None
    ) -> bool:
        safe_path = resolve_safe_watch_path(raw_path, watch_dir=watch_dir)
        tailer = self._tailers.pop(safe_path, None)
        if tailer is None:
            return False
        await tailer.stop()
        return True

    async def stop_all(self) -> None:
        for tailer in list(self._tailers.values()):
            await tailer.stop()
        self._tailers.clear()

    def list_sources(self) -> list[dict[str, object]]:
        return [
            {
                "path": str(path),
                "name": path.name,
                "running": tailer.running,
            }
            for path, tailer in self._tailers.items()
        ]
