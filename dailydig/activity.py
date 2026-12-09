"""Live progress of running jobs, for the Activity panel: a phase, an optional percent and a short log per job.

Stored in the job row (`jobs.progress`, JSON) so it survives restarts and stays readable after the job has
finished or failed. The worker binds the job to the current asyncio task; code deep in the pipeline just calls
`activity.log(...)` / `activity.progress(...)`, which are no-ops when nothing is bound (tests, API calls).
"""
from __future__ import annotations

import json
import time
from contextvars import ContextVar

MAX_LINES = 80
WRITE_EVERY_S = 1.0          # throttle for percent updates; log lines are written at once


class Tracker:
    def __init__(self, db, job_id: int, state: dict | None = None):
        self.db, self.job_id = db, job_id
        self.state = state or {"phase": None, "pct": None, "detail": None, "lines": []}
        self._last_write = 0.0

    def _write(self, force: bool = False) -> None:
        t = time.time()
        if not force and t - self._last_write < WRITE_EVERY_S:
            return
        self._last_write = t
        self.state["updated_at"] = t
        try:
            self.db.execute("UPDATE jobs SET progress=? WHERE id=?", (json.dumps(self.state), self.job_id))
        except Exception:  # noqa: BLE001 - progress is best-effort, never break the job over it
            pass

    def log(self, msg: str, *, phase: str | None = None) -> None:
        if phase and phase != self.state.get("phase"):
            self.state.update(phase=phase, pct=None, detail=None)
        lines = self.state.setdefault("lines", [])
        lines.append([round(time.time(), 1), str(msg)[:400]])
        del lines[:-MAX_LINES]
        self._write(force=True)

    def progress(self, pct: float | None = None, detail: str | None = None) -> None:
        self.state["pct"] = None if pct is None else max(0.0, min(100.0, round(pct, 1)))
        self.state["detail"] = detail
        self._write(force=pct is not None and pct >= 100)


_current: ContextVar[Tracker | None] = ContextVar("dailydig_activity", default=None)


def begin(db, job) -> object:
    """Bind `job` to the running task. Keeps the log of earlier attempts so a retry shows why it retried."""
    try:
        r = db.one("SELECT progress FROM jobs WHERE id=?", (job.id,))
        state = json.loads(r["progress"]) if r and r["progress"] else None
    except Exception:  # noqa: BLE001
        state = None
    tr = Tracker(db, job.id, state)
    tr.state.update(phase="starting", pct=None, detail=None, attempt=job.attempts, started_at=time.time())
    if tr.state.get("lines"):
        tr.log(f"── attempt {job.attempts}/{job.max_attempts} ──")
    return _current.set(tr)


def end(token, msg: str | None = None, *, phase: str = "done") -> None:
    tr = _current.get()
    if tr:
        if msg:
            tr.log(msg, phase=phase)
        else:
            tr.state["phase"] = phase
            tr._write(force=True)
    _current.reset(token)


def log(msg: str, *, phase: str | None = None) -> None:
    tr = _current.get()
    if tr:
        tr.log(msg, phase=phase)


def progress(pct: float | None = None, detail: str | None = None) -> None:
    tr = _current.get()
    if tr:
        tr.progress(pct, detail)


def parse(raw: str | None) -> dict | None:
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None
