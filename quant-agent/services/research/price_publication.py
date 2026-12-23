"""One writer per output directory and atomic publication of complete immutable runs."""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from services.ingestion.sec_facts import FreeDataError
from services.research.price_data import canonical

RUN_ID = re.compile(r"price_study_[a-f0-9]{24}")


class StudyBusy(FreeDataError):
    pass


def private_atomic_write(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(raw)
        temporary = Path(handle.name)
    try:
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def writer_active(root: Path) -> bool:
    path = root / ".writer.lock"
    if not path.exists():
        return False
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


class StudyAttempt:
    def __init__(self, root: Path):
        self.root = root
        self.path = root / "latest_attempt.json"
        previous = json.loads(self.path.read_bytes()) if self.path.exists() else {}
        if not isinstance(previous, dict):
            raise FreeDataError("invalid previous research attempt")
        generation = previous.get("generation", 0)
        if not isinstance(generation, int) or generation < 0:
            raise FreeDataError("invalid research publication generation")
        self.state = {"schema_version": 2, "status": "collecting", "attempt_id": uuid4().hex,
                      "generation": generation + 1, "started_at": datetime.now(timezone.utc).isoformat(),
                      "execution_allowed": False}
        private_atomic_write(self.path, canonical(self.state))

    def block(self, reason: str) -> None:
        self.state.update(status="blocked", reason=reason, finished_at=datetime.now(timezone.utc).isoformat())
        private_atomic_write(self.path, canonical(self.state))

    def publish(self, report: dict, files: dict[str, bytes]) -> Path:
        run_id = report["run_id"]
        if not RUN_ID.fullmatch(run_id) or set(files) != {"report.json", "report.md", "trades.csv", "equity.csv"}:
            raise FreeDataError("invalid immutable research run")
        run = self.root / "runs" / run_id
        if run.is_symlink():
            raise FreeDataError("immutable research run cannot be a symbolic link")
        run.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        manifest = {name: {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
                    for name, raw in files.items()}
        if run.exists():
            for name, raw in files.items():
                path = run / name
                if path.is_symlink() or not path.is_file() or path.read_bytes() != raw:
                    raise FreeDataError("existing study ID has different or incomplete report bytes")
        else:
            with tempfile.TemporaryDirectory(prefix=".pending-", dir=run.parent) as temporary:
                stage = Path(temporary) / "run"
                stage.mkdir(mode=0o700)
                for name, raw in {**files, "manifest.json": canonical(manifest)}.items():
                    private_atomic_write(stage / name, raw)
                os.rename(stage, run)
        # Legacy readers retain this file. New readers resolve the one atomic
        # attempt pointer only after all immutable run files exist.
        private_atomic_write(self.root / "latest.json", files["report.json"])
        self.state.update(status="completed_research", run_id=run_id,
                          report_sha256=manifest["report.json"]["sha256"],
                          finished_at=datetime.now(timezone.utc).isoformat())
        private_atomic_write(self.path, canonical(self.state))
        return run


@contextmanager
def study_writer(root: Path):
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(root / ".writer.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    attempt = None
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise StudyBusy("another research attempt is running in this output directory") from exc
        attempt = StudyAttempt(root)
        yield attempt
    finally:
        try:
            if attempt is not None and attempt.state["status"] == "collecting":
                attempt.block("research process interrupted before publication")
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
