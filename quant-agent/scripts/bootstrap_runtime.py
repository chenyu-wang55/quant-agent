"""Rebuild the repository environment after checkout or machine migration.

This entry point intentionally supports the macOS system Python 3.9. It does
not import the application, load secrets, migrate a database or start services.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _supported(python: Path) -> bool:
    try:
        result = subprocess.run([str(python), "-c", "import sys;print('%s.%s'%sys.version_info[:2])"],
                                text=True, capture_output=True, timeout=15)
        return result.returncode == 0 and result.stdout.strip() == "3.13"
    except (OSError, subprocess.TimeoutExpired):
        return False


def select_python(explicit: str | None) -> Path:
    if explicit:
        candidate = Path(explicit).expanduser().absolute()
        if _supported(candidate):
            return candidate
        raise ValueError("--python must identify an executable Python 3.13 interpreter")
    system = shutil.which("python3.13")
    candidates = ([Path(system)] if system else []) + sorted(
        (ROOT / ".runtime/python").glob("*/bin/python3.13"), reverse=True)
    for candidate in candidates:
        if _supported(candidate):
            return candidate
    raise ValueError("Python 3.13 is missing; install it or use uv python install 3.13, then pass --python PATH")


def _restore_installed(backup: Path, target: Path) -> None:
    old_site = backup / "lib/python3.13/site-packages"
    if not old_site.is_dir():
        raise ValueError("the previous environment has no Python 3.13 packages to reuse")
    shutil.copytree(old_site, target / "lib/python3.13/site-packages", dirs_exist_ok=True)
    # Console scripts contain the previous machine's absolute interpreter path.
    # Recreate their shebangs while preserving packaged native executables.
    for source in (backup / "bin").iterdir():
        if source.is_symlink() or source.name.startswith(("python", "activate", "Activate")) or not source.is_file():
            continue
        raw = source.read_bytes()
        if raw.startswith(b"#!"):
            _, _, body = raw.partition(b"\n")
            raw = ("#!" + str(target / "bin/python") + "\n").encode() + body
        destination = target / "bin" / source.name
        destination.write_bytes(raw)
        destination.chmod(source.stat().st_mode & 0o777)


def rebuild(python: Path, *, reuse_installed: bool, uv: Path | None) -> None:
    target = ROOT / ".venv"
    if target.is_symlink():
        raise ValueError("repository .venv must be a directory, not a symbolic link")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    backup = ROOT / "artifacts/runtime" / ("venv-before-" + stamp)
    existed = target.exists()
    if existed:
        backup.parent.mkdir(parents=True, exist_ok=True)
        target.rename(backup)
    try:
        subprocess.run([str(python), "-m", "venv", *( ["--without-pip"] if reuse_installed and existed else []),
                        str(target)], check=True)
        if reuse_installed and existed:
            _restore_installed(backup, target)
        executable = target / "bin/python"
        env = dict(os.environ, PIP_CACHE_DIR=str(ROOT / ".runtime/cache/pip"),
                   UV_CACHE_DIR=str(ROOT / ".runtime/cache/uv"))
        if uv:
            prefix = [str(uv), "pip", "install", "--python", str(executable)]
        else:
            prefix = [str(executable), "-m", "pip", "install"]
        subprocess.run(prefix + ["-r", str(ROOT / "requirements.lock")], cwd=ROOT, env=env, check=True)
        subprocess.run(prefix + ["--no-deps", "-e", str(ROOT)], cwd=ROOT, env=env, check=True)
        subprocess.run([str(executable), "-m", "pip", "check"], cwd=ROOT, env=env, check=True)
        subprocess.run([str(executable), "-c", "import fastapi,httpx2,numpy,pandas,sqlalchemy,exchange_calendars"],
                       cwd=ROOT, check=True)
    except BaseException:
        if target.exists():
            failed = ROOT / "artifacts/runtime" / ("venv-incomplete-" + stamp)
            failed.parent.mkdir(parents=True, exist_ok=True)
            target.rename(failed)
        if existed:
            backup.rename(target)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="Recreate the locked Python 3.13 project environment")
    parser.add_argument("--python", help="existing Python 3.13 executable, including project-managed installations")
    parser.add_argument("--reuse-installed", action="store_true", help="reuse Python 3.13 packages from a migrated environment")
    parser.add_argument("--rebuild", action="store_true", help="rebuild even if the existing interpreter works")
    args = parser.parse_args()
    try:
        python = select_python(args.python)
        if not args.rebuild and _supported(ROOT / ".venv/bin/python"):
            print(json.dumps({"status": "already_available", "python": str(ROOT / ".venv/bin/python")}))
            return 0
        local_uv = ROOT / ".runtime/bin/uv"
        system_uv = shutil.which("uv")
        uv = local_uv if local_uv.is_file() else (Path(system_uv) if system_uv else None)
        rebuild(python, reuse_installed=args.reuse_installed, uv=uv)
        print(json.dumps({"status": "ready", "python": str(ROOT / ".venv/bin/python"), "python_family": "3.13"}))
        return 0
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        print(json.dumps({"status": "blocked", "reason": str(exc)}))
        return 2


if __name__ == "__main__":
    sys.exit(main())
