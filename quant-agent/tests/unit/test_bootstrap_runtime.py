import subprocess
import sys
from pathlib import Path

import pytest

from scripts import bootstrap_runtime
from scripts.run_api import local_settings


def test_failed_environment_rebuild_restores_existing_files_and_private_config(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_runtime, "ROOT", tmp_path)
    old = tmp_path / ".venv"
    old.mkdir()
    (old / "sentinel").write_text("previous environment")
    config = tmp_path / ".env.local"
    config.write_text("PRIVATE_PLACEHOLDER=untouched")

    def fail(*args, **kwargs):
        raise subprocess.CalledProcessError(1, ["synthetic failed venv creation"])

    monkeypatch.setattr(bootstrap_runtime.subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError):
        bootstrap_runtime.rebuild(Path(sys.executable), reuse_installed=False, uv=None)
    assert (old / "sentinel").read_text() == "previous environment"
    assert config.read_text() == "PRIVATE_PLACEHOLDER=untouched"


def test_migrated_console_script_runs_with_the_new_interpreter(tmp_path):
    backup, target = tmp_path / "old", tmp_path / "new"
    (backup / "lib/python3.13/site-packages").mkdir(parents=True)
    (backup / "bin").mkdir()
    (target / "bin").mkdir(parents=True)
    (target / "bin/python").symlink_to(sys.executable)
    command = backup / "bin/migration-probe"
    command.write_text("#!/missing/old-machine/python\nprint('restored')\n")
    command.chmod(0o755)
    bootstrap_runtime._restore_installed(backup, target)
    result = subprocess.run([str(target / "bin/migration-probe")], capture_output=True, text=True, timeout=5)
    assert result.returncode == 0 and result.stdout.strip() == "restored"


def test_api_private_settings_load_only_api_fields_without_shell_expansion(tmp_path, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("QUANT_AGENT_ACCESS_PASSWORD", raising=False)
    monkeypatch.delenv("QUANT_AGENT_AUTH_SIGNING_SECRET", raising=False)
    (tmp_path / ".env.local").write_text(
        "QUANT_AGENT_ACCESS_PASSWORD=private-api-password\n"
        "QUANT_AGENT_AUTH_SIGNING_SECRET=" + "x" * 32 + "\n"
        "QUANT_ALLOW_AUTOPILOT_LIVE=1\nTWELVE_DATA_API_KEY=not-loaded-here\n")
    values = local_settings(tmp_path)
    assert values["QUANT_AGENT_ACCESS_PASSWORD"] == "private-api-password"
    assert "QUANT_ALLOW_AUTOPILOT_LIVE" not in values and "TWELVE_DATA_API_KEY" not in values
    assert values["DATABASE_URL"] == "sqlite:///" + str(tmp_path / "quant_agent_v2.db")
    assert values["QUANT_AGENT_COOKIE_SECURE"] == "0"


def test_explicit_https_cookie_setting_is_preserved(tmp_path, monkeypatch):
    monkeypatch.setenv("QUANT_AGENT_ACCESS_PASSWORD", "test-access-password")
    monkeypatch.setenv("QUANT_AGENT_AUTH_SIGNING_SECRET", "x" * 32)
    monkeypatch.setenv("QUANT_AGENT_COOKIE_SECURE", "1")
    assert local_settings(tmp_path)["QUANT_AGENT_COOKIE_SECURE"] == "1"
