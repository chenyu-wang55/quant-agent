#!/bin/zsh
set -eu
observer_root="${0:A:h}"
cd "$observer_root"
if [[ ! -x .venv/bin/python ]]; then
  print "请先恢复项目 Python 环境：scripts/bootstrap_runtime.py"
  read "observer_reply?按回车退出"
  exit 1
fi
if ! .venv/bin/python - <<'PY' >/dev/null 2>&1
import json, urllib.request
with urllib.request.urlopen('http://127.0.0.1:8001/observer/status', timeout=2) as response:
    result = json.load(response)
    assert result['read_only'] and result['password_required'] is False
PY
then
  mkdir -p artifacts/runtime
  nohup .venv/bin/python scripts/run_observer.py > artifacts/runtime/observer.log 2>&1 &
  for observer_attempt in {1..20}; do
    if curl --silent --fail http://127.0.0.1:8001/observer/status >/dev/null; then
      break
    fi
    sleep 1
  done
fi
open http://127.0.0.1:8001/
