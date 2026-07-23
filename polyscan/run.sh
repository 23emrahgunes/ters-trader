#!/usr/bin/env bash
# Polyscan panelini hizli calistir (systemd kullanmadan).
#   tmux new -s polyscan './run.sh'
#   ./run.sh
# Panel varsayilan olarak SADECE 127.0.0.1'e baglanir. VPS'ten izlemek icin:
#   ssh -L 8900:127.0.0.1:8900 kullanici@vps   ->   http://127.0.0.1:8900
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -d .venv ]; then
  python3 -m venv .venv
  ./.venv/bin/pip install --upgrade pip >/dev/null
  ./.venv/bin/pip install -r requirements.txt
fi

if [ -f .env ]; then
  set -a; . ./.env; set +a
fi

export PYTHONUNBUFFERED=1
export PYTHONIOENCODING=utf-8
exec ./.venv/bin/python app.py
