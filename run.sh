#!/usr/bin/env bash
# Hizli calistirma (systemd kullanmadan). VPS'te tmux/nohup icin uygun.
#   tmux new -s rev './run.sh'      # tmux oturumunda
#   ./run.sh                        # on planda
set -euo pipefail
cd "$(dirname "$0")"

# Sanal ortam (yoksa olustur) + bagimliliklar
if [ ! -d .venv ]; then
  python3 -m venv .venv
  ./.venv/bin/pip install --upgrade pip >/dev/null
  ./.venv/bin/pip install -r requirements.txt
fi

# .env varsa yukle (opsiyonel)
if [ -f .env ]; then
  set -a; . ./.env; set +a
fi

export PYTHONUNBUFFERED=1
export PYTHONIOENCODING=utf-8
exec ./.venv/bin/python reversal_scanner.py
