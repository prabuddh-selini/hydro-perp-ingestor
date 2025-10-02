#!/usr/bin/env bash
set -euo pipefail
USER_NAME="${USER:-ubuntu}"
SERVICE_FILE="/etc/systemd/system/hydro-ingestor@${USER_NAME}.service"
sudo cp deploy/hydro-ingestor.service "$SERVICE_FILE"
sudo systemctl daemon-reload
sudo systemctl enable "hydro-ingestor@${USER_NAME}.service"
sudo systemctl start "hydro-ingestor@${USER_NAME}.service"
echo "✅ systemd started. Logs: sudo journalctl -u hydro-ingestor@${USER_NAME}.service -f"
