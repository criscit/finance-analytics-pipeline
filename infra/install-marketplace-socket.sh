#!/bin/bash
set -eu
cd "$(dirname "$0")/.."
python_bin="$(poetry env info --executable)"
"$python_bin" -c 'import playwright.sync_api'
units="$HOME/.config/systemd/user"
mkdir -p "$units" data/dagster_home
cat > "$units/finance-marketplace.socket" <<EOF
[Unit]
Description=Local finance marketplace requests

[Socket]
ListenStream=$PWD/data/dagster_home/fetch.sock
SocketMode=0600
Accept=yes
MaxConnections=1
RemoveOnStop=yes

[Install]
WantedBy=sockets.target
EOF
cat > "$units/finance-marketplace@.service" <<EOF
[Unit]
Description=Collect WB and Ozon snapshots

[Service]
WorkingDirectory=$PWD
ExecStart="$python_bin" -m scripts.fetch.monthly
StandardInput=socket
StandardOutput=socket
StandardError=journal
RuntimeMaxSec=45min
UMask=0077
EOF
systemctl --user daemon-reload
systemctl --user enable --now finance-marketplace.socket
