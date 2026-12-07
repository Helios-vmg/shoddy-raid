#!/usr/bin/env bash
#
# shoddy-raid daemon install script (Debian host assumed).
#
# Installs the daemon binary and creates a systemd service that runs the
# daemon at system startup.
#
# Usage:
#   sudo ./install.sh [--config /path/to/daemon.json] [--service-name NAME]
#
# Defaults:
#   - Binary installed to /usr/local/bin/shoddy-raid-daemon
#   - Service name: shoddy-raid-daemon
#   - Config file: /etc/shoddy-raid/daemon.json (created if missing)
#   - Service enabled at boot (systemctl enable) and started immediately.

set -euo pipefail

SERVICE_NAME="shoddy-raid-daemon"
CONFIG_PATH="/etc/shoddy-raid/daemon.json"
BIN_PATH="/usr/local/bin/shoddy-raid-daemon"

# Parse arguments.
while [[ $# -gt 0 ]]; do
    case "$1" in
        --config)
            CONFIG_PATH="$2"
            shift 2
            ;;
        --service-name)
            SERVICE_NAME="$2"
            shift 2
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 1
            ;;
    esac
done

# Check that we are running as root (systemd service installation requires it).
if [[ $EUID -ne 0 ]]; then
    echo "This script must be run as root (use sudo)." >&2
    exit 1
fi

# Build the workspace if the daemon binary is not already present.
if [[ ! -x "$BIN_PATH" ]]; then
    echo "Building the workspace..."
    cargo build --workspace --release
    # Locate the built daemon binary and install it.
    DAEMON_BIN="$(find target/release -maxdepth 1 -type f -name daemon | head -n 1)"
    if [[ -z "$DAEMON_BIN" ]]; then
        echo "Could not locate the built daemon binary in target/release." >&2
        exit 1
    fi
    install -m 0755 "$DAEMON_BIN" "$BIN_PATH"
    echo "Installed daemon binary to $BIN_PATH."
fi

# Create the config directory and a default config file if it does not exist.
if [[ ! -f "$CONFIG_PATH" ]]; then
    mkdir -p "$(dirname "$CONFIG_PATH")"
    cat > "$CONFIG_PATH" <<EOF
{
  "endpoint": "0.0.0.0:9000",
  "pool_db_path": "/srv/pool/pool.db",
  "auth_db_path": "/srv/pool/auth.db",
  "beacon_port": 9001,
  "beacon_interval_seconds": 5
}
EOF
    echo "Created default config at $CONFIG_PATH (plaintext, no TLS)."
    echo "Edit this file to set your pool DB path and TLS settings before starting the service."
fi

# Create the systemd unit file.
cat > "/etc/systemd/system/${SERVICE_NAME}.service" <<EOF
[Unit]
Description=shoddy-raid daemon (gRPC server for an existing pool)
After=network.target

[Service]
Type=simple
ExecStart=${BIN_PATH} --config ${CONFIG_PATH}
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
echo "Created systemd unit at /etc/systemd/system/${SERVICE_NAME}.service."

# Reload systemd, enable the service at boot, and start it.
systemctl daemon-reload
systemctl enable "${SERVICE_NAME}.service"
systemctl start "${SERVICE_NAME}.service"

echo "Service ${SERVICE_NAME} enabled at startup and started."
echo "Check status with: systemctl status ${SERVICE_NAME}"