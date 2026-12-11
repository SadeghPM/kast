#!/bin/bash
set -euo pipefail

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

die() {
  echo -e "${RED}Error: $*${NC}" >&2
  exit 1
}

UPDATE_MODE=0
for arg in "$@"; do
  case "${arg}" in
    -u|--update) UPDATE_MODE=1 ;;
    *) die "Unknown option: ${arg}" ;;
  esac
done

echo -e "${GREEN}Starting Kast Installation...${NC}"

# 1. Check for root
if [ "${EUID:-$(id -u)}" -ne 0 ]; then
  die "Please run as root (use sudo)"
fi

if [ -t 0 ]; then
  PROMPT_FD=0
elif { exec 3</dev/tty; } 2>/dev/null; then
  PROMPT_FD=3
elif [ "${UPDATE_MODE}" -eq 1 ] && { [ -f "/opt/kast/config/config.yaml" ] || [ -f "/opt/kast/config.yaml" ]; }; then
  PROMPT_FD=""
else
  die "This installer requires an interactive terminal."
fi

# 2. Determine OS and Architecture
OS="$(uname -s)"
if [ "${OS}" != "Linux" ]; then
  die "This installer supports Linux only. Build from source for other platforms."
fi

ARCH="$(uname -m)"
case "${ARCH}" in
  x86_64|amd64) ARCH="x86_64" ;;
  aarch64|arm64) ARCH="arm64" ;;
  *)
    die "Prebuilt releases are currently available for Linux x86_64 and arm64 only. Build from source for ${ARCH}."
    ;;
esac

REPO="SadeghPM/kast"
INSTALL_DIR="/opt/kast"
USER="kast"
GROUP="kast"
SERVICE_NAME="kast"
CONFIG_DIR="${INSTALL_DIR}/config"
CONFIG_FILE="${CONFIG_DIR}/config.yaml"
UNIT_FILE="/etc/systemd/system/${SERVICE_NAME}.service"

# Keep the existing service running while preparing the replacement.
command -v systemctl >/dev/null 2>&1 || die "systemd is required to install the service."
SERVICE_WAS_ACTIVE=0
if systemctl is-active --quiet "${SERVICE_NAME}.service" 2>/dev/null; then
  SERVICE_WAS_ACTIVE=1
fi

# 4. Create user and group
if ! getent group "${GROUP}" >/dev/null 2>&1; then
  groupadd --system "${GROUP}"
fi
if ! getent passwd "${USER}" >/dev/null 2>&1; then
  useradd --system --gid "${GROUP}" --no-create-home --shell /bin/false "${USER}"
fi

# 5. Create directories
install -d -o root -g root -m 0755 "${INSTALL_DIR}"
install -d -o "${USER}" -g "${GROUP}" -m 0750 "${CONFIG_DIR}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

# 6. Download, verify and extract
echo -e "${YELLOW}Fetching latest release info...${NC}"
RELEASES_JSON="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" || true)"
LATEST_RELEASE_URL="$(printf '%s' "${RELEASES_JSON}" | grep -o "https://[^\"]*${OS}_${ARCH}\\.tar\\.gz" | head -n 1 || true)"

if [ -n "${LATEST_RELEASE_URL}" ]; then
  command -v sha256sum >/dev/null 2>&1 || die "sha256sum is required to verify release checksums."
  ASSET_NAME="${LATEST_RELEASE_URL##*/}"
  CHECKSUMS_URL="${LATEST_RELEASE_URL%/*}/checksums.txt"

  echo -e "${GREEN}Downloading from ${LATEST_RELEASE_URL}...${NC}"
  curl -fL "${LATEST_RELEASE_URL}" -o "${TMP_DIR}/${ASSET_NAME}" || die "Failed to download the release archive."
  echo -e "${YELLOW}Verifying SHA-256 checksum...${NC}"
  curl -fL "${CHECKSUMS_URL}" -o "${TMP_DIR}/checksums.txt" || die "Failed to download checksums.txt."

  EXPECTED_LINE="$(awk -v name="${ASSET_NAME}" 'NF >= 2 && ($2 == name || $NF == name) { print; exit }' "${TMP_DIR}/checksums.txt")"
  [ -n "${EXPECTED_LINE}" ] || die "checksums.txt has no entry for ${ASSET_NAME}."
  ( cd "${TMP_DIR}" && printf '%s\n' "${EXPECTED_LINE}" | sha256sum -c - ) || die "Checksum verification failed. Refusing to install."

  tar -xzf "${TMP_DIR}/${ASSET_NAME}" -C "${TMP_DIR}" kast
else
  echo -e "${YELLOW}No release archive found; looking for a locally built binary...${NC}"
  if [ -f "./kast" ]; then
    install -m 0755 "./kast" "${TMP_DIR}/kast"
  else
    die "kast binary not found. Compile it first with 'go build .'."
  fi
fi

chmod +x "${TMP_DIR}/kast"

# 7. Generate YAML config
echo ""
echo -e "${GREEN}--- Configuration ---${NC}"

EXISTING_CONFIG="${CONFIG_FILE}"
if [ ! -f "${EXISTING_CONFIG}" ] && [ -f "${INSTALL_DIR}/config.yaml" ]; then
  EXISTING_CONFIG="${INSTALL_DIR}/config.yaml"
fi

read_yaml_port() {
  local key=$1 default=$2 path=$3 val
  if [ ! -f "${path}" ]; then
    printf '%s' "${default}"
    return
  fi
  val="$(awk -F': *' -v k="${key}" '$1 ~ "^" k "$" {
    v = $2
    sub(/[[:space:]]*#.*/, "", v)
    gsub(/^[[:space:]]+|[[:space:]]+$/, "", v)
    gsub(/^[\"\x27]|[\"\x27]$/, "", v)
    print v
    exit
  }' "${path}")"
  printf '%s' "${val:-${default}}"
}

WRITE_CONFIG=1
if [ -f "${EXISTING_CONFIG}" ]; then
  echo -e "${YELLOW}An existing config was found at ${EXISTING_CONFIG}.${NC}"
  if [ "${UPDATE_MODE}" -eq 1 ]; then
    WRITE_CONFIG=0
  else
    echo ""
    echo -e "${CYAN}${BOLD}[?] Overwrite it? A backup will be kept. [y/N]:${NC} "
    read -r -u "${PROMPT_FD}" OVERWRITE
    case "${OVERWRITE}" in
      y|Y) cp -p "${EXISTING_CONFIG}" "${EXISTING_CONFIG}.bak.$(date +%Y%m%d%H%M%S)" ;;
      *) WRITE_CONFIG=0 ;;
    esac
  fi
fi

if [ "${WRITE_CONFIG}" -eq 1 ]; then
  check_port() {
    local port=$1
    if command -v ss >/dev/null 2>&1; then
      if ss -tuln | awk '{print $5}' | grep -q -E ":${port}$"; then return 1; fi
    elif command -v netstat >/dev/null 2>&1; then
      if netstat -tuln | awk '{print $4}' | grep -q -E ":${port}$"; then return 1; fi
    else
      if (echo >"/dev/tcp/127.0.0.1/${port}") >/dev/null 2>&1; then return 1; fi
    fi
    return 0
  }

  read_port() {
    local label=$1 default=$2 previous=$3
    shift 3
    local input port
    while true; do
      echo "" >&2
      echo -e "${CYAN}${BOLD}[?] Enter port for ${label} [${default}]:${NC} " >&2
      read -r -u "${PROMPT_FD}" input
      port="${input:-${default}}"
      if ! [[ "${port}" =~ ^[0-9]{1,5}$ ]] || [ "${port}" -lt 1024 ] || [ "${port}" -gt 65535 ]; then
        echo -e "${RED}Enter a port between 1024 and 65535.${NC}" >&2
        continue
      fi
      port=$((10#${port}))
      if [[ " $* " == *" ${port} "* ]]; then
        echo -e "${RED}Select a different port for each listener.${NC}" >&2
        continue
      fi
      if { [ "${SERVICE_WAS_ACTIVE}" -ne 1 ] || [ "${port}" != "${previous}" ]; } && ! check_port "${port}"; then
        echo -e "${RED}Port ${port} is currently in use.${NC}" >&2
        continue
      fi
      printf '%s' "${port}"
      return
    done
  }

  PORT="$(read_port "Pusher" "6001" "$(read_yaml_port port 6001 "${EXISTING_CONFIG}")")"
  echo -e "${GREEN}Using port ${PORT}.${NC}"
  METRICS_PORT="$(read_port "Prometheus Metrics" "9601" "$(read_yaml_port metrics_port 9601 "${EXISTING_CONFIG}")" "${PORT}")"
  echo -e "${GREEN}Using metrics port ${METRICS_PORT}.${NC}"
  DASHBOARD_PORT="$(read_port "Dashboard" "5174" "$(read_yaml_port dashboard_port 5174 "${EXISTING_CONFIG}")" "${PORT}" "${METRICS_PORT}")"
  echo -e "${GREEN}Using dashboard port ${DASHBOARD_PORT}.${NC}"

  valid_host_url() {
    local url=$1
    local port_part
    if [[ "${url}" =~ ^https?://(\[[0-9A-Fa-f:]+\]|[A-Za-z0-9._-]+)(:([0-9]{1,5}))?$ ]]; then
      port_part="${BASH_REMATCH[3]:-}"
      if [ -n "${port_part}" ] && { [ "${port_part}" -lt 1 ] || [ "${port_part}" -gt 65535 ]; }; then
        return 1
      fi
      return 0
    fi
    return 1
  }

  echo ""
  echo -e "${CYAN}${BOLD}[?] Enter public Pusher URL for third-party apps [http://localhost:${PORT}]:${NC} "
  read -r -u "${PROMPT_FD}" INPUT_HOST
  HOST="${INPUT_HOST:-http://localhost:${PORT}}"
  HOST="${HOST%/}"
  while ! valid_host_url "${HOST}"; do
    echo -e "${RED}Enter a full http(s) URL with no path, e.g. https://pusher.example.com.${NC}" >&2
    echo -e "${CYAN}${BOLD}[?] Public Pusher URL:${NC} "
    read -r -u "${PROMPT_FD}" HOST
    HOST="${HOST%/}"
  done
  echo -e "${GREEN}Using public Pusher URL ${HOST}.${NC}"

  random_hex() {
    local bytes=$1
    if command -v openssl >/dev/null 2>&1; then
      openssl rand -hex "${bytes}"
    else
      od -An -N"${bytes}" -tx1 /dev/urandom | tr -d ' \n'
    fi
  }

  APP_ID="$(random_hex 3)"
  APP_KEY="$(random_hex 16)"
  APP_SECRET="$(random_hex 24)"
  ADMIN_TOKEN="$(random_hex 24)"

  cat <<YAMLEOF >"${TMP_DIR}/config.yaml"
port: "${PORT}"
metrics_port: "${METRICS_PORT}"
dashboard_port: "${DASHBOARD_PORT}"
host: "${HOST}"
admin_token: "${ADMIN_TOKEN}"
apps:
  - app_id: "${APP_ID}"
    app_key: "${APP_KEY}"
    app_secret: "${APP_SECRET}"
YAMLEOF
else
  cp "${EXISTING_CONFIG}" "${TMP_DIR}/config.yaml"
  echo -e "${GREEN}Keeping existing configuration from ${EXISTING_CONFIG}${NC}"
fi

# Validate with the staged binary before changing the running installation.
command -v runuser >/dev/null 2>&1 || die "runuser is required to validate the release."
chgrp "${GROUP}" "${TMP_DIR}" "${TMP_DIR}/config.yaml"
chmod 0750 "${TMP_DIR}"
chmod 0640 "${TMP_DIR}/config.yaml"
STAGED_HELP="$(runuser -u "${USER}" -- "${TMP_DIR}/kast" -help 2>&1)"
if [[ "${STAGED_HELP}" == *-check-config* ]]; then
  PORTS="$(runuser -u "${USER}" -- "${TMP_DIR}/kast" -check-config -config "${TMP_DIR}/config.yaml")" ||
    die "The staged Kast binary could not load the configuration."
  read -r APP_PORT APP_METRICS_PORT APP_DASHBOARD_PORT <<<"${PORTS}"
else
  APP_PORT="$(read_yaml_port "port" "6001" "${TMP_DIR}/config.yaml")"
  APP_METRICS_PORT="$(read_yaml_port "metrics_port" "9601" "${TMP_DIR}/config.yaml")"
  APP_DASHBOARD_PORT="$(read_yaml_port "dashboard_port" "5174" "${TMP_DIR}/config.yaml")"
fi

# 8. Create systemd service
SERVICE_FILE="${TMP_DIR}/kast.service"
cat <<SVC_EOF >"${SERVICE_FILE}"
[Unit]
Description=Kast Server
After=network.target

[Service]
Type=simple
User=${USER}
Group=${GROUP}
WorkingDirectory=${INSTALL_DIR}
ExecStart=${INSTALL_DIR}/kast -config ${CONFIG_FILE}
Restart=always
RestartSec=5
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
SVC_EOF

replace_file() {
  local source=$1 destination=$2 owner=$3 group=$4 mode=$5 staging
  staging="$(mktemp "${destination}.XXXXXX")" || return 1
  if ! install -o "${owner}" -g "${group}" -m "${mode}" "${source}" "${staging}" ||
    ! mv -fT "${staging}" "${destination}"; then
    rm -f "${staging}"
    return 1
  fi
}

restore_file() {
  local destination=$1 saved=$2 owner=$3 group=$4 mode=$5
  if [ -f "${saved}" ]; then
    replace_file "${saved}" "${destination}" "${owner}" "${group}" "${mode}"
  else
    rm -f "${destination}"
  fi
}

rollback() {
  local status=$?
  if [ "${status}" -ne 0 ]; then
    set +e
    echo -e "${YELLOW}Restoring the previous installation...${NC}" >&2
    systemctl stop "${SERVICE_NAME}.service"
    restore_file "${INSTALL_DIR}/kast" "${TMP_DIR}/previous-kast" root root 0755
    if [ "${CONFIG_REPLACED}" -eq 1 ]; then
      restore_file "${CONFIG_FILE}" "${TMP_DIR}/previous-config" "${USER}" "${GROUP}" 0600
    fi
    restore_file "${UNIT_FILE}" "${TMP_DIR}/previous-unit" root root 0644
    systemctl daemon-reload
    if [ "${SERVICE_WAS_ACTIVE}" -eq 1 ]; then
      systemctl start "${SERVICE_NAME}.service"
    fi
  fi
  rm -rf "${TMP_DIR}"
}

if [ -f "${INSTALL_DIR}/kast" ]; then cp "${INSTALL_DIR}/kast" "${TMP_DIR}/previous-kast"; fi
if [ -f "${CONFIG_FILE}" ]; then cp "${CONFIG_FILE}" "${TMP_DIR}/previous-config"; fi
if [ -f "${UNIT_FILE}" ]; then cp "${UNIT_FILE}" "${TMP_DIR}/previous-unit"; fi
CONFIG_REPLACED=0
trap rollback EXIT

replace_file "${TMP_DIR}/kast" "${INSTALL_DIR}/kast" root root 0755
if [ "${WRITE_CONFIG}" -eq 1 ] || [ "${EXISTING_CONFIG}" != "${CONFIG_FILE}" ]; then
  replace_file "${TMP_DIR}/config.yaml" "${CONFIG_FILE}" "${USER}" "${GROUP}" 0600
  CONFIG_REPLACED=1
fi
replace_file "${SERVICE_FILE}" "${UNIT_FILE}" root root 0644
systemctl daemon-reload
systemctl restart "${SERVICE_NAME}.service"

HEALTHY=0
for _ in {1..10}; do
  if systemctl is-active --quiet "${SERVICE_NAME}.service" &&
    curl --noproxy '*' -fsS --max-time 1 "http://127.0.0.1:${APP_PORT}/health" >/dev/null; then
    HEALTHY=1
    break
  fi
  sleep 1
done
[ "${HEALTHY}" -eq 1 ] || die "Service failed its health check. See journalctl -u ${SERVICE_NAME}."
systemctl enable "${SERVICE_NAME}.service"
trap 'rm -rf "${TMP_DIR}"' EXIT

open_firewall_ports() {
  # Only the Pusher endpoint is public. The dashboard is authenticated but
  # still administrative, and /metrics has no authentication at all, so both
  # must stay behind an SSH tunnel or a reverse proxy.
  if command -v ufw >/dev/null 2>&1 && ufw status 2>/dev/null | grep -q '^Status: active'; then
    echo -e "${YELLOW}Opening the Pusher port in ufw...${NC}"
    ufw allow "${APP_PORT}/tcp" >/dev/null
    echo -e "${GREEN}Opened port ${APP_PORT} in ufw.${NC}"
    return 0
  elif command -v firewall-cmd >/dev/null 2>&1 && firewall-cmd --state >/dev/null 2>&1; then
    echo -e "${YELLOW}Opening the Pusher port in firewalld...${NC}"
    firewall-cmd --permanent --add-port="${APP_PORT}/tcp" >/dev/null
    firewall-cmd --reload >/dev/null
    echo -e "${GREEN}Opened port ${APP_PORT} in firewalld.${NC}"
    return 0
  elif command -v iptables >/dev/null 2>&1; then
    echo -e "${YELLOW}Opening the Pusher port via iptables...${NC}"
    if ! iptables -C INPUT -p tcp --dport "${APP_PORT}" -j ACCEPT 2>/dev/null; then
      iptables -I INPUT -p tcp --dport "${APP_PORT}" -j ACCEPT
    fi
    if [ -d /etc/iptables ] && command -v iptables-save >/dev/null 2>&1; then
      iptables-save > /etc/iptables/rules.v4 2>/dev/null || true
    fi
    echo -e "${GREEN}Opened port ${APP_PORT} via iptables.${NC}"
    return 0
  fi
  return 1
}

if open_firewall_ports; then
  echo -e "${YELLOW}Dashboard (${APP_DASHBOARD_PORT}) and metrics (${APP_METRICS_PORT}) were not opened.${NC}"
  echo -e "${YELLOW}Reach the dashboard through an SSH tunnel or a reverse proxy; never expose metrics publicly.${NC}"
else
  echo -e "${YELLOW}No active firewall detected. Skipping port configuration.${NC}"
fi

echo -e "${GREEN}Installation complete.${NC}"
echo -e "Dashboard: http://localhost:${APP_DASHBOARD_PORT}/ (admin token is in ${CONFIG_FILE})"
