#!/usr/bin/env bash
# Back up foss-soc-engine configuration into a portable folder.
#
# What it backs up:
#   - config.yaml (Kafka, workers, paths, Redis, GeoIP, all tunables)
#   - rules/ directory (all YAML rule files)
#   - database/internal_ips.yaml (internal IP map, if present)
#   - program_mapping from config.yaml (if customized)
#   - webui auth config (.soc-ui-auth.json, if present)
#   - systemd service file (if installed)
#
# What it does NOT back up:
#   - Parsed output files (output_dir)
#   - GeoIP databases (re-downloaded on install)
#   - Python virtualenv / dependencies
#   - Logs
#
# Usage:
#   ./backup-config.sh                           # -> ./backup/tlsoc-backup-<date>/
#   ./backup-config.sh /path/to/tlsoc-backup-*   # add to an existing shared backup
#   ./backup-config.sh --dry-run                  # show what would be collected
#
# Shared backup: when you point this at a folder created by TLSOCDockerDeploy's
# backup-config.sh, the engine config is added under foss-soc-engine/ inside
# that same folder. One folder, both components.
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

# ---- Flags ----
DRY_RUN=false
BACKUP_ROOT=""

for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=true ;;
    --help|-h)
      echo "Usage: ./backup-config.sh [BACKUP_DIR] [--dry-run]"
      echo ""
      echo "Back up foss-soc-engine configuration into a portable folder."
      echo "Default output: ./backup/tlsoc-backup-<date>/"
      echo ""
      echo "Pass the same BACKUP_DIR used by TLSOCDockerDeploy's backup-config.sh"
      echo "to combine both components in one folder."
      echo ""
      echo "Options:"
      echo "  BACKUP_DIR  Parent directory (or existing backup folder) for output"
      echo "  --dry-run   Show what would be backed up without doing it"
      echo "  --help      Show this help"
      exit 0
      ;;
    *) BACKUP_ROOT="$arg" ;;
  esac
done

# ---- Detect config location ----
CONFIG_FILE=""
for candidate in "$SCRIPT_DIR/config.yaml" /etc/foss-soc-engine/config.yaml; do
  if [ -f "$candidate" ]; then
    CONFIG_FILE="$candidate"
    break
  fi
done

if [ -z "$CONFIG_FILE" ]; then
  echo "[!] config.yaml not found in $SCRIPT_DIR or /etc/foss-soc-engine/"
  exit 1
fi

CONFIG_DIR="$(dirname "$CONFIG_FILE")"

# ---- Determine backup directory ----
DATESTAMP=$(date +%Y%m%d-%H%M%S)
if [ -z "$BACKUP_ROOT" ]; then
  BACKUP_ROOT="$SCRIPT_DIR/backup"
  BACKUP_DIR="$BACKUP_ROOT/tlsoc-backup-$DATESTAMP"
elif [ -f "$BACKUP_ROOT/metadata.json" ]; then
  # Pointing at an existing shared backup folder
  BACKUP_DIR="$BACKUP_ROOT"
else
  BACKUP_DIR="$BACKUP_ROOT/tlsoc-backup-$DATESTAMP"
fi

ENGINE_BACKUP="$BACKUP_DIR/foss-soc-engine"

echo "[+] FOSS SOC Engine Configuration Backup"
echo "    Config:  $CONFIG_FILE"
echo "    Output:  $ENGINE_BACKUP"
echo ""

# ---- Dry run ----
if [ "$DRY_RUN" = true ]; then
  echo "[dry-run] Would collect:"
  echo "  - config.yaml"
  [ -d "$CONFIG_DIR/rules" ] && echo "  - rules/ ($(ls "$CONFIG_DIR/rules/"*.yaml 2>/dev/null | wc -l) YAML files)"
  [ -f "$CONFIG_DIR/database/internal_ips.yaml" ] && echo "  - database/internal_ips.yaml (internal IP map)"
  [ -f "$CONFIG_DIR/.soc-ui-auth.json" ] && echo "  - .soc-ui-auth.json (web UI auth)"
  [ -f /etc/systemd/system/foss-soc.service ] && echo "  - foss-soc.service (systemd unit)"
  [ -f /etc/systemd/system/foss-soc-ui.service ] && echo "  - foss-soc-ui.service (systemd unit)"
  echo ""
  echo "[dry-run] No files created."
  exit 0
fi

# ---- Create backup structure ----
mkdir -p "$ENGINE_BACKUP/rules"

# ---- 1. config.yaml ----
echo "[+] Backing up config.yaml"
cp "$CONFIG_FILE" "$ENGINE_BACKUP/config.yaml"
echo "    $CONFIG_FILE"

# ---- 2. Rules ----
RULES_DIR="$CONFIG_DIR/rules"
if [ -d "$RULES_DIR" ]; then
  rule_count=0
  for f in "$RULES_DIR"/*.yaml; do
    [ -f "$f" ] || continue
    cp "$f" "$ENGINE_BACKUP/rules/"
    rule_count=$((rule_count + 1))
  done
  echo "[+] Backed up $rule_count rule files"
else
  echo "    [!] rules/ directory not found at $RULES_DIR"
fi

# ---- 3. Internal IP map ----
if [ -f "$CONFIG_DIR/database/internal_ips.yaml" ]; then
  mkdir -p "$ENGINE_BACKUP/database"
  cp "$CONFIG_DIR/database/internal_ips.yaml" "$ENGINE_BACKUP/database/"
  echo "[+] Backed up internal IP map"
fi

# ---- 4. Web UI auth ----
if [ -f "$CONFIG_DIR/.soc-ui-auth.json" ]; then
  cp "$CONFIG_DIR/.soc-ui-auth.json" "$ENGINE_BACKUP/"
  echo "[+] Backed up Web UI auth config"
fi

# ---- 5. Systemd service files ----
for svc in foss-soc foss-soc-ui; do
  if [ -f "/etc/systemd/system/${svc}.service" ]; then
    mkdir -p "$ENGINE_BACKUP/systemd"
    cp "/etc/systemd/system/${svc}.service" "$ENGINE_BACKUP/systemd/"
    echo "[+] Backed up ${svc}.service"
  fi
done

# ---- 6. Update shared metadata if present ----
if [ -f "$BACKUP_DIR/metadata.json" ]; then
  python3 -c "
import json, sys
path = sys.argv[1]
with open(path) as f:
    d = json.load(f)
d['components']['foss_soc_engine'] = True
with open(path, 'w') as f:
    json.dump(d, f, indent=2)
" "$BACKUP_DIR/metadata.json" 2>/dev/null || true
fi

echo ""
echo "======================================"
echo " Engine backup complete"
echo " Location: $ENGINE_BACKUP"
echo ""
du -sh "$ENGINE_BACKUP" 2>/dev/null | awk '{print " Size:     "$1}'
echo ""
echo " To restore on a new server:"
echo "   cd /path/to/foss-soc-engine"
echo "   ./restore-config.sh $BACKUP_DIR"
echo "======================================"
