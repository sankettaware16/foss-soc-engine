#!/usr/bin/env bash
# Restore foss-soc-engine configuration from a backup created by backup-config.sh.
#
# This restores config.yaml, rules, internal IP map, and Web UI auth. It does
# NOT reinstall dependencies or download GeoIP databases — run install.sh for
# that after restoring.
#
# Usage:
#   ./restore-config.sh /path/to/tlsoc-backup-<date>
#   ./restore-config.sh /path/to/tlsoc-backup-<date> --dry-run
#   ./restore-config.sh /path/to/tlsoc-backup-<date> --only rules,config
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

# ---- Flags ----
DRY_RUN=false
BACKUP_DIR=""
ONLY=""

for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=true ;;
    --only=*) ONLY="${arg#--only=}" ;;
    --help|-h)
      echo "Usage: ./restore-config.sh BACKUP_DIR [OPTIONS]"
      echo ""
      echo "Restore foss-soc-engine configuration from a backup."
      echo ""
      echo "Options:"
      echo "  --dry-run      Show what would be restored without doing it"
      echo "  --only=LIST    Restore only these components (comma-separated):"
      echo "                 config, rules, internal-map, webui-auth, systemd"
      echo "  --help         Show this help"
      echo ""
      echo "Examples:"
      echo "  ./restore-config.sh /opt/tlsoc-backup-20261221-120000"
      echo "  ./restore-config.sh /opt/tlsoc-backup-20261221-120000 --only rules"
      exit 0
      ;;
    *) [ -z "$BACKUP_DIR" ] && BACKUP_DIR="$arg" ;;
  esac
done

if [ -z "$BACKUP_DIR" ]; then
  echo "[!] Usage: ./restore-config.sh BACKUP_DIR [--dry-run]"
  exit 1
fi

# Allow pointing at the top-level backup dir or the engine subdirectory
ENGINE_BACKUP="$BACKUP_DIR/foss-soc-engine"
if [ ! -d "$ENGINE_BACKUP" ]; then
  if [ -f "$BACKUP_DIR/config.yaml" ]; then
    ENGINE_BACKUP="$BACKUP_DIR"
  else
    echo "[!] Engine backup not found in $BACKUP_DIR"
    echo "    Expected either $BACKUP_DIR/foss-soc-engine/ or $BACKUP_DIR/config.yaml"
    exit 1
  fi
fi

should_restore() {
  [ -z "$ONLY" ] && return 0
  echo ",$ONLY," | grep -q ",$1,"
}

echo "[+] FOSS SOC Engine Configuration Restore"
echo "    Backup:  $ENGINE_BACKUP"
echo "    Target:  $SCRIPT_DIR"
echo ""

# ---- Dry run ----
if [ "$DRY_RUN" = true ]; then
  echo "[dry-run] Would restore:"
  should_restore config && [ -f "$ENGINE_BACKUP/config.yaml" ] && echo "  - config.yaml"
  should_restore rules && [ -d "$ENGINE_BACKUP/rules" ] && echo "  - rules/ ($(ls "$ENGINE_BACKUP/rules/"*.yaml 2>/dev/null | wc -l) YAML files)"
  should_restore internal-map && [ -f "$ENGINE_BACKUP/database/internal_ips.yaml" ] && echo "  - database/internal_ips.yaml"
  should_restore webui-auth && [ -f "$ENGINE_BACKUP/.soc-ui-auth.json" ] && echo "  - .soc-ui-auth.json"
  should_restore systemd && [ -d "$ENGINE_BACKUP/systemd" ] && echo "  - systemd service files (requires sudo)"
  echo ""
  echo "[dry-run] No changes made."
  exit 0
fi

RESTORED=0

# ---- 1. config.yaml ----
if should_restore config && [ -f "$ENGINE_BACKUP/config.yaml" ]; then
  echo "[+] Restoring config.yaml"
  if [ -f config.yaml ]; then
    cp config.yaml "config.yaml.pre-restore-$(date +%Y%m%d-%H%M%S)"
    echo "    Existing config.yaml backed up"
  fi
  cp "$ENGINE_BACKUP/config.yaml" config.yaml
  echo "    config.yaml restored"
  echo ""
  echo "    Review these settings — they may need updating for the new server:"
  echo "    - kafka.bootstrap_servers (Kafka address)"
  echo "    - paths.output_dir (output directory)"
  echo "    - redis.host (if using stateful rules)"
  echo ""
  RESTORED=$((RESTORED + 1))
fi

# ---- 2. Rules ----
if should_restore rules && [ -d "$ENGINE_BACKUP/rules" ]; then
  rule_count=$(ls "$ENGINE_BACKUP/rules/"*.yaml 2>/dev/null | wc -l)
  echo "[+] Restoring $rule_count rule files"

  # Back up existing rules that differ
  for f in "$ENGINE_BACKUP/rules/"*.yaml; do
    [ -f "$f" ] || continue
    base=$(basename "$f")
    if [ -f "rules/$base" ]; then
      if ! diff -q "$f" "rules/$base" >/dev/null 2>&1; then
        echo "    Overwriting rules/$base (differs from backup)"
      fi
    else
      echo "    Adding new rule: $base"
    fi
    cp "$f" "rules/$base"
  done
  echo "    Rules restored"
  RESTORED=$((RESTORED + 1))
fi

# ---- 3. Internal IP map ----
if should_restore internal-map && [ -f "$ENGINE_BACKUP/database/internal_ips.yaml" ]; then
  echo "[+] Restoring internal IP map"
  mkdir -p database
  cp "$ENGINE_BACKUP/database/internal_ips.yaml" database/
  echo "    database/internal_ips.yaml"
  RESTORED=$((RESTORED + 1))
fi

# ---- 4. Web UI auth ----
if should_restore webui-auth && [ -f "$ENGINE_BACKUP/.soc-ui-auth.json" ]; then
  echo "[+] Restoring Web UI auth config"
  cp "$ENGINE_BACKUP/.soc-ui-auth.json" .
  echo "    .soc-ui-auth.json"
  RESTORED=$((RESTORED + 1))
fi

# ---- 5. Systemd service files ----
if should_restore systemd && [ -d "$ENGINE_BACKUP/systemd" ]; then
  if [ "$EUID" -eq 0 ]; then
    echo "[+] Restoring systemd service files"
    for f in "$ENGINE_BACKUP/systemd/"*.service; do
      [ -f "$f" ] || continue
      base=$(basename "$f")
      cp "$f" "/etc/systemd/system/$base"
      echo "    $base"
    done
    systemctl daemon-reload
    echo "    systemd reloaded"
    RESTORED=$((RESTORED + 1))
  else
    echo "[!] Skipping systemd files (requires root). Re-run with sudo to install them"
  fi
fi

echo ""
echo "======================================"
echo " Engine restore complete ($RESTORED components)"
echo ""
echo " Next steps:"
echo "   1. Review config.yaml (Kafka address, output paths, workers)"
echo "   2. Run ./install.sh to install dependencies and GeoIP databases"
echo "   3. Start the engine: sudo systemctl start foss-soc"
echo "      Or manually: python3 main.py"
echo "======================================"
