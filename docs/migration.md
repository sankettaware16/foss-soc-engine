# Migration and backup

How to move a running FOSS SOC Engine to a new server or take a configuration
snapshot before a destructive change. The backup is configuration only — no
parsed output or GeoIP databases.

## What is backed up

| File | Purpose |
|---|---|
| `config.yaml` | Kafka connection, workers, output paths, batch settings, Redis, GeoIP, timestamp validation |
| `rules/*.yaml` | All parser rule files (built-in and custom) |
| `database/internal_ips.yaml` | Internal IP-to-location map (if present) |
| `.soc-ui-auth.json` | Web UI credentials (if present) |
| `foss-soc.service` / `foss-soc-ui.service` | Systemd unit files (if installed) |

**Not backed up:** parsed output files, GeoIP `.mmdb` databases (re-downloaded
by `install.sh`), Python virtualenv, logs.

## Quick reference

```bash
# Back up:
cd /path/to/foss-soc-engine
./backup-config.sh

# Restore on a new server:
cd /opt
git clone https://github.com/sankettaware16/foss-soc-engine.git
cd foss-soc-engine
./install.sh --restore-from=/path/to/tlsoc-backup-*
```

## Shared backup with TLSOCDockerDeploy

Both backup scripts write to the same folder. Run the stack backup first, then
point the engine backup at the same folder:

```bash
# On the old server:
cd /opt/TLSOCDockerDeploy
sudo ./backup-config.sh /tmp/migration

cd /path/to/foss-soc-engine
./backup-config.sh /tmp/migration/tlsoc-backup-*

# One folder now contains both:
ls /tmp/migration/tlsoc-backup-*/
# docker-deploy/   foss-soc-engine/   metadata.json
```

## Back up

```bash
./backup-config.sh                   # -> ./backup/tlsoc-backup-<date>/
./backup-config.sh /path/to/dir      # custom location
./backup-config.sh --dry-run         # preview only
```

## Restore

### Option 1: Fresh install with backup

```bash
git clone https://github.com/sankettaware16/foss-soc-engine.git
cd foss-soc-engine
./install.sh --restore-from=/path/to/tlsoc-backup-20261221-120000
```

This restores `config.yaml`, rules, and the internal IP map, then installs
Python dependencies and GeoIP databases.

After restoring, review `config.yaml` — these settings may need updating:

- `kafka.bootstrap_servers` — the new Kafka address
- `paths.output_dir` — where parsed output goes
- `redis.host` — if using stateful rules (e.g. postfix)

### Option 2: Restore into an existing installation

```bash
./restore-config.sh /path/to/tlsoc-backup-20261221-120000
```

### Selective restore

```bash
./restore-config.sh /path/to/backup --only=rules
./restore-config.sh /path/to/backup --only=config,internal-map
```

Available components: `config`, `rules`, `internal-map`, `webui-auth`, `systemd`.

## Backup folder layout

Inside the shared backup folder:

```
tlsoc-backup-20261221-120000/
└── foss-soc-engine/
    ├── config.yaml
    ├── rules/
    │   ├── auth.yaml
    │   ├── dns.yaml
    │   ├── nginx.yaml
    │   └── ...
    ├── database/
    │   └── internal_ips.yaml
    ├── .soc-ui-auth.json
    └── systemd/
        ├── foss-soc.service
        └── foss-soc-ui.service
```
