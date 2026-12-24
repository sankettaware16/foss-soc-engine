# Changelog

All notable changes to TLSOC Engine are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this repository adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- **OPNsense filterlog parser** (`rules/filterlog.yaml`, source `filterlog`):
  the packet filter's CSV log, one line per packet a logging rule matched.
  IPv4 TCP, UDP and other protocols (ICMP, IGMP) each have a pattern per
  direction, so the interface lands in `observer.ingress` or
  `observer.egress` and `network.direction` is `ingress` or `egress`; the
  action (`pass`/`block`), rule number and rule id, IPs, ports and protocol
  are mapped, and IP and TCP details go under `labels.*`. A generic pattern
  keeps any other layout (for example IPv6) with its rule, interface, action
  and direction, and syslog-ng's "Last message ... repeated N times" note is
  parsed with its count. The CSV carries no time, so the rule reads the event
  time the log server writes in front of it, and skips a duplicated
  `<host> filterlog[<pid>]` header if one slips through. Tested against
  50,000 lines of real lab traffic: all parsed, and a field-by-field check
  against the raw CSV found no differences.

- **Dovecot parser** (`rules/dovecot.yaml`, source `dovecot`): IMAP/POP3
  mailbox logins (success and failure, Dovecot 2.3 and 2.4 wording, 2.4
  failure codes in `event.code`), password checks by the auth process
  (passwd-file, SQL, LDAP, PAM), logouts with byte counts, scanner probes that
  never authenticate, LMTP mail delivery, and server events; a last-resort
  pattern keeps any other Dovecot line instead of dead-lettering it. Login
  fields are read order-independently, since sites can reorder
  `login_log_format_elements`. Dovecot logs into `mail.log`, which onboarding
  ships as source `postfix`, so `rules/postfix.yaml` now hands the lines it
  does not parse to this rule (`fallback: ["dovecot"]`); `test_sources.py`
  checks the chain. Tested against 156 public sample lines (fail2ban, Wazuh,
  CrowdSec test suites, plus lines generated from a real Dovecot 2.3.21): all
  Dovecot lines parsed.

- **AWS CloudTrail parser** (`rules/aws_cloudtrail.yaml`, source
  `aws_cloudtrail`, alias `cloudtrail`): one CloudTrail record per line (split
  the S3 `{"Records":[...]}` array in the shipper). Maps the API call, region,
  account, caller identity (IAM user, assumed role, root), source address (IP
  or AWS service name, via `source.address`), errors, console sign-in result
  and MFA, and the request keys detections pivot on (target user, role ARN,
  policy ARN, bucket, trail name). Tested against 43,141 records from Splunk's
  public attack_data CloudTrail datasets: all parsed, no field type conflicts.
  Also picks out the fields three common cloud detections need: security group
  rules (protocol, ports, IPv4/IPv6 CIDRs, so "SSH/RDP open to `0.0.0.0/0`"
  is a field query), snapshot and AMI sharing (`shared_with`: account IDs, or
  `all` = made public) and the launched instance type; sets `event.dataset:
  aws.cloudtrail`.
- **Sources connect by name — one topic per source.** Every log source has one
  name used end to end: rsyslog tag (`meta.source_program`), Kafka topic
  `tlsoc.logs.<source>`, the rule that declares `source: <source>`, output file
  `<source>.json` and index `fosstlsoc-logs-<source>-*`. Rules now declare
  `source:`, optional `aliases:` (other tags for the same source) and
  `fallback:` (rules tried next, e.g. nginx → `apache_access` for plain access
  lines); all 15 shipped rules declare theirs (`auth`, `nginx`, `apache`,
  `squid`, `dns`, `postfix`, `radius`, `sso`, `policyd_spf`, `suricata`,
  `modsec`, `fim`, `nessus`, `openvas`, `roundcube`). The default
  `kafka.input_topic` is `^tlsoc\.logs\..+$` and `program_mapping` ships empty:
  onboarding a server or adding a rule needs no config edit.
- Topic routing: on a `tlsoc.logs.<source>` topic a plain line (no `{meta, raw}`
  envelope, including JSON logs) or an envelope whose tag no rule knows is parsed
  as that source, so any shipper can send straight to the topic.
- `kafka.topic_refresh_sec` (default 30): a new source's topic is picked up
  within this time (the client default was 5 minutes).
- `kafka.new_source_backfill` (default 100000): a `tlsoc.logs.*` topic this
  consumer group has never read is read from its first message when it holds at most this many
  messages, so the first lines of a newly onboarded source are not skipped under
  `auto_offset_reset: latest`; bigger never-read topics are not replayed.
- `sources.py`: one row per source — topic, partitions, arrival rate, lag,
  parser chain, last output, dead letters and a status (OK, WAITING, NO PARSER,
  BEHIND, DLQ, IDLE).
- `test_sources.py` (in CI) and a `test_config.py` / `preflight.py` / Web UI
  check that source names are valid and owned by one rule.
- Web UI **Sources** page: the `sources.py` table live in the browser (refreshes
  every 10 s), with which worker owns which partitions; the Dashboard shows the
  sources as status chips and the Monitor's worker table their partitions.
  Each worker now writes its current Kafka partitions (`assignment`) into its
  stats file; `sources.py` gained a `WORKERS` column and a reusable `collect()`.
- **Contributor pipeline.** `test_all.py` runs every check CI runs with one
  command and prints the usual fix for each failure. New checks in it and in CI:
  `test_samples.py` (every rule has a golden sample, every sample folder has a
  rule, samples hold no real-looking public IPs, MACs or e-mail addresses —
  harmless values go in the sample's `allow.txt`), `generate_template.py
  --check` (the committed index template matches the rules), `test_webui.py`
  (Web UI login, pages and rule tester), and the previously unrun
  `test_skew.py` and `test_internal_map.py`.
- CI: Python 3.10 / 3.12 / 3.13, read-only token, superseded runs cancelled,
  pip cache, results table on the run page, `ruff` lint job for syntax errors
  and undefined names.
- Release workflow: a `vX.Y.Z` tag re-runs all checks and publishes a GitHub
  release with its `CHANGELOG.md` section, source and rules-only archives, the
  index template and `SHA256SUMS`.
- Dependabot (monthly, grouped), CODEOWNERS, a "Parser request" issue form, a
  PR template with a parser checklist, `rules/README.md`, and a step-by-step
  CONTRIBUTING.md for adding and updating parsers, fixing failed checks,
  changing the pipeline, reviewing and releasing.

### Changed

- `replicate.py` understands per-source topics (`dynaTopic`) and inputs bound to
  a ruleset, resolves tags through the rules' source names, and reports a
  source without a parser as a warning (its lines are kept in the DLQ) instead
  of failing the run.
- The Web UI tester accepts source names (`auth`, `mail`, ...).
- **Upgrading:** nothing changes for an existing `config.yaml`: a shared topic
  plus `program_mapping` routes exactly as before (verified: identical events on
  the same input). To move to per-source topics see docs/upgrading.md §8.

### Fixed

- **A stray non-UTF-8 byte no longer drops the whole line.** A scanner that put
  a raw `0xFF` byte in its Referer made the Kafka envelope invalid UTF-8; orjson
  rejected it and the line went to the DLQ as `no_match` (6,641 nginx NAXSI
  lines in two bursts on one site). The envelope is now re-read with the bad
  byte as U+FFFD. DLQ records keep such bytes as U+FFFD too (they were silently
  dropped, so the DLQ copy parsed fine when replayed and hid the cause).
- Stateful transactions whose `source.ip` became a list no longer crash GeoIP
  enrichment (`unhashable type: 'list'`) and lose the transaction.
- nginx: vhost access lines cut by rsyslog's 8k message limit parse up to the
  cut and are tagged `truncated`; a `remote_user` followed by two spaces parses.
- squid: made-up HTTP methods (malware beacons send `TZf`, `lsId`, ...) and the
  `:::0` client of a NONE/417 reply parse; empty lines are tagged
  `empty_message` instead of going to the DLQ (same for dnsdist and radiusd).
- sso: `"type":"system"` lifecycle lines, `user_settings_connected_revoke=<app>`
  (logged without a `code`) and rsyslog `message repeated N times` wrappers
  parse.
- **Squid parser** now extracts request URL paths into `url.path` alongside
  `url.original`.
- **FIM parser (`rules/fim.yaml`) reads the current watcher output.** Events
  now carry the watcher's own time (`@timestamp`, was ingest time), the host
  the file changed on (`host.name`) and `rule.name`; a removed file no longer
  gets empty `file.owner` / `file.uid` / `file.mode`; `event.type` follows the
  action (`creation` for ADDED/created, `deletion` for REMOVED/deleted,
  `change` otherwise; was always `change`); `file.uid` is always a string.
  Key order does not matter; older-format lines still parse. Source name
  `fim`, topic and index are unchanged.
- Golden samples `nginx_access`, `radius` and `squid_proxy_access` used
  real-looking public IPs, host names and MAC addresses; replaced with
  documentation values (only those values changed in `expected.ndjson`).
- Web UI Monitor counted the supervisor process as a worker (`Workers 4/3`
  with three workers).
- Sources page and `sources.py` list only sources that have a topic or data.
  Parsers whose source never sent a line (no topic, since topics are created by
  a source's first line) are summed up in one line; `--all` / **parsers without
  data** lists them as rows. With many parsers the table stays the size of the
  sources a site really has.
- Web UI Sources page showed only dashes (`0` Kafka topics) when the UI ran in
  its own virtual env: `webui/requirements-ui.txt` did not include
  `kafka-python-ng`. It does now, the launchers top up an existing env, the
  error says how to fix it, and without Kafka the page still shows the topics
  and partitions each running worker reports.
- **Index template did not apply to the TLSOC stack's indices.** The template
  matched only `soc-*`, but the stack's Logstash pipeline writes
  `fosstlsoc-logs-<service>-YYYY.MM.dd`, so those indices fell back to dynamic
  mapping (for example `source.ip` as `text`, which breaks CIDR searches). It
  now matches `fosstlsoc-logs-*` as well as `soc-*`.
- The template generator ignored mappings that fan one value out to several
  fields (`host: ["host.name", "observer.hostname"]`) and did not declare the
  envelope keys the engine copies into `observer.*`. It now declares
  `observer.{org,dept,env,server,source_host,hostname}`; every field the
  shipped rules emit (226) is typed by the template. **Upgrading:** re-load the
  template (`PUT _index_template/foss-soc`); it applies to newly created
  indices, so existing indices keep their current mapping.
- **Strings now also get a `.keyword` sub-field.** The template previously mapped
  strings as keyword-only, so field references such as `user_agent.original.keyword`
  (used by the TLSOC reporting framework, dashboards and saved searches) did not
  exist on indices created under it. Every string field is now a `keyword` with a
  `.keyword` sub-field, so both spellings work; verified with the reporting
  framework's `check-fields` (57/57 field mappings OK).

### Changed

- Joined the unified TLSOC ecosystem: standardized README, branding, and
  cross-repository links. The project is now presented as **TLSOC Engine**
  (historically *FOSS SOC Engine*); service names (`foss-soc`, `foss-soc-ui`)
  are unchanged for compatibility with existing deployments.
- Documentation reorganized into `docs/`: `WRITING_RULES.md` →
  `docs/writing-rules.md`, `WEB_UI_GUIDE.md` → `docs/web-ui-guide.md`,
  `UPGRADING.md` → `docs/upgrading.md`, plus new installation, configuration,
  architecture, deployment, and development guides.

### Added

- **SSO parser** (`rules/sso.yaml`): single sign-on web app (`ssoN`) and its
  LDAP bind proxy (`ldap-proxyN`), whose syslog lines carry a JSON body.
  Classifies every observed `code` — LDAP proxy attempt/success/failure,
  password/2FA/U2F/device/token logins and their failures, OAuth/SAML grants
  to client apps, logouts, session switches, 2FA settings changes and user
  notifications — with a catch-all so unknown codes still parse. JSON keys
  are read order-independently (new keys never dead-letter); the two
  high-volume LDAP proxy codes take a cheap single-pass fast path. Maps to
  `user.name`, `source.address` (IPv4-mapped `::ffff:` prefix stripped),
  `user_agent.original`, `event.reason`, `error.message`; SSO specifics
  (client id, session, tracking ids) to a custom `sso.*` namespace.
- **policyd-spf parser** (`rules/policyd_spf.yaml`): pypolicyd-spf on mail
  relays — SPF verdicts per identity (Pass / Fail+Softfail / other with
  `event.outcome`), prepended `Received-SPF` headers, whitelist skips, `550`
  rejects (reason + the openspf URL's scope/sender/client/recipient), pyspf
  debug lines, and a catch-all. Maps sender/recipient to
  `email.from.address` / `email.to.address`, SPF specifics to `spf.*`.
- Index template regenerated (`elasticsearch/soc-index-template.json`) to
  cover the dnsdist, nginx, radius, sso and policyd-spf fields.

### Fixed

- **postfix: one-line events lost to earlier patterns.** Lines without a
  queue id stop at the first matching pattern, which caused:
  `NOQUEUE: reject` lines claimed by the sender pattern (no `smtp_reject`,
  no client IP/reason/recipient); every `disconnect from` counted as
  `smtp_connect`; prefixed `warning:` lines swallowed by the host extractor.
  Rejects now come first and accept `from=<>` bounces, IPv6 clients,
  non-RCPT stages and RBL reasons containing `;`. New `tls_error`
  (SSL_accept) and `rate_limit_exceeded` (anvil) events. Every one-line
  event now carries the relay's `host.name`.
- **FreeRADIUS parser** (`rules/radius.yaml`): covers the full observed
  event taxonomy of a `radiusd` log — `Login OK` / `Login incorrect` (with
  the parenthesised failure reason, including reasons that themselves contain
  parentheses), proxy / home-server failures, home-server alive/zombie
  transitions, status-check replies and timeouts, eduroam F-TICKS accounting
  records, EAP/TLS subsystem messages, and a last-resort daemon catch-all so
  nothing dead-letters. Authentication maps to `user.name` /
  `source.address` / `destination.*`, RADIUS specifics to a custom `radius.*`
  namespace. Ships a golden corpus and a `radiusd: "radius"` mapping example.
- **dnsdist parser** (`rules/dns.yaml`): PowerDNS dnsdist verbose query/answer
  lines (root-zone names, bracketed IPv6 clients), rsyslog
  "message repeated" wrappers, security-advisory notices, and a daemon-message
  catch-all so dnsdist's own lines stay out of the DLQ. Ships with a golden
  corpus and a `dns: "dnsdist"` program-mapping example.
- **nginx rule, production-hardened from live DLQ analysis**: vhost-first
  syslog access format (plus authenticated, malformed-request and
  rsyslog-repeated variants, absolute-form request split into
  `nginx.absolute_uri.*`), SSL-handshake aborts ("while SSL handshaking"),
  upstream `connect()` failures with any errno (plain and repeated),
  `limit_req`/`limit_conn` events, NAXSI WAF blocks, and a last-resort
  error-log catch-all (`event.action: nginx_error_unclassified`). All
  request-carrying error patterns now accept IPv6 clients and tolerate
  nginx's 2048-byte error-log truncation (tail fields become optional).
- **squid rule**: the syslog `[pid]` suffix is now optional in every pattern,
  so proxies whose tag logs as `(squid-1):` without a pid parse instead of
  dead-lettering; plus a last-resort `http_request_fallback` for proxied HTTP
  lines with any hierarchy tag or unusual destination token (IPv6 literals,
  `-`, underscored hosts → `destination.address`, engine-classified).

- **Internal IP map enrichment** — GeoIP for your own address space. A plain
  YAML file (`database/internal_ips.yaml` beside the GeoIP databases, or a
  directory of files; config block `internal_map:`) declares which
  subnet/range/IP is which building, room, lab or owner, and matching
  `source.ip`/`destination.ip` values are enriched with those fields
  (`geo.name` + custom `site.*`). Range syntax: CIDR, `a.b.c.d-a.b.c.d`,
  short `a.b.c.d-N`, single IPs, lists; overlapping ranges layer with
  most-specific-wins, resolved once at load into binary-searchable segments
  with an LRU in front (<1 % throughput cost at 5,000 entries; one boolean
  when disabled). Hot-reloads on edit with registry-style fail-safe; the map
  file is `.gitignore`d (site-local data, never published); validated by
  `test_config.py`/`preflight.py` (ranges + the ECS field gate); new
  regression suite `test_internal_map.py`. Worked example in
  `examples/internal_ips.example.yaml`.
- **Web UI "IP Map" tab** — a visual editor for the internal IP map: add /
  edit / duplicate / delete entries through a form (range → name → fields),
  per-field live ECS checking, file-wide defaults editor, entry filter,
  instant range validation, one-click test lookups ("Try an IP"), and a Raw
  YAML mode for power users. Saves hot-reload into the running engine.
- Community health files: contributing guide, security policy, code of conduct,
  issue templates, and a pull request template.
- Component roadmap (`docs/roadmap.md`).
- **Monitor: per-source DLQ folders.** "Recent errors / DLQ" now groups
  dead-letters into one collapsible folder per source program (`squid`,
  `nginx`, `postfix`, … — new sources appear automatically), each with its
  own recent tail, a failure-reason breakdown, on-disk size, and
  newest-failure timestamp (UTC-labeled), ordered freshest-trouble-first —
  so a storming source can no longer bury the few lines from another source
  an analyst is hunting. Expand/collapse choices survive "Load latest".
  The `/api/monitor/dlq` endpoint behind it was hardened: bounded tail
  reads (256 KiB per file, never whole files, so a 200 MB DLQ no longer
  spikes the UI's RAM), rotated `.json.1` files are included (a source that
  stormed and then went quiet stays visible), `raw`/`error` ship as
  previews (400/80 chars; the full line stays on disk), and a hostile flood
  of forged program names is capped (400 files / 50 sources per request,
  with the leftovers counted in the response and shown in the UI). The old
  flat `entries` key is still returned for existing consumers.

### Fixed

- **Elasticsearch index template now maps the `destination.*` enrichment
  side** (`destination.geo.*` incl. `geo_point` location, `destination.as.*`,
  and `geo.name` on both sides). Previously only `source.*` was declared, so
  `destination.geo.location` fell to dynamic mapping (object of floats) and
  could never be used as a Kibana Maps layer for outbound/proxy traffic
  (squid, modsec, openvas, suricata). Regenerating also picked up
  `network.bytes` and `squid.forwarded_for`, which were missing from the
  checked-in template. Existing indices keep the old mapping (field types
  cannot change in place) — new indices are correct once the updated template
  is loaded; reindex only if Maps on historical data are needed.
  ([#8](https://github.com/sankettaware16/foss-soc-engine/pull/8), thanks
  @HelixY2J)
