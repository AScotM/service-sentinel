# Service Sentinel 2.0.0

Read-only systemd service intelligence for Linux. GPLv3, standard library only.

## Build

Target deployment: Go 1.27 on Fedora and RHEL-compatible distributions. The module declares Go 1.23 as the minimum compatible language version; tested with Go 1.23.2.

```sh
go test ./...
go build -o service-sentinel .
./service-sentinel --dashboard --interval 5s
```

## Examples

```sh
./service-sentinel --units sshd,httpd,php-fpm --dashboard
./service-sentinel --all --dependencies --workers 8
./service-sentinel --interval 5s --count 10 --format jsonl
./service-sentinel --state-file baseline.json --changes-only
./service-sentinel --user --dashboard
./service-sentinel --failed-only --fail-on-critical
```

Use `--help` for all options. Table, JSON, JSONL and CSV remain supported. CPU percentages are relative to one logical CPU and can exceed 100%. The first sample has no CPU delta. JSON retains numeric fields for compatibility: consult `available` and `cpu_percent_available` before interpreting them. CSV and table show N/A for unavailable resource counters. Dependency warnings are restricted to required services observed failed in the same collection. Dashboard score weights healthy 1, warning 0.5 and critical 0; unknown is excluded. Coverage measures service-state visibility, not availability of every counter. Inactive healthy services are excluded by default for automatic discovery; use --all to include them.

State version 2 records host, boot and manager identity, invocation ID and per-service timestamps. Version 1 can be read but is not used for comparisons because identity is absent. Failed batches do not overwrite previous state. Use separate state files for different service selections and avoid concurrent writers. State writes use atomic rename and mode 0600. No automatic service changes are performed.

Exit codes: 0 completed, 1 collection or output error, 2 invalid arguments, 3 critical service observed with --fail-on-critical. Collection errors take precedence over critical status.

## Limits

Dashboard is a rolling text summary, not a full-screen TUI. Discovery lists loaded services, not every installed unit file. Resource limits come from systemd properties rather than direct cgroup traversal. Restart changes are counter deltas, not a complete crash-loop or rate model. Dependencies outside the collected inventory are not evaluated. Live systemd integration requires a Linux host running systemd; the development container does not provide it. Go 1.27 was not available for compilation here.
