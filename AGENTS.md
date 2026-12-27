# AGENTS.md -- linnetworker

Cloudflare Worker observability into local Grafana (see `README.md`): `relay.py` exports the netrunner-linear-webhook Worker's logs via VictoriaMetrics. Own repo, not part of netrunner.

- `mise run test` / `lint` wrap the documented suites; `up`/`down`/`ps`/`logs`/`health` manage the relay container.
- Relay knobs and `GRAFANA_AUTH` live in gitignored `relay.env` / fnox, never in tracked files.

## Mise

- Run `mise status` first; `mise tasks` lists tasks, `mise run check` is the uniform check. Runtime env per-task, secrets via fnox (never in `mise.toml`), overrides in gitignored `mise.local.toml`.
