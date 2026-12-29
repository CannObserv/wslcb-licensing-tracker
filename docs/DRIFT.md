# Drift check

`wslcb-licensing-tracker-drift.timer` runs `scripts/deploy_drift.py` every hour
and checks in to `co-wslcb-drift` (`01MAMWX1D9WBN0ZHSCNGC3AWMX`; 3600 / 5400 /
86400 s; CannObserv/status#224). The module is deploying-releases', installed
and never edited; `[tool.deploying-releases.drift]` in `pyproject.toml`
configures it (#297). One `drift check` JSON record a run:

```bash
sudo journalctl -u wslcb-licensing-tracker-drift --since -3h -o cat --no-pager | grep '"drift check'
```

| `kind` | Means | Do |
|---|---|---|
| `ok` | live is `main`, or behind only in paths production never runs, or within 8 h | nothing |
| `lag` | merged code has waited 8 h undeployed: a hand merge, Dependabot's included, deploys nothing | `scripts/deploy.sh` ([`DEPLOYMENT.md`](DEPLOYMENT.md#releases)) |
| `off_main`, `unstamped` | live isn't a commit on `main` | deploy `main` |
| `unproved` | a deploy was cut short, failed with nothing to go back to, or was `--no-restart`: the services may be down or on an older build | the command in the alert: `scripts/deploy.sh --target live --verify <sha12>`. After a `--no-restart`, expect one alert if an hourly run comes before its `--verify` |
| `unit` | an installed unit differs from the release's, or has a drop-in the release lacks | remove the drop-in, or deploy |
| `host_config` | a `HOST_CONFIGS` file differs from the release's | diff it, then install the live release's copy by hand |
| `silent` | GitHub didn't answer: no check-in, exit 1 | nothing for one hour; two running page `missing` |

A new top-level directory goes in `runtime_paths` if production runs it, or in
`[tool.deploying-releases.not_run]` with why not: in neither,
`tests/deploy/test_deploy_drift.py` fails (#337). A file at the root, and a
script the app itself runs from a `not_run` directory, need adding by hand.
All of `infra/` counts, host configs included.

## Credentials and host configs

**A deploy that changes a host config** pages `host_config` within the hour
unless the file is installed by hand first or straight after.

**Two credentials,** each `root 0400` under `/etc/wslcb-licensing-tracker/`:
- `status-checkin.key`: the tenant key's fifth copy ([`MONITORING.md` § Key rotation](MONITORING.md#key-rotation)).
- `github-token`: a copy of the repo-root `.env`'s `GH_TOKEN`, the PAT deploys
  use (#308). **It expires 2027-02-18: renew both places together.** With only
  `.env` renewed, deploys work and this check goes silent. By pipe, so the
  token never reaches argv:

  ```bash
  sed -n 's/^GH_TOKEN=//p' .env | head -n 1 | tr -d "\"'" |
    sudo install -m 0400 -o root -g root /dev/stdin /etc/wslcb-licensing-tracker/github-token
  ```

## First install, or a rebuilt host

An `alert` pages even while the monitor is disabled, so the key goes in last:
1. Install the token and every host config, then `daemon-reload`.
2. `sudo systemctl start wslcb-licensing-tracker-drift.service`. With no key it
   sends nothing and exits 1. Read `"kind": "ok"` and `"host": []` in the
   record, then `sudo systemctl reset-failed wslcb-licensing-tracker-drift.service`.
3. Copy the key, then `sudo systemctl enable --now wslcb-licensing-tracker-drift.timer`.
4. If the monitor is disabled, enable it within 2.5 h of that check-in, never before it.

## Keeping a lag on purpose

Disable the timer *and* the monitor. The timer alone pages `missing`; the
monitor alone still sends an `alert`. To resume: timer, one run, then the monitor. The key goes to curl on stdin:

```bash
sudo systemctl disable --now wslcb-licensing-tracker-drift.timer
sudo sh -c 'printf "X-API-Key: "; cat /etc/wslcb-licensing-tracker/status-checkin.key' |
  curl -fsS -X PATCH -H @- -H 'Content-Type: application/json' -d '{"enabled": false}' \
    http://status:9000/api/v1/monitors/01MAMWX1D9WBN0ZHSCNGC3AWMX
```

## Testing the channels

Run `--test-alert`, then `sudo systemctl start
wslcb-licensing-tracker-drift.service` to clear it. A second one with no normal
run between them is recorded, not sent. Check both channels by hand: co-status
doesn't retry one that failed.

```bash
sudo systemd-run --wait --pipe -p DynamicUser=yes -p WorkingDirectory=/srv/wslcb-licensing-tracker/live \
  -p LoadCredential=status-checkin-key:/etc/wslcb-licensing-tracker/status-checkin.key \
  /srv/wslcb-licensing-tracker/live/.venv/bin/python scripts/deploy_drift.py --test-alert
```
