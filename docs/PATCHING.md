# Patching

OS package updates on this host: the scheduled `patching-hosts` run and the
third-party apt origins it follows. Services and the copy block:
[`DEPLOYMENT.md`](DEPLOYMENT.md).

## OS security updates

The exeuntu image masks the apt timers, so patching is a scheduled weekly run
under the vendored `patching-hosts` skill (#192; first run by hand in #184,
gregoryfoster/skills#313). Its host knob, `.skills/patching-hosts`, declares the
window, a UTC `quiet` range per timer firing (derived from `infra/*.timer` by
`tests/test_patching_hosts_knob.py`, #223), the in-flight gate, the restarter
and the Postgres databases; see [The knob](#the-knob). Its
`backup` line makes a fresh `wslcb-licensing-tracker-backup.service` run (#185) the recovery
point for `wslcb` (#237), in place of a second `pg_dump`. Its three third-party
origins are followed, each scoped by pins. Two get their own held step:
Tailscale (`origin pkgs.tailscale.com follow`, `infra/preferences.d-tailscale`,
[`RECOVERY.md`](RECOVERY.md#tailnet), #220; its DNS trap:
[Tailscale DNS](#tailscale-dns) below) and NodeSource
(`origin deb.nodesource.com follow`, [Node.js](#nodejs) below, #239). The bulk
takes the third, GitHub's (`origin cli.github.com follow`,
[GitHub CLI](#github-cli) below, #292).
apt's needrestart hook (`/etc/apt/apt.conf.d/99needrestart`)
runs `/usr/lib/needrestart/apt-pinvoke -m u … || true`, which calls needrestart;
Ubuntu turns that into *automatic* restarts unless `$nrconf{restart}` is set.
Postgres and `wslcb-licensing-tracker-web` both map libc6/libssl3t64, and a Postgres
restart 503s `/api/v1/health`, which `wslcb-licensing-tracker-healthcheck` answers with its own
`systemctl restart wslcb-licensing-tracker-web`. `infra/needrestart.conf.d/wslcb.conf` sets
`'l'`, so an apply only lists what needs restarting; restarts happen in a
window, under the owner's approval.

```bash
sudo install -m 644 infra/needrestart.conf.d/wslcb.conf /etc/needrestart/conf.d/
sudo needrestart -m u -b -r l   # must print "Disabling Ubuntu mode, explicit restart mode configured"
```

- That line proves the *file's* key loaded; `-r l` keeps the proof itself from
  restarting anything. Never run the proof without it.
- Belt and braces on every apply: `sudo NEEDRESTART_MODE=l choom -n 0 -- unattended-upgrade -v`
  (`choom` because the session inherits adj -1000 from exe.dev's sshd).
- Maintainer scripts are out of its reach: `postgresql-16` restarts the cluster
  and `containerd` may restart itself. Hold them as separate steps, with
  `wslcb-licensing-tracker-healthcheck.timer` stopped across the Postgres one.
- `tests/test_needrestart_config.py` evaluates the file as Perl, and on the
  host pins the installed copy and the live `conf.d` chain.
- **After a run,** `systemd-analyze get-log-target` reads `journal` right
  after a boot (exe-init's argv) and `journal-or-kmsg` after any reload or
  re-exec ([PID 1's log target](LOGGING.md#pid-1s-log-target)); `systemd`'s re-exec
  keeps it (measured on CannObserv/provisioner#67). Both are expected.
  `console` is a finding.

### The knob

What only this repo knows lives in `.skills/patching-hosts`: the `scheduled` posture, the window, a `quiet` range per timer firing (UTC, covering both Pacific offsets; the test derives them from `infra/*.timer`, #223), the in-flight count of `wslcb-licensing-tracker-task@*` units, the restarter, the health check, the `wslcb` database (`wslcb_test` is excepted, #380), the nightly backup that stands in for its dump (the line must name the database, #237, and how to find the dump in the log, #380), the Tailscale and NodeSource origins (`follow`, each in its own held step, scoped by `infra/preferences.d-tailscale` and `infra/preferences.d-nodesource`, #239), GitHub's `gh` origin (`follow`, in the bulk, scoped by `infra/preferences.d-github-cli`, #292), a `not-restarter:` exception per timer's service (the probe can't follow `python -m …cli`; none restarts anything, and the test fails a new timer without one, #238). The skill reads it and never writes it, and a malformed line makes the host report-only, so `tests/test_patching_hosts_knob.py` runs the vendored `read-knob.sh` against it, and the vendored `backup_covers` the probe and recovery point refuse with. Its `inflight` line counts `activating` units: `wslcb-licensing-tracker-task@` is a oneshot, and the skill's own example (`--state=active`) reads 0 mid-scrape.

### Tailscale DNS

MagicDNS runs in direct mode: tailscaled writes `/etc/resolv.conf` itself and
forwards public names to the upstream in `/etc/resolv.pre-tailscale-backup.conf`
(`1.1.1.1`). `systemd-resolved` is masked, but its package still ships
`/usr/sbin/resolvconf -> resolvectl`. A tailscaled start that finds its own
`resolv.conf` in place (a hard reset, crash or OOM kill skips the unit's
`--cleanup`) reads the header as resolvconf's, takes the shim for openresolv,
and keeps no upstream (CannObserv/power-map#944, CannObserv/provisioner#250).

- **Signature:** public names SERVFAIL (GitHub, `storage.googleapis.com`, apt,
  Jev) while tailnet names resolve, so co-status check-ins still land. The
  tailscaled journal shows `dns: [rc=resolvconf resolvconf=openresolv
  ret=openresolv]`, `health(warnable=dns-read-os-config-failed)` and
  `no upstream resolvers set, returning SERVFAIL`. Healthy is
  `rc=unknown ret=direct` or `rc=resolvconf resolvconf=no ret=direct`.
- **Guard:** the shim is diverted (#275), so tailscaled finds no `resolvconf`;
  a diversion survives `systemd` upgrades. Re-read both lines below after every
  reboot or `tailscale` step.

```bash
journalctl -u tailscaled -b | grep 'dns: \['   # ret=direct, never openresolv
dpkg-divert --list | grep resolvconf           # "... to /usr/sbin/resolvconf.disabled-by-cannobserv"
# apply (tailnet names blip ~2 s; outside the knob's quiet ranges):
sudo dpkg-divert --local --rename --divert /usr/sbin/resolvconf.disabled-by-cannobserv --add /usr/sbin/resolvconf
sudo systemctl restart tailscaled
# revert: the same dpkg-divert with --remove in place of --divert ... --add, then restart
```

Leave `systemd-resolved` masked (never purge or enable it), the backup file and
MagicDNS mode alone; the cohort sensor and image bake are provisioner#250's.

### Node.js

Node runs SocratiCode's MCP server and the JS test harness (`npm run test:js`),
never a service: no `infra/` unit runs it, and the web process loads none. It
comes from NodeSource's `node_26.x` apt repo (Node 26, end of life 2029-04-30),
which replaced universe's end-of-life `nodejs` 18 and Ubuntu's `npm` (#239).

```bash
sudo install -m 644 infra/nodesource-repo.gpg.asc /etc/apt/keyrings/nodesource.asc
sudo install -m 644 infra/sources.list.d-nodesource.sources /etc/apt/sources.list.d/nodesource.sources
sudo install -m 644 infra/preferences.d-nodesource /etc/apt/preferences.d/nodesource
sudo apt-get update
apt-cache policy nodejs | sed -n 1,5p   # Candidate 26.x-1nodesource1; its version row says 600
sudo apt-get install nodejs         # bundles npm and npx
```

That install is for a host without Ubuntu's `npm`. Over it, NodeSource's
`nodejs` conflicts `npm` away but leaves its ~285 orphans; #239's swap purges
the measured set (`prune-plan.sh --take-orphans`) in the same transaction, with
`APT::Get::AutomaticRemove=false`. Never `--autoremove`: it also takes
unrelated orphans.

- Don't run NodeSource's `setup_26.x`: it pins `nodejs` and `nsolid` at 600
  with no catch-all, which the probe reports as `unscoped:deb.nodesource.com`.
  `tests/test_patching_hosts_knob.py` holds the key's fingerprint, the source
  line and the pins.
- **After every `nodejs` step**, the bundled npm must still find SocratiCode's
  pinned tree, `~/.npm/_npx/<sha512(spec)[:16]>`. A changed key re-installs it
  at the next session launch, #175's memory peak. npm 9.2.0 and 11.20.0 derive
  it identically. `--no` refuses an install, so this exits non-zero rather than
  installing. On a miss it still leaves an empty `_npx/<key>` dir; `rmdir` it.
  From the repo root:

  ```bash
  SPEC=$(node -p 'require("./.claude/settings.json").env.SOCRATICODE_SPEC')
  (cd ~ && npm exec --no --package="$SPEC" -- true) && echo pinned tree found
  ```

- Running SocratiCode servers keep the old binary until their session restarts.
- Rollback: remove the three files, `apt-get update`, then
  `sudo apt-get install --allow-downgrades nodejs=18.19.1+dfsg-6ubuntu5 npm`.
  apt never downgrades on its own. That's universe's end-of-life 18, the reason
  for #239.

### GitHub CLI

`gh` runs in agent sessions and the vendored skills' scripts, never a service:
nothing in `infra/`, `scripts/`, `src/` or `.claude/hooks/` calls it. The
archive's 2.45.0 is below the v2.78.0 floor (vendored `using-github-cli`, *The
gh floor*): it can't read `closingIssuesReferences`, so `pr-merge.sh`'s
closing-keyword guards exit 2 and `on-green` can't merge. It comes from GitHub's
own apt repo, per cli/cli's `docs/install_linux.md`, as deb822 (#292).

```bash
sudo install -m 644 infra/githubcli-archive-keyring.asc /etc/apt/keyrings/githubcli-archive-keyring.asc
sudo install -m 644 infra/sources.list.d-github-cli.sources /etc/apt/sources.list.d/github-cli.sources
sudo install -m 644 infra/preferences.d-github-cli /etc/apt/preferences.d/github-cli
sudo apt-get update
apt-cache policy gh | sed -n 1,6p   # Candidate from cli.github.com; its version row says 600
sudo apt-get install gh
```

- Install right after the pull that brings the knob line, in the same session:
  an origin on the host with no knob line is a probe finding.
- The keyring holds two keys, as published: `7F38BBB59D064DBCB3D84D725612B36462313325`
  signs `InRelease`; `2C6106201985B60E6C7AC87323F3D4EA75716059` expired
  2026-09-05 and is inert. Don't strip it: the file would no longer match the
  published checksum. `tests/test_patching_hosts_knob.py` holds the
  fingerprint set, the source line and the pins.
- The `gh` pin at 600 is required: under the catch-all alone, at 100, the
  archive's 2.45.0 at 500 wins.
- **Proof:** `gh --version` reads 2.78.0 or later, `apt-cache policy gh` shows
  it installed from `cli.github.com`, and
  `bash skills/shipping-work/scripts/pr-merge.sh check-pr <an open PR>` exits 0.
- Updates come only in a patching run's maintenance lane (`follow`); the apt
  timers are masked.
- Rollback: remove the three files, `apt-get update`, then
  `sudo apt-get install --allow-downgrades gh=2.45.0-1ubuntu0.3`.
