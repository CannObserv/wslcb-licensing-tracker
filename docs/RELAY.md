# Relayed scrape

A stopgap for when `licensinginfo.lcb.wa.gov` blocks this host (#198): the
operator's Mac fetches the page and relays it in (#201). Design:
[`specs/2026-10-20-relayed-scrape-design.md`](specs/2026-10-20-relayed-scrape-design.md).

**Not running since 2026-12-28:** the block lifted and the LaunchAgent was
unloaded. If the block returns, work in this order:

1. Check that the VM has the inbox (§ Install, **VM, once**).
2. Reinstall the Mac's script, *before* loading the agent (§ Install, **Mac, on
   an update**). One from before #315 uploads to the old inbox under `/home`,
   which is gone, and fails with `No such file or directory`.

## Install

The relay runs at 00:40 and 06:40 Mac-local time (Pacific assumed), 10 min
after the VM's own scrape. `scripts/relay/relay-capture.sh` does the following:

1. Asks the VM for the User-Agent (`wslcb ops user-agent`, #243), then
   `curl`s the page with it. No string, no fetch. A Mac script installed
   before #243 still works, but sends curl's default User-Agent: reinstall it.
2. Gzips it as `<UTC fetch time>.html.gz`.
3. `scp`s it to the inbox as `.part`.
4. Renames it into place and runs
   `sudo -n systemctl start wslcb-licensing-tracker-task@import-relayed`, waiting for it. Then
   it prints that run's result lines from the journal (`<name>: success`,
   `<name>: rejected: <reason>`, …) into the Mac's log, and exits with the
   import's status.

The import (`wslcb ingest import-relayed`) ingests through the scrape's own path
under the `relayed_scrape` source type ("Relayed Capture" on record pages). How
it reads in `/health` and co-status: § Monitoring below.

**VM, once:** create the inbox, owned by the user the Mac logs in as. A new VM
needs it only if the relay returns.

```bash
sudo install -d -o exedev -g exedev -m 0755 /var/lib/wslcb-licensing-tracker/relay-inbox
```

The [`DEPLOYMENT.md`](DEPLOYMENT.md) copy block installs the
`wslcb-licensing-tracker-task@import-relayed.service.d/` drop-in. To put the inbox
elsewhere, set `CO_WSLCB_LICENSING_TRACKER_RELAY_INBOX` both in
`/etc/wslcb-licensing-tracker/.env` and for the Mac's script, and keep it outside
`data/`, which the backup mirrors. A checkout has no default: its
`import-relayed` refuses without the variable, since an import deletes each
capture it takes (#315).

**Mac, once,** from a checkout of this repo. Use a key of its own, so it can be
revoked alone. A LaunchAgent (not cron) reaches the login session's ssh-agent
and Keychain.

```bash
ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519_wslcb_relay -C wslcb-relay
# add ~/.ssh/id_ed25519_wslcb_relay.pub to the exe.dev account, then:
ssh-add --apple-use-keychain ~/.ssh/id_ed25519_wslcb_relay
cat >> ~/.ssh/config <<'CFG'
Host wslcb-relay
  HostName wslcb-licensing-tracker.exe.xyz
  IdentityFile ~/.ssh/id_ed25519_wslcb_relay
  IdentitiesOnly yes
  UseKeychain yes
  AddKeysToAgent yes
CFG
ssh wslcb-relay true                      # accept the host key once, by hand
mkdir -p ~/.local/bin
install -m 0755 scripts/relay/relay-capture.sh ~/.local/bin/wslcb-relay-capture.sh
sed -e "s|@HOME@|$HOME|g" -e "s|@HOST@|wslcb-relay|g" scripts/relay/wslcb-relay.plist \
  > ~/Library/LaunchAgents/org.cannobserv.wslcb-relay.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/org.cannobserv.wslcb-relay.plist
launchctl kickstart -p gui/$(id -u)/org.cannobserv.wslcb-relay   # one run now
tail -f ~/Library/Logs/wslcb-relay.log    # ends "relay: done: <name>"
```

**Mac, on an update** (e.g. #204's rename), from a pulled checkout: re-run the
`install` line, then `launchctl bootout gui/$(id -u)/org.cannobserv.wslcb-relay`
and the `sed`, `bootstrap` and `kickstart` lines. Since #244 a pre-#204 plist
**stops working**: the script no longer reads `WSLCB_RELAY_HOST` and exits
asking for `CO_WSLCB_LICENSING_TRACKER_RELAY_HOST`, so reinstall the plist with
the script. An installed pre-#244 script under a #204 plist keeps working (its
leftover legacy branch never fires), so reinstalling it is optional.

The VM's copy of each run is in `journalctl -u wslcb-licensing-tracker-task@import-relayed`. A
run by hand (`CO_WSLCB_LICENSING_TRACKER_RELAY_HOST=wslcb-relay ~/.local/bin/wslcb-relay-capture.sh`)
works the same way.

**Retire** when co-status reports the scrape fault *has cleared*:
`launchctl bootout gui/$(id -u)/org.cannobserv.wslcb-relay`. The command, the
source type and the script stay in the repo for the next block.

## Monitoring

- **No check-in.** `wslcb-licensing-tracker-task@import-relayed` has no credential and never
  posts. `co-wslcb-scrape` keeps reporting the *server's* 403 fault, one
  reminder a day. Its next *has cleared* means the block lifted, and that's
  the cue to unload the LaunchAgent. If relays checked in, they would hide
  that signal.
- **`/health` reads relays as fresh data.** `last_success_at`, `stale` and the
  alert's `window_expires` take the latest success of either path, dated by
  the relay's `scrape_log.captured_at` (the Mac's fetch time).
  `consecutive_errors` and `last_attempt_status` read `origin = 'server'` rows
  only, so a relay neither resets nor adds to the server's count.
- **A relay that stops is not paged.** It surfaces only as `/health` going
  stale after `STALE_AFTER`. Check that relays are arriving with
  `journalctl -u wslcb-licensing-tracker-task@import-relayed`, or `SELECT … FROM scrape_log
  WHERE origin = 'relay'`.
- **A rejected capture** (over 7 h old, from the future, not gzip, under
  1 MB, no `</html>`, a section missing, or no records) gets an `error` row
  with `origin = 'relay'` and its reason, is moved to
  `rejected/` in the inbox, and makes the import and the Mac's script
  exit non-zero. Look there, and in `~/Library/Logs/wslcb-relay.log` on the
  Mac.
- **Any other failure** (a DB fault, say) is not the capture's. Its row is
  marked `error`, its result reads `failed`, the file stays queued in the
  inbox, and the run stops there and exits non-zero. Captures imported
  earlier in the same run are still reported and backfilled. The next run
  retries it: the 7 h age limit outlasts the 6 h gap from 00:40 to 06:40. To
  retry sooner, run `sudo systemctl start wslcb-licensing-tracker-task@import-relayed`.
- **A capture that keeps failing** (a parser bug, say) blocks the inbox until
  the age limit rejects it as too old, which takes at most one retry, and
  clears within a day because the 18 h gap outlasts the limit. A
  "capture is … h old" rejection right after `failed` runs is not the real
  cause: the earlier `failed` lines in
  `journalctl -u wslcb-licensing-tracker-task@import-relayed` are.
