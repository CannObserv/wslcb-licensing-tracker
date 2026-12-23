#!/usr/bin/env bash
# managing-skills-doctor: do not remove this marker — install-doctor.sh greps it
# doctor.sh — diagnose and self-heal dangling skill and hook symlinks.
#
# When this repo is vendored via the managing-skills git-submodule + symlink
# pattern, a consumer checkout that hasn't initialized submodules
# (fresh `git worktree add`, shallow CI clone, etc.) leaves the
# .claude/skills/<name> → ../../skills/<name> → ../skills-vendor/.../<name>
# chain dangling. Scripts referenced from SKILL.md then fail with confusing
# "No such file or directory" errors even though the symlinks exist.
#
# This script is installed as a real (non-symlinked) file at
# <repo-root>/.skills/doctor.sh so it remains reachable even when the
# vendor chain is broken. It walks skills/* and .claude/hooks/* symlinks,
# attempts a `git submodule update --init --recursive` if any dangle, and
# prints a clear actionable error if self-healing fails.
#
# A dangling symlink is not the only way the vendor chain breaks, and for a
# long time it was the only one this script could see (issue #185). "Every
# symlink resolves" was standing in for "the submodules are healthy", and the
# two come apart in the state issue #176 was found in: vendored content still
# on disk from an earlier checkout, .git/config carrying no submodule.*
# entries. Every symlink resolves, so the doctor exited 0 before reaching its
# own init and the checkout stayed half-healed indefinitely — one consumer sat
# there for days. So the heal has a second trigger: any skills-vendor/
# submodule `git submodule status` still prefixes with '-'.
#
# .claude/hooks/ is in scope because skill installers link hooks there too
# (issue #99). A dangling skills/<name> surfaces only when that skill is
# invoked; a dangling hook symlink surfaces on every Edit|Write|MultiEdit —
# the highest-frequency tool event there is — as exit 127 naming a path that
# `ls` plainly shows exists. Same failure class, different directory, and one
# heal path covers any future hook a skill installs.
#
# Because the installed copy is a copy, it re-syncs itself from the vendored
# source whenever that source is reachable — see sync_self below.
#
# Designed for use as a Phase 1 preflight in every reviewing-* / shipping-*
# SKILL.md invocation. The doctor runs first so that the resolution loop that
# follows sees a freshly healed symlink chain (issue #63):
#
#   { [ ! -x .skills/doctor.sh ] || bash .skills/doctor.sh; } || exit 1
#   for d in scripts ".claude/skills/$N/scripts" "$HOME/.claude/skills/$N/scripts"; do
#     [ -f "$d/$S" ] && { SD="$d"; break; }
#   done
#   bash "$SD/$S"
#
# Usage: bash .skills/doctor.sh [--check-only] [--verbose] [--no-preflight] [--help]
set -euo pipefail

# Diagnostic stamp only — reported by --version so a bug report can name the
# copy that produced it. Nothing branches on it: sync_self keeps the installed
# copy equal to the vendored source, which makes drift transient and a
# version-comparison mechanism unnecessary.
VERSION="2026-11-03-1"

CHECK_ONLY=0
VERBOSE=0
NO_PREFLIGHT=0
for arg in "$@"; do
  case "$arg" in
    --check-only) CHECK_ONLY=1 ;;
    --verbose|-v) VERBOSE=1 ;;
    --no-preflight) NO_PREFLIGHT=1 ;;
    --version) echo "$VERSION"; exit 0 ;;
    --help|-h)
      cat <<EOF
Usage: bash .skills/doctor.sh [--check-only] [--verbose] [--no-preflight]

Diagnose and self-heal dangling symlinks in skills/ and .claude/hooks/.

If any symlink in those directories does not resolve and a .git directory
is present, runs 'git submodule update --init --recursive' and re-checks.
Exits 0 silently when healthy. Exits non-zero with an actionable error
when self-healing fails or is not possible (e.g. no .git directory).

The same repair also runs when every symlink resolves but a skills-vendor/
submodule is uninitialized — content on disk, nothing registered in
.git/config. Resolving symlinks do not imply healthy submodules, and that
half-healed checkout is the one nothing else detects. A submodule that
.gitmodules holds with 'update = none' is exempt and stays uninitialized
through any repair; one that is not held fails the doctor, in --check-only
because no repair was attempted and after the heal because one was.

.claude/hooks/ is scanned because skill installers link hooks there into
the same vendor chain; a dangling one fails on every file edit rather than
only when a skill is invoked.

Every hook symlink that resolves is also checked for its SessionStart
registration in .claude/settings.json, which is the half that makes it
run at all. The repair printed comes from a one-line <hook>.install
manifest the vendoring skill ships beside the script, so a skill adding a
hook needs no edit here. Advisory by default: it warns and leaves the
exit code alone, because a wiring gap is not a dangling symlink and
Phase 1 preflights gate on that code. Under --check-only the same state
exits 1 — that mode is a deliberate probe, not a review preflight, so a
CI job can finally gate on the wiring (#231). For per-hook gating, loop
install-hook.sh --check instead: it exits 3 per half-installed hook.

Local overrides are regular directories, not part of the symlink chain,
but two things about them are checked anyway (#238). Their per-script
symlinks (skills/<override>/scripts/*) join the dangling scan: they are
how an override tracks the scripts it does not change, and an upstream
rename or deletion strands them while every top-level symlink still
resolves. And each override's SKILL.md frontmatter is compared against
its overrides: target on two comparands, either of which reports: the
recorded version: (the vendor version LAST SYNCED FROM, bumped on every
re-sync), and a diff of the synced-from: commit against the vendor now,
scoped to the override's own real files. The second is the only one that
sees a vendor SKILL.md changed WITHOUT a version bump, which is most of
them (#286); an override recording no synced-from: warns nothing new.
That diff cannot tell which side moved, so the history decides (#290): a
synced-from: commit AHEAD of the submodule's HEAD is reported as the
pointer lagging, with a one-submodule bump as the remedy and the override
left alone — the opposite of a re-sync. Where \$SKILLS_PIN_FILE or
.skills/skills-pin holds that submodule, the entry says so and — unless
the pin already resolves to the commit the bumps reach — offers one re-pin
to it or a re-sync to the pinned commit instead, since a bump alone ends
the hold. One on a diverged history (a rewritten vendor, a fork) is
reported as unassessable. Where no fetched synced-from: commit exists,
the version stamps decide by direction: only
an override version OLDER than the vendor's is drift, and a newer one is
unassessable — most often a commit not fetched yet (fetch, then re-run).
Where one exists and the diff is clean, any stamp mismatch is a stale
key, unassessable in either direction and never drift.
Drift is advisory in every mode including --check-only, and nothing is
ever auto-merged: the point of an override is that upstream text cannot
be applied blindly.

That version comparison checks the STAMP. It cannot see divergence at
the SAME version — an override synced honestly from v1.1 whose text
dropped a fix v1.1 contains — and #63 was reintroduced a second time
through that opening (#260). So each override's SKILL.md is also read,
whatever its stamp says, for two things:

  - fragments the vendor FENCES as required. Upstream marks a block
    <!-- skill:required --> when dropping it reintroduces a fixed
    failure; an override must carry each one, compared insensitive to
    whitespace. Only fenced code blocks, and only what upstream marks —
    an override is supposed to differ, so this is not a diff.
  - a bare "bash scripts/X.sh" invocation INSIDE A FENCED CODE BLOCK,
    where it is an instruction to execute. The agent's cwd is the
    project root and a skill's scripts/ ships inside the skill, so that
    path opens nothing (#63). A script that cd's to the toplevel does
    not fix it: that resolves the root it operates on, not the path
    bash uses to open the file. Prose is not scanned: an override
    carrying upstream's own warning against the pattern was reported
    as committing it.

Both are advisory in every mode, like the drift check they sit beside.

A vendored file committed as a REGULAR FILE where the vendor ships one of
the same name is reported as silently forked (#256) — it stops tracking
upstream forever and nothing else detects it. Only inside a skills/<name>
that is a real directory: a whole-directory symlink cannot fork, and a
declared override is local by definition. The walk covers the skill's own
*.md plus one level under each of scripts/, references/ and assets/ — a
fork nested deeper than that is not seen. pre-ship.sh is exempt by name
(consumers are expected to supply their own), and any other deliberate
divergence is declared one repo-relative path per line in
.skills/forked-ok. Advisory in every mode, and never healed: a fork is
sometimes the right answer, so the operator decides.

A vendor that retires a skill names its replacement in a retired-skills
map at its root ("<old> <new>" per line). A whole-directory symlink
skills/<old> into that vendor, and .claude/skills/<old> beside it, are
repointed at <new> before the dangling scan, so a link whose target the
vendor has since deleted heals without an init (#537). Held, and
reported, while a tracked file still names skills/<old>/ (unless the
link already dangles); a directory at skills/<old> and a skills/<new>
that is not the vendor's link are reported, never rewritten. Nothing is
committed — the report prints the git add that stages it. Advisory in
every mode; --check-only says what it would repoint.

Warns when the root ruff config (.ruff.toml, then ruff.toml, then
pyproject.toml's [tool.ruff]) does not exclude skills-vendor/, which ruff
would otherwise lint and format with this repo's ruff, so a refresh can
turn a local run red over code this repo must not edit (#336). Advisory in
every mode; silent without skills-vendor/ or a ruff config.

Warns when .skills/refresh-skip-hooks names a hook id that is neither an
id nor an alias in .pre-commit-config.yaml (#572). pre-commit ignores a
SKIP id it does not know, so the refresh hook's commit would run that
hook after all. Also says when the hook cannot use the knob at all: a
word that is not an id (a comma, a mid-line #), no ids, or a path that is
not a readable file. Advisory in every mode; silent without the knob.

Warns when .skills/merge_mode is pr and the refresh hook is installed,
but nothing gives gh a token: the repo .env sets no GH_TOKEN and gh has
no stored login (#576). Without one the hook refuses its pull request
before refreshing, every day. This shell's own GH_TOKEN is not counted,
since a SessionStart hook does not see it. Also warns when gh is not on
PATH. Advisory in every mode.

Re-syncs .skills/doctor.sh from the vendored source under skills-vendor/
when the two differ, so upstream fixes reach consumers that did not
install the auto-refresh hook. Best-effort — never affects the exit code;
failures are reported only under --verbose. The refresh applies from the
following run. Skipped entirely under --check-only, which makes no writes.

Before that, fast-forwards each skills-vendor/ submodule checked out behind
the pointer the index records, which is where git pull leaves a merged
pointer bump (#761): only when it is clean and the recorded commit is
fetched and descends from the checked-out one. Anything else is said and
left as it is, and the re-sync then declines to install from a tree behind
its pointer, since that would roll .skills/doctor.sh back. A tree ahead of
its pointer is left there. Under --check-only, says what it would move.

When submodule init fails with a well-known SSH/HTTPS auth signature
(Permission denied, Could not read from remote repository, Authentication
failed for 'https://'), a targeted remediation block is printed instead
of the generic 'submodule update failed' line. The same block is printed
by the pre-flight SSH check when .gitmodules references SSH remotes and
the agent isn't reachable from this shell. A separate remediation block
covers host-key-verification failures (ssh-keyscan-based fix).

Options:
  --check-only    Report broken symlinks, uninitialized skills-vendor/
                  submodules and unregistered hooks but make no changes:
                  no submodule init, no self-sync. Exits 1 for any of the
                  three, EXCEPT a submodule .gitmodules holds with
                  'update = none' — the exit code covers everything this
                  mode reports as damage, including the wiring gap the
                  default invocation only warns about (#231). (The
                  archive-checkout path when .git is absent overrides the
                  reporting, printing its own diagnosis — it makes no
                  changes either.)
  --no-preflight  Skip the SSH pre-flight ping. Useful when the operator
                  knows the agent state and doesn't want the 3-second
                  ConnectTimeout on every invocation.
  --verbose, -v   Print resolution details even when healthy.
  --version       Print the script's diagnostic version stamp and exit.
  --help, -h      Show this help and exit.

Exit codes:
  0  All scanned symlinks resolve (or neither directory exists).
  1  One or more symlinks remain broken after self-heal attempt, or
     pre-flight SSH check failed. Under --check-only, also: an installed
     hook that .claude/settings.json does not register (#231).
  2  Invalid invocation (e.g. unknown flag).
EOF
      exit 0
      ;;
    *)
      echo "doctor.sh: unknown option: $arg" >&2
      echo "Try 'bash .skills/doctor.sh --help' for usage." >&2
      exit 2
      ;;
  esac
done

# Resolve the project root. The doctor is normally invoked from the repo
# root, but we tolerate being called from a subdirectory.
ROOT="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT"

# Re-sync the installed copy of this script from the vendored source.
#
# The doctor is installed as a real file rather than a symlink so it stays
# reachable when the vendor submodule is uninitialized — the exact state it
# exists to repair. The cost of that choice is drift: upstream fixes reach a
# consumer only when something re-runs install-doctor.sh. The auto-refresh
# hook does that each session, but consumers that declined the hook would
# otherwise run a stale doctor indefinitely (issue #84). Since every
# reviewing-* / shipping-* preflight invokes the doctor, this is the one code
# path guaranteed to run in a hook-less consumer.
#
# The vendored copy is authoritative and CONTENT decides, not mtime. Git sets
# mtimes at checkout time, so a freshly-initialized submodule always looks
# "newer" and a deliberate submodule rollback always looks "older" — an mtime
# comparison misfires in both directions. Content equality also gives pinning
# the right semantics: a consumer pinned to an older submodule gets that
# older doctor, which is what pinning means.
#
# Wholly best-effort. A missing vendor, a missing installer, a destination
# the installer refuses to clobber, or a failed copy must all leave this
# script's exit code untouched: Phase 1 preflights invoke the doctor with
# `|| exit 1`, so a self-sync failure would otherwise block a review over
# something cosmetic.
sync_self() {
  # --check-only is contractually non-mutating — it is the mode a CI health
  # probe reaches for, and .skills/doctor.sh is a tracked file, so a write
  # here would dirty the working tree and trip a `git diff --exit-code`
  # cleanliness gate on the next submodule bump, with nothing connecting the
  # failure back to the bump.
  if [ "$CHECK_ONLY" = "1" ]; then
    return 0
  fi

  local self="$ROOT/.skills/doctor.sh"
  # Only refresh an already-installed doctor — never create one. Installation
  # is Step 2c's job (and the hook's); a preflight shouldn't materialize files
  # the operator didn't ask for. In the preflight path this always exists,
  # since that path tests `-x .skills/doctor.sh` before invoking us.
  [ -f "$self" ] || return 0

  local src installer out rc
  # First matching vendor wins, matching skills-submodule-update.sh's `break`.
  # When skills-vendor/ is absent the glob stays unexpanded and the -f test
  # rejects the literal string, so the loop falls through to `return 0`.
  for src in skills-vendor/*/skills/managing-skills/scripts/doctor.sh; do
    [ -f "$src" ] || continue
    if cmp -s "$src" "$self"; then
      return 0
    fi
    installer="$(dirname "$src")/install-doctor.sh"
    [ -f "$installer" ] || return 0

    # Capture rather than discard. A permanently-failing sync is otherwise
    # invisible: a consumer with a user-authored file at .skills/doctor.sh
    # can never receive doctor updates, and the installer's precise
    # explanation of why would go to /dev/null on every preflight forever.
    # Surfaced only under --verbose so the default path stays quiet.
    # `--quiet` means a successful run produces no output, so `out` is
    # non-empty only when something went wrong.
    #
    # Exit 3 is the installer declining a tree that lags its pointer (#761),
    # which heal_lag could not fast-forward. Its words are captured here like
    # a failure's, so they are printed unless heal_lag already said why
    # (HEAL_LAG_SAID): a lag heal_lag passed over without a word, such as one
    # git has not initialized, would otherwise go unreported (CR 4151).
    rc=0
    out="$(bash "$installer" --quiet 2>&1)" || rc=$?
    if [ "$rc" -eq 0 ]; then
      echo "doctor: refreshed .skills/doctor.sh from $src — the update applies from the next run" >&2
    elif [ "$rc" -eq 3 ] && { [ "$VERBOSE" = "1" ] || [ "$HEAL_LAG_SAID" != "1" ]; }; then
      echo "doctor: self-sync declined; the installed copy is unchanged:" >&2
      printf '%s\n' "$out" >&2
    elif [ "$VERBOSE" = "1" ]; then
      echo "doctor: self-sync failed (rc=$rc); the installed copy is unchanged:" >&2
      printf '%s\n' "$out" >&2
    fi
    return 0
  done
  return 0
}

# Fast-forward each skills-vendor/ submodule that lags the pointer the index
# records (#761). `git pull` does not move submodules, so a consumer that
# pulls a merged pointer bump (a merge_mode pr refresh, or a bump committed
# from another checkout) keeps the old commit checked out under the new
# pointer. Its skills are the old ones, and sync_self would copy its old
# doctor over the tracked .skills/doctor.sh the pull just brought in.
# install-doctor.sh refuses that copy; this moves the tree, so the copy is
# not needed.
#
# A fast-forward only: the checked-out commit must be an ancestor of the
# recorded one, which must be in the clone already (--no-fetch, since this
# runs in every preflight), and the submodule must have no local changes.
# Anything else is said and left alone: a tree AHEAD of its pointer is an
# unstaged bump (the direct-mode refresh mid-run, or the operator's own), and
# moving it back would undo it. `--checkout`, because a configured
# submodule.<name>.update of merge or rebase would otherwise apply. Under
# --check-only, said, not done.
#
# An uninitialized submodule is the init path's, below, and is skipped by its
# registration, not by its files: in the half-healed state #176 found, the
# content and its gitfile are on disk with no submodule.<name>.url in
# .git/config, and `git submodule update` without --init prints "not
# initialized", moves nothing and exits 0 (measured, git 2.54). For the same
# reason the move is claimed only once HEAD reads as the recorded commit.
#
# Above call site 1, so the sync that follows reads the moved tree, and on the
# fast path too: a lag dangles nothing, so nothing else here would see it.
#
# HEAL_LAG_SAID is 1 once it has reported a lag it left, so sync_self does not
# repeat the installer's decline of the same tree (CR 4151).
HEAL_LAG_SAID=0
heal_lag() {
  [ -d skills-vendor ] || return 0
  local mode rec stage p top cur dirty out name key value now upd
  local -a sub
  while read -r mode rec stage p; do
    if [ "$mode" != "160000" ] || [ "$stage" != "0" ]; then
      continue
    fi
    [ -d "$p" ] || continue
    name=""
    while read -r key value; do
      if [ "$value" = "$p" ]; then
        key="${key#submodule.}"
        name="${key%.path}"
        break
      fi
    done < <(git config -f .gitmodules --get-regexp '^submodule\..*\.path$' 2>/dev/null || true)
    [ -n "$name" ] || continue
    git config --get "submodule.$name.url" >/dev/null 2>&1 || continue
    # A hold is honoured, as the init path honours it (CR 4150): `--checkout`
    # overrides `update = none` (measured, git 2.54), so an operator's held
    # submodule would move on a review preflight. .git/config first, as git
    # reads it, then .gitmodules.
    upd="$(git config --get "submodule.$name.update" 2>/dev/null ||
      git config -f .gitmodules --get "submodule.$name.update" 2>/dev/null || true)"
    # The submodule is asked without an inherited GIT_DIR and its kin: a git
    # hook exports them, and each beats -C (CR 1895).
    sub=(env -u GIT_DIR -u GIT_WORK_TREE -u GIT_COMMON_DIR -u GIT_INDEX_FILE git -C "$p")
    top="$("${sub[@]}" rev-parse --show-toplevel 2>/dev/null)" || continue
    [ "$top" = "$ROOT/$p" ] || continue
    cur="$("${sub[@]}" rev-parse -q --verify 'HEAD^{commit}' 2>/dev/null)" || continue
    [ "$cur" != "$rec" ] || continue
    if "${sub[@]}" merge-base --is-ancestor "$rec" "$cur" 2>/dev/null; then
      continue
    fi
    if ! "${sub[@]}" cat-file -e "$rec^{commit}" 2>/dev/null; then
      HEAL_LAG_SAID=1
      echo "doctor: $p is checked out at ${cur:0:7}, but the index records ${rec:0:7}, which this clone has not fetched — a pull does not move submodules. To sync it: git submodule update --checkout -- $p" >&2
      continue
    fi
    if ! "${sub[@]}" merge-base --is-ancestor "$cur" "$rec" 2>/dev/null; then
      HEAL_LAG_SAID=1
      echo "doctor: $p is checked out at ${cur:0:7}, on a history apart from the ${rec:0:7} the index records — left as it is. Put any commits of your own there on a branch first, since the checkout leaves them: git submodule update --checkout -- $p" >&2
      continue
    fi
    if [ "$upd" = "none" ]; then
      HEAL_LAG_SAID=1
      echo "doctor: $p is checked out at ${cur:0:7}, behind the ${rec:0:7} the index records, and held with 'update = none' — left as it is" >&2
      continue
    fi
    if [ "$CHECK_ONLY" = "1" ]; then
      HEAL_LAG_SAID=1
      echo "doctor: $p is checked out at ${cur:0:7}, behind the ${rec:0:7} the index records — a run without --check-only fast-forwards it" >&2
      continue
    fi
    dirty="$("${sub[@]}" status --porcelain --untracked-files=no 2>/dev/null)" || dirty="unknown"
    if [ -n "$dirty" ]; then
      HEAL_LAG_SAID=1
      echo "doctor: $p is checked out at ${cur:0:7}, behind the ${rec:0:7} the index records, and has local changes — left as it is. To sync it: git submodule update --checkout -- $p" >&2
      continue
    fi
    out="$(git submodule update --checkout --no-fetch -- "$p" 2>&1)" || true
    now="$("${sub[@]}" rev-parse -q --verify 'HEAD^{commit}' 2>/dev/null)" || now=""
    if [ "$now" = "$rec" ]; then
      echo "doctor: moved $p from ${cur:0:7} to ${rec:0:7}, the pointer the index records — a pull does not move submodules (#761)" >&2
    else
      HEAL_LAG_SAID=1
      echo "doctor: could not move $p from ${cur:0:7} to the ${rec:0:7} the index records:" >&2
      printf '%s\n' "$out" >&2
    fi
  done < <(git ls-files -s -- skills-vendor/ 2>/dev/null || true)
  return 0
}
heal_lag

# Call site 1 of 2: the healthy path exits early a few lines below, which is
# the overwhelming majority of invocations. A self-sync placed after the heal
# logic would almost never run.
sync_self

# An installed hook's contract is TWO artifacts — the symlink and the
# SessionStart registration in .claude/settings.json — and only the second one
# makes it run. A repo carrying the symlink without the registration looks
# installed to anyone who lists .claude/hooks/ and runs nothing.
#
# Four of twelve audited consumers were in exactly that state for the refresh
# hook, pinned at one commit for over a week while the rest of the cohort moved
# through four skill versions (#167). Nothing detected it, because a
# half-installed hook is silent by construction: the missing half is the half
# that would have run.
#
# EVERY hook, not the one this check was written for (#224). It was hardcoded
# to skills-submodule-update.sh, so a consumer with three installed hooks and
# zero registrations had one of the three reported and the two init-socraticode
# hooks were undetectable. socraticode-health.sh is the worst one to lose that
# way — it is silent when clean by design, so "installed, unregistered, never
# runs" and "installed, registered, nothing to report" produce byte-identical
# observable behaviour. The repo that most needs the check is the one that
# cannot tell it stopped. Paired with #222, which deletes a registration
# silently, the two were a complete silent-failure loop.
#
# Reported HERE, for the same reason sync_self lives here — the doctor is the
# one code path that still runs in a repo whose hooks do not, whether through a
# reviewing-*/shipping-* preflight or a SessionStart entry of its own. Warn
# only; a wiring gap is not a dangling symlink and must not change this
# script's exit code, which Phase 1 preflights gate on with `|| exit 1`.

# The per-hook manifest a skill ships beside the script it installs: one line of
# install-hook.sh arguments, printed as the repair (#224).
#
# A hook->installer table inside this file was the smaller change and was
# rejected: it needs an edit here every time any skill adds a hook, and the
# constants would sit in a different skill from the hook they configure — the
# opposite of where #200 moved them. A manifest costs a file per hook and no
# edits ever.
#
# Found from the symlink's own target, so a manifest is located by the same
# chain the hook is: whichever vendor tree this particular link points into is
# the one whose constants apply. Prints nothing when the skill ships no
# manifest, which the caller reports differently rather than falling silent.
hook_manifest_args() {
  local hook="$1" target dir name manifest args
  target="$(readlink "$hook")"
  case "$target" in
    # A target with no directory component at all: a sibling of the link.
    */*) dir="${target%/*}" ;;
    *)   dir="." ;;
  esac
  # A relative target is relative to the LINK's directory, not to the repo root
  # this script cd'd to. `.claude/hooks/../../skills-vendor/…` then resolves for
  # the -f test below exactly as the kernel resolves the link itself.
  case "$target" in
    /*) ;;
    *) dir="${hook%/*}/$dir" ;;
  esac
  # The extension is stripped from the BASENAME. `${target%.*}` would strip
  # from the last dot anywhere in the path, so a vendor directory carrying a
  # dot in its name (skills-vendor/<owner>-<repo>) would silently produce a
  # manifest path that never matches, and the hook would quietly drop to the
  # generic repair line with nothing to say why.
  name="${target##*/}"
  manifest="$dir/${name%.*}.install"
  [ -f "$manifest" ] || return 0
  # The first line that is neither blank nor a comment, so a manifest can
  # explain itself to the next reader. `|| true` because grep exits 1 on a
  # manifest that is nothing but comments, and nothing here may be fatal.
  args="$(grep -v -e '^[[:space:]]*#' -e '^[[:space:]]*$' "$manifest" \
          | head -n 1 || true)"
  # Bounded charset, checked here rather than trusted. This string is printed
  # into a command an operator is invited to paste under pressure, and the
  # repair line is the last place anyone re-reads. Every flag and value the
  # installer accepts is already within [A-Za-z0-9._-] (it enforces that on its
  # own arguments), so a manifest outside it is malformed, not exotic.
  case "$args" in
    "" | *[!A-Za-z0-9._\ -]*) return 0 ;;
  esac
  printf '%s' "$args"
}

# Set by check_hook_registrations when any warning above printed. The default
# mode never reads it — the warning IS the whole default-mode behaviour — but
# --check-only exits 1 on it (#231): that mode is a deliberate CI probe, not a
# review preflight, so it is the one audience the detected state may gate.
REG_GAPS=0

check_hook_registrations() {
  local settings=".claude/settings.json"
  [ -d ".claude/hooks" ] || return 0
  # No jq, no warning. The doctor is advisory and runs on every session start,
  # so a wrong warning is worse than none: it would fire in every consumer
  # without jq, including correctly-installed ones, and train the reader to
  # ignore the message. install-hook.sh --check reports UNKNOWN in that case,
  # which is the right place for a demand that jq be installed.
  command -v jq >/dev/null 2>&1 || return 0

  local hook base args scope installer found
  for hook in .claude/hooks/*; do
    # A symlink, and one that resolves.
    #
    # Present-and-resolving is what distinguishes "an installer put this here
    # and it half-landed" from the two states that are not this function's
    # business: a regular file is a hook the project wrote itself (or a
    # --copy-fallback install, which install-hook.sh --check owns because
    # nothing here can see it), and a dangling symlink belongs to the scan
    # below, which names it with the repair that actually applies. Two
    # diagnoses for one file is worse than one, and nagging the group that is
    # fine trains everyone to skim past the group that is not.
    #
    # Written as a negated `if` rather than `A && B || continue`: that form is
    # not if-then-else (SC2015) and would `continue` whenever the -e test
    # failed for any reason, which is the same thing here only by accident.
    if [ ! -L "$hook" ] || [ ! -e "$hook" ]; then
      continue
    fi
    base="${hook##*/}"
    args="$(hook_manifest_args "$hook")"

    if [ -n "$args" ]; then
      # A manifest means install-hook.sh installed this, and install-hook.sh
      # writes SessionStart and nothing else — so an entry under another event
      # is not the registration this hook needs.
      scope='[.hooks.SessionStart[]?.hooks[]?.command // ""]'
    else
      # Without one, nothing declares which event the hook wants, and
      # .claude/hooks/ holds hooks for every event — this file's own header
      # describes one firing on Edit|Write|MultiEdit. Only "registered under no
      # event at all" is defensible about a hook we know nothing else about.
      scope='[.hooks[]?[]?.hooks[]?.command // ""]'
    fi
    # NOT `[ -f "$settings" ] || continue`. No settings.json at all is the
    # strongest form of unregistered, so it must fall through to the warning
    # rather than out of the loop — an early return there made the doctor
    # silent on the plainest half-install there is.
    #
    # Scoped through jq to the command strings, not a grep over the file. The
    # basename appears in settings.json for reasons that are not registrations
    # — a `permissions.allow` entry naming the hook is the common one — and a
    # whole-file grep counted those, so this warning stayed silent on exactly
    # the half-installed repos it was added for (CR finding 1).
    if [ -f "$settings" ] && jq -e --arg b "$base" "$scope
           | any(contains(\$b))" "$settings" >/dev/null 2>&1; then
      continue
    fi

    REG_GAPS=1
    echo "doctor: $hook is installed but $settings does not register it," >&2
    echo "doctor: so Claude Code never runs it and whatever it maintains is" >&2
    echo "doctor: frozen at whatever state it was in when the hook was" >&2
    echo "doctor: installed. Repair with:" >&2
    if [ -z "$args" ]; then
      # The honest degradation: the defect is still named, only the exact
      # command is not, because the skill that vendors this hook ships no
      # manifest to read it from.
      echo "doctor:   re-run the installer for the skill that vendors" >&2
      echo "doctor:   $(readlink "$hook") — it ships no ${base%.*}.install" >&2
      echo "doctor:   manifest, so the arguments cannot be named here." >&2
      continue
    fi
    # Resolved here rather than printed as a glob. `bash skills-vendor/*/…`
    # passes every extra match as an argument to the first, and install-hook.sh
    # rejects unknown arguments — so the paste-under-pressure path would fail
    # on any repo vendoring a second skills repo.
    found=0
    for installer in skills-vendor/*/skills/managing-skills/scripts/install-hook.sh; do
      [ -f "$installer" ] || continue
      echo "doctor:   bash $installer $args" >&2
      found=1
      break
    done
    [ "$found" = "1" ] || \
      echo "doctor:   bash <vendor>/skills/managing-skills/scripts/install-hook.sh $args" >&2
  done
  return 0
}

check_hook_registrations

# ----------------------------------------------------- unpushed commits (#293)
# The sensor for the defect #293 fixed in skills-submodule-update.sh, and the
# only cohort-wide one that can exist: an unpushed commit lives on exactly one
# machine, so nothing reachable through the GitHub API can see it. A sweep can
# see a stale submodule pointer and guess; only something running ON the
# checkout can tell "the hook never ran" from "the hook's commits are stranded
# here". This runs at every session start in every consumer, which is the one
# place the question is answerable.
#
# Advisory and never fatal, like every other default-mode check here, and
# deliberately NOT wired to REG_GAPS: --check-only is a CI probe, a fresh clone
# is never ahead of its upstream, and the only population that gate would catch
# is a developer with legitimate unpushed work on main.
#
# Reports regardless of who wrote the commits, unlike the hook, which may only
# roll back its own. Naming the state is the whole job here, and the state that
# stranded CannObserv/replicator's service for 56 minutes was `ahead 1` —
# whoever put it there.
check_unpushed() {
  local branch remote merge ahead mine
  branch="$(git symbolic-ref --short HEAD 2>/dev/null || true)"
  # main only. Unpushed work on a feature branch is the normal way to use one.
  [ "$branch" = "main" ] || return 0

  remote="$(git config --get "branch.$branch.remote" 2>/dev/null || true)"
  merge="$(git config --get "branch.$branch.merge" 2>/dev/null || true)"
  # No upstream is a configuration, not a fault: there is nothing to be ahead
  # of, and a remote-less checkout cannot strand anything.
  if [ -z "$remote" ] || [ -z "$merge" ]; then
    return 0
  fi

  ahead="$(git rev-list --count '@{u}..HEAD' 2>/dev/null || true)"
  case "$ahead" in ''|*[!0-9]*) return 0 ;; esac
  [ "$ahead" -gt 0 ] || return 0

  echo "doctor: main is $ahead commit(s) ahead of $remote/${merge#refs/heads/} — unpushed." >&2
  echo "doctor:   Unpushed is unshared. CI, fresh worktrees and every other clone" >&2
  echo "doctor:   see none of it, and a service reading this checkout may refuse to" >&2
  echo "doctor:   start on it (#293). Push, or know why these stay local." >&2

  # Name the auto-refresh hook's own commits when they are the cause, because
  # the repair differs: a `git push` clears today's symptom, but a hook that
  # keeps generating stranded commits wants its vendored copy bumped. Matched
  # against the exact subjects skills-submodule-update.sh writes.
  mine="$(git log --format=%s '@{u}..HEAD' 2>/dev/null |
    grep -c -F -x -e 'chore: update skills submodules' \
                  -e 'chore: refresh .skills/doctor.sh' \
                  -e 'chore: update skills submodules and refresh .skills/doctor.sh' || true)"
  case "$mine" in ''|*[!0-9]*) mine=0 ;; esac
  if [ "$mine" -gt 0 ]; then
    echo "doctor:   $mine of them the auto-refresh hook's. It pushes what it commits as" >&2
    echo "doctor:   of #293; a vendored copy from before that does not — bump the pointer." >&2
  fi
  return 0
}

check_unpushed

# #336 — vendored code read by the consumer's ruff. Every tool that walks the
# tree from the root reads skills-vendor/, which this repo must not edit. With
# ruff that bites on a refresh, not on the day of vendoring: the bump lands and
# the next local `ruff check .` goes red with no local change behind it. CI
# checks out without submodules and never sees it. init-project-fastapi
# scaffolds the exclude; a repo that adopted skills through managing-skills
# later has nothing that tells it, and this check is the one channel that
# reaches a consumer which has already vendored.
#
# Reads the config ruff itself would read at the root: .ruff.toml, then
# ruff.toml (both top-level keys), then pyproject.toml's [tool.ruff] table. An
# exclude in [tool.ruff.lint] does not count, because `ruff format` still reads
# the vendor then [measured, ruff 0.16.6], and nor does the same exclude as a
# dotted lint. or format. key. Any other mention of skills-vendor in that
# table counts as covered, comments included: that is the documented way to
# lint the vendor on purpose, and an over-eager match costs a missed warning,
# never a wrong one. Not a TOML parser, deliberately, like frontmatter_value
# below: a table header line and a substring are all the question needs.
#
# Silent without skills-vendor/ or a ruff config. Advisory in every mode,
# --check-only included, and never on REG_GAPS: a lint gap is not the diff
# under review, and not damage the CI probe gates on. ty and pytest want the
# same exclude; neither is read here (ty is non-gating where it is scaffolded,
# and pytest's config can live in several files), so the message names them.
check_vendor_lint_exclude() {
  [ -d skills-vendor ] || return 0
  local cfg table where verdict
  if [ -f .ruff.toml ]; then
    cfg=".ruff.toml" table="" where="the top level of .ruff.toml"
  elif [ -f ruff.toml ]; then
    cfg="ruff.toml" table="" where="the top level of ruff.toml"
  elif [ -f pyproject.toml ]; then
    cfg="pyproject.toml" table="tool.ruff" where="[tool.ruff] in pyproject.toml"
  else
    return 0
  fi
  # none: pyproject.toml has no ruff table, so ruff is not configured here.
  # extend: uncovered, and the table already has an extend-exclude, so the fix
  # is an append: a second extend-exclude line is a duplicate TOML key, which
  # ruff refuses for the whole file (CR 1806).
  #
  # A table header is a whole line of bare dotted keys in [ ] or [[ ]], then at
  # most a comment (CR 1814). A line inside a multi-line array can start with
  # "[" too; read as a header, it left the table and the exclude after it went
  # unseen, a wrong warning. A quoted-key header is not recognised, which can
  # only keep the previous table open: a missed warning at worst. A dotted key
  # in the table (lint.exclude, format.exclude) sets a sub-table, which counts
  # no more than its [tool.ruff.lint] header form does; its multi-line array
  # value runs to the line holding the closing bracket.
  verdict="$(awk -v want="$table" '
    BEGIN { cur = ""; seen = (want == ""); hit = 0; ext = 0; dotted = 0 }
    /^[[:space:]]*\[\[?[[:space:]]*[A-Za-z_][A-Za-z0-9_-]*([[:space:]]*\.[[:space:]]*[A-Za-z_][A-Za-z0-9_-]*)*[[:space:]]*\]\]?[[:space:]]*(#.*)?$/ {
      cur = $0
      sub(/^[[:space:]]*\[+[[:space:]]*/, "", cur)
      sub(/[[:space:]]*\].*$/, "", cur)
      gsub(/[[:space:]]*\.[[:space:]]*/, ".", cur)
      if (want != "" && (cur == want || index(cur, want ".") == 1)) seen = 1
      dotted = 0
      next
    }
    cur != want { next }
    dotted { if ($0 ~ /\]/) dotted = 0; next }
    /^[[:space:]]*[A-Za-z0-9_-]+[[:space:]]*\.[^=]*=/ {
      dotted = ($0 ~ /=[[:space:]]*\[/ && $0 !~ /\]/)
      next
    }
    /^[[:space:]]*extend-exclude[[:space:]]*=/ { ext = 1 }
    /skills-vendor/ { hit = 1 }
    END { print (!seen ? "none" : (hit ? "covered" : (ext ? "extend" : "uncovered"))) }
  ' "$cfg" 2>/dev/null || true)"
  case "$verdict" in uncovered|extend) ;; *) return 0 ;; esac

  echo "doctor: $cfg configures ruff without excluding skills-vendor/, so 'ruff" >&2
  echo "doctor:   check .' and 'ruff format --check .' read vendored code this repo" >&2
  echo "doctor:   must not edit, with this repo's ruff. A refresh can turn them red" >&2
  if [ "$verdict" = "extend" ]; then
    echo "doctor:   with no local change (#336). Append \"skills-vendor/\" to the" >&2
    echo "doctor:   existing extend-exclude array in $where; a second" >&2
    echo "doctor:   extend-exclude line is a duplicate key, which ruff refuses." >&2
  else
    echo "doctor:   with no local change (#336). Add to $where:" >&2
    echo "doctor:     extend-exclude = [\"skills-vendor/\"]" >&2
  fi
  echo "doctor:   ty and pytest want the same: managing-skills'" >&2
  echo "doctor:   references/excluding-vendored-code.md." >&2
  return 0
}

check_vendor_lint_exclude

# ------------------------------------------------- refresh-skip-hooks (#572)
# .skills/refresh-skip-hooks names pre-commit hook ids the refresh hook skips
# on its own commit and pushes, through SKIP. pre-commit ignores a SKIP id it
# does not know, so a hook renamed in .pre-commit-config.yaml quietly falls
# back into the refresh's commit, and a suite that outlasts the hook's 120 s
# timeout gets it killed again — with nothing said anywhere. So each id is
# looked for among the config's `id:` and `alias:` values (SKIP matches
# either). A line scan, not a YAML parser, like check_vendor_lint_exclude: a
# flow-style hook (`- {id: x}`) reads as absent, which costs a wrong warning
# the operator can see, never a missed one. A word the hook refuses (a comma,
# or a `#` after an id) is named as malformed rather than looked up (CR 1816):
# reported as an undefined id, it sent the operator to rename a comment's
# words, and the hook itself says so only on a run that commits or pushes.
# Past a mid-line `#` the rest of the line is the comment the operator meant.
#
# Silent without the knob. Advisory in every mode, --check-only included, and
# never on REG_GAPS: a stale id is wiring, not damage the CI probe gates on.
check_refresh_skip_hooks() {
  local knob=.skills/refresh-skip-hooks cfg=.pre-commit-config.yaml
  local line words word known missing="" malformed="" why=""
  local -a ids=()
  [ -e "$knob" ] || [ -L "$knob" ] || return 0
  # Every way the hook finds the knob unusable is said here too (CR 1826):
  # the hook says it only in a run that commits or pushes, so a doctor silent
  # on an empty or misplaced knob left it unseen until a refresh was killed.
  if ! { [ -f "$knob" ] && [ -r "$knob" ]; }; then
    why="it is present but not a readable file"
  else
    while IFS= read -r line || [ -n "$line" ]; do
      line=${line%$'\r'}
      read -r -a words <<<"$line" || true
      [ "${#words[@]}" -gt 0 ] || continue
      case ${words[0]} in \#*) continue ;; esac
      for word in "${words[@]}"; do
        case $word in
          *,*) malformed="$malformed $word"; continue ;;
          \#*) malformed="$malformed $word"; break ;;
        esac
        ids+=("$word")
      done
    done <"$knob"
    if [ -n "$malformed" ]; then
      why="not hook ids:$malformed. An id holds no comma, and a comment takes its own line"
    elif [ "${#ids[@]}" -eq 0 ]; then
      why="it names no hook id"
    fi
  fi
  if [ -n "$why" ]; then
    echo "doctor: $knob is unusable — $why." >&2
    echo "doctor:   Until it is fixed the refresh hook skips nothing, so its commit" >&2
    echo "doctor:   runs every pre-commit hook (#572)." >&2
  fi
  # Guarded, not expanded empty: "${ids[@]}" of an empty array is an
  # unbound variable under bash 3.2's set -u.
  [ "${#ids[@]}" -gt 0 ] || return 0
  if [ ! -f "$cfg" ]; then
    echo "doctor: $knob names pre-commit hooks to skip on the refresh hook's" >&2
    echo "doctor:   commit, but there is no $cfg here, so nothing reads them." >&2
    echo "doctor:   Delete the knob, or check that pre-commit runs this repo's hooks." >&2
    return 0
  fi
  known="$(awk '
    {
      line = $0
      if (!sub(/^[[:space:]]*(-[[:space:]]+)?(id|alias)[[:space:]]*:[[:space:]]*/, "", line)) next
      sub(/[[:space:]]+#.*$/, "", line)
      sub(/[[:space:]]+$/, "", line)
      if (line ~ /^".*"$/ || line ~ /^\047.*\047$/) line = substr(line, 2, length(line) - 2)
      if (line != "") print line
    }
  ' "$cfg" 2>/dev/null || true)"
  for word in "${ids[@]}"; do
    # A newline-fenced pattern, not `printf | grep -q` (CR 1819): under
    # pipefail that pipeline reads as missing whenever grep exits before
    # printf has written everything, and it forked once per id. Quoted, so
    # an id's own glob characters match only themselves.
    case $'\n'"$known"$'\n' in
      *$'\n'"$word"$'\n'*) ;;
      *) missing="$missing $word" ;;
    esac
  done
  [ -n "$missing" ] || return 0
  echo "doctor: $knob names hook id(s) $cfg does not define:" >&2
  echo "doctor:  $missing" >&2
  echo "doctor:   pre-commit ignores a SKIP id it does not know, so the refresh" >&2
  echo "doctor:   hook's commit runs that hook after all, and a run that outlasts" >&2
  echo "doctor:   the hook's 120 s timeout is killed (#572). Use each hook's id or" >&2
  echo "doctor:   alias as $cfg spells it." >&2
  return 0
}

check_refresh_skip_hooks

# ------------------------------------------- merge_mode pr's gh token (#576)
# Under .skills/merge_mode `pr` the refresh hook opens its bump's pull request
# with gh, so it needs a token. Looking in the hook's own order, it finds one
# in its environment, then the repo .env's GH_TOKEN, then gh's stored login. With
# none it refuses before refreshing, once a day, on stderr — and until #576
# nothing else said so: the cohort's consumers sat on the default branch's
# pointer for days with every check reading healthy.
#
# The doctor cannot see the hook's environment. It usually runs in an agent
# shell that has GH_TOKEN exported per command, and a SessionStart hook
# inherits only what Claude Code itself was started with. So this shell's
# GH_TOKEN and GITHUB_TOKEN are NOT counted. The .env is read as the hook reads
# it (env_value, held to load_env's grammar), and gh's login is asked with both
# names unset. A consumer whose token lives only in the launcher's environment
# gets a warning it can ignore. Counting this shell's export would be the other
# mistake, and that one is silent.
#
# Silent unless the hook is installed and the knob reads `pr`. A knob the hook
# finds unusable is the hook's to name. Advisory in every mode, --check-only
# included, and never on REG_GAPS: a missing token is setup, not damage.

# env_value <file> <name> — <name>'s value in a .env file, parsed as data and
# never sourced: load_env's grammar (shipping-work's pre-ship.sh header), the
# last assignment winning. The refresh hook's _env_value, which a test holds
# this to.
env_value() {
  local file="$1" want="$2" line key val found=""
  if ! { [ -f "$file" ] && [ -r "$file" ]; }; then
    return 0
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    line=${line%$'\r'}
    line=${line#"${line%%[![:space:]]*}"}
    case $line in '' | \#*) continue ;; esac
    line=${line#export }
    case $line in *=*) ;; *) continue ;; esac
    key=${line%%=*} val=${line#*=}
    key=${key%"${key##*[![:space:]]}"}
    [ "$key" = "$want" ] || continue
    case $val in
      \"*\") val=${val#\"} val=${val%\"} ;;
      \'*\') val=${val#\'} val=${val%\'} ;;
    esac
    found=$val
  done <"$file" 2>/dev/null || true
  printf '%s' "$found"
}

# >>> resolve_primary: one body in nine readers (#612), held byte-identical
# by tests/structural/test_primary_checkout_copies.py. Change every copy.
#
# resolve_primary <dir>: the primary checkout of the repository at <dir>,
# where its untracked .skills/ knobs live. Prints nothing.
#   0: RP_TREE is the primary's work tree. For a bare primary RP_BARE is 1
#      and RP_TREE is <dir>'s own top level, empty when <dir> has none.
#   1: RP_ERR says what failed and what to run; RP_REASON is git's own
#      stderr, whole, which a caller that refuses aloud prints above it.
# Git is asked without an inherited GIT_DIR, GIT_WORK_TREE or GIT_COMMON_DIR:
# git exports GIT_DIR to every hook, and each of them beats -C (CR 1895).
#   1. From the primary itself (its git dir is the common dir), its own top
#      level, asked first: a --separate-git-dir store whose path ends in
#      /.git is listed as the directory above it, a work tree to git.
#   2. Else the first `git worktree list --porcelain` block. Its `bare` line
#      counts once git confirms it (the shared core.bare, read from here, as
#      a store git refuses for its owner still has; else the entry's own
#      answer): below git 2.25 a --separate-git-dir store is listed bare too.
#      Where that store is this checkout's git dir, this is the primary.
#   3. Any other entry is asked for its work tree (a submodule's through
#      core.worktree). That failing is a refusal, never a fallback (CR 1858).
# An empty top level is none: inside a git dir git 2.17 prints nothing, at
# exit 0, where later git refuses.
resolve_primary() {
  local dir=$1 dirs wt block entry gd ver
  local -a g=(env -u GIT_DIR -u GIT_WORK_TREE -u GIT_COMMON_DIR -u GIT_INDEX_FILE git -C "$dir")
  RP_TREE="" RP_BARE=0 RP_ERR="" RP_REASON=""
  dirs=$("${g[@]}" rev-parse --path-format=absolute --git-dir --git-common-dir 2>/dev/null) || dirs=""
  if [ -n "$dirs" ] && [ "${dirs%%$'\n'*}" = "${dirs#*$'\n'}" ] &&
    RP_TREE=$("${g[@]}" rev-parse --show-toplevel 2>/dev/null) && [ -n "$RP_TREE" ]; then
    return 0
  fi
  RP_TREE=""
  if ! wt=$("${g[@]}" worktree list --porcelain 2>/dev/null); then
    RP_REASON=$("${g[@]}" worktree list --porcelain 2>&1 >/dev/null) || true
    RP_REASON=${RP_REASON:-git printed no reason}
    RP_ERR="git worktree list failed in '$dir', so the primary checkout is unknown"
    return 1
  fi
  block=${wt%%$'\n\n'*}
  entry=${block%%$'\n'*}
  entry=${entry#worktree }
  case $'\n'"$block"$'\n' in
    *$'\n'bare$'\n'*)
      if [ "$("${g[@]}" config --bool core.bare 2>/dev/null)" = true ] ||
        [ "$("${g[@]}" -C "$entry" rev-parse --is-bare-repository 2>/dev/null)" = true ]; then
        RP_BARE=1
        RP_TREE=$("${g[@]}" rev-parse --show-toplevel 2>/dev/null) || RP_TREE=""
        return 0
      fi
      gd=$("${g[@]}" rev-parse --git-dir 2>/dev/null) &&
        gd=$(CDPATH='' cd -- "$dir" && CDPATH='' cd -- "$gd" && pwd -P) || gd=""
      if [ -n "$gd" ] && [ "$gd" = "$(CDPATH='' cd -- "$entry" 2>/dev/null && pwd -P)" ] &&
        RP_TREE=$("${g[@]}" rev-parse --show-toplevel 2>/dev/null) && [ -n "$RP_TREE" ]; then
        return 0
      fi
      RP_TREE=""
      ;;
  esac
  if RP_TREE=$("${g[@]}" -C "$entry" rev-parse --show-toplevel 2>/dev/null) && [ -n "$RP_TREE" ]; then
    return 0
  fi
  RP_TREE=""
  RP_REASON=$("${g[@]}" -C "$entry" rev-parse --show-toplevel 2>&1 >/dev/null) || true
  RP_REASON=${RP_REASON:-git printed no reason}
  RP_ERR="could not resolve the primary checkout's work tree from $entry"
  if [ "$("${g[@]}" -C "$entry" rev-parse --is-inside-git-dir 2>/dev/null)" = true ]; then
    RP_ERR="$RP_ERR; it is a git dir with no work tree, as a primary whose .git is a file makes it (git init --separate-git-dir), and"
    if [ "${dirs%%$'\n'*}" = --path-format=absolute ]; then
      ver=$(git --version 2>/dev/null) || ver=""
      ver=${ver#git version }
      RP_ERR="$RP_ERR git ${ver:-(unknown version)} predates 2.31, which this layout needs to tell its primary from a linked worktree: upgrade git (from a linked worktree, then run from the primary checkout)"
    else
      RP_ERR="$RP_ERR only that primary knows its work tree, so run this from the primary checkout"
    fi
  fi
  return 1
}
# <<< resolve_primary

check_pr_mode_gh_token() {
  local primary knob line words word="" count=0 env_file=".env"
  [ -e .claude/hooks/skills-submodule-update.sh ] || return 0
  # Read from the primary checkout, resolved by the block above as the
  # hook's _read_merge_mode resolves it (CR 1893, #612). A bare primary's
  # knob is this checkout's. A primary that cannot be resolved is silent
  # here, not a note: the hook then reads the knob as unusable and says so
  # itself on every run, which is the one place that failure is stated, as
  # for any other unusable knob.
  resolve_primary . || return 0
  primary=$RP_TREE
  [ "$RP_BARE" = 0 ] || [ -n "$primary" ] || return 0
  # merge_mode's grammar (docs/KNOBS.md): one word, blank lines and
  # whole-line comments ignored. Only an exact `pr` speaks here; anything
  # else the hook reads as direct or names as unusable itself.
  knob="$primary/.skills/merge_mode"
  if ! { [ -f "$knob" ] && [ -r "$knob" ]; }; then
    return 0
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    line=${line%$'\r'}
    read -r -a words <<<"$line" || true
    [ "${#words[@]}" -gt 0 ] || continue
    case ${words[0]} in \#*) continue ;; esac
    word=${words[0]}
    count=$((count + ${#words[@]}))
  done <"$knob" 2>/dev/null || true
  if [ "$count" -ne 1 ] || [ "$word" != "pr" ]; then
    return 0
  fi

  if ! command -v gh >/dev/null 2>&1; then
    echo "doctor: .skills/merge_mode is pr, so the refresh hook opens its bump's" >&2
    echo "doctor:   pull request with gh, and gh is not on this shell's PATH. Without" >&2
    echo "doctor:   it the hook refuses before refreshing, every day (#576)." >&2
    return 0
  fi
  # The primary's .env from a linked worktree, as the hook falls back; from
  # the primary itself that is the same file, named as `.env`.
  if [ ! -r "$env_file" ] && ! [ "$primary" -ef . ]; then
    env_file="$primary/.env"
  fi
  [ -z "$(env_value "$env_file" GH_TOKEN)" ] || return 0
  if env -u GH_TOKEN -u GITHUB_TOKEN GH_PROMPT_DISABLED=1 GH_NO_UPDATE_NOTIFIER=1 \
    gh auth token >/dev/null 2>&1; then
    return 0
  fi
  echo "doctor: .skills/merge_mode is pr, but the refresh hook may have no token" >&2
  echo "doctor:   for gh: $env_file sets no GH_TOKEN, and gh has no stored login." >&2
  echo "doctor:   This shell's own GH_TOKEN does not count: a SessionStart hook sees" >&2
  echo "doctor:   one only when Claude Code itself was started with it. Without a" >&2
  echo "doctor:   token the hook refuses before refreshing, every day (#576). Put" >&2
  echo "doctor:   GH_TOKEN in $env_file, or run gh auth login." >&2
  return 0
}

check_pr_mode_gh_token

# frontmatter_value <file> <key> — the value of the first `<key>:` line inside
# the file's YAML frontmatter, surrounding double quotes stripped; empty when
# absent. Not a YAML parser, deliberately: the doctor's dependency set is bash,
# git and (optionally) jq, and the override recipe writes flat `key: value`
# lines under `metadata:`, which a line scan reads exactly. Anything more
# exotic reads as absent — and an absent field is REPORTED as un-assessable
# below, never mis-assessed. Matching is prefix-exact on the key, so
# `overrides:` cannot match `override-reason:`.
frontmatter_value() {
  local file="$1" key="$2" val
  val="$(awk -v k="$key" '
    NR == 1 { if ($0 !~ /^---[[:space:]]*$/) exit; next }
    /^---[[:space:]]*$/ { exit }
    {
      line = $0
      sub(/\r$/, "", line)
      sub(/^[[:space:]]+/, "", line)
      if (index(line, k ":") == 1) {
        line = substr(line, length(k) + 2)
        sub(/^[[:space:]]+/, "", line)
        print line
        exit
      }
    }
  ' "$file")"
  val="${val%\"}"
  val="${val#\"}"
  printf '%s' "$val"
}

# The two voices of the drift check (#238), shared so every case below agrees
# about the diagnosis. Drift names both sides, the re-sync DIRECTION and the
# CHECK. Reapplying upstream changes onto the old fork instead of local deltas
# onto the new upstream text is the easy inversion, and it quietly discards
# every release between the two. The check is named here because this message
# is where an operator meets the re-sync at all, and the obvious verification
# — grep the merged file for what you expected — cannot see a local delta the
# merge dropped (#267); only a diff of the pre-merge override can, which is
# why the copy has to be taken before the merge overwrites it. Un-assessable
# is its own warning rather than a silent skip: an override nothing can
# compare is the same failure as not detecting drift at all.
#
# Both voices collect and report after the loop, for the reason FORKED and the
# content checks do: one remedy for the whole list, not one per finding. The
# remedy is the long half of each message and identical every time, so per-file
# printing buries the only lines that differ: three drifted overrides printed
# 27 lines of which 24 were the same paragraph. Un-assessable is the worse of
# the two to repeat — its likeliest cause is an uninitialized submodule, which
# makes EVERY override unassessable at once — and the per-case "why" carries
# the interpolated path, so it belongs on its own entry line rather than
# spliced into a hand-wrapped sentence.
declare -a DRIFTED=()
declare -a UNASSESSED=()
# #290's third voice. Index-aligned with it: each entry's submodule and
# recorded commit, which the report reads to settle the bump and any pin once
# per submodule (#290 CR 41, #312), and what that settling leaves to print
# under the entry — a note and a bump command, each empty under every entry of
# a submodule but the first, and the bump empty where no one pointer serves
# them all.
declare -a POINTER_BEHIND=()
declare -a POINTER_REPO=()
declare -a POINTER_REC=()
declare -a POINTER_NOTE=()
declare -a POINTER_BUMP=()
# 1 when some held submodule's note asks the operator to choose between a
# re-pin and keeping the hold — the only case the remedy's pin paragraph is for.
HOLD_TO_SETTLE=0
# 1 when some unheld submodule's entries record commits on diverged lines, so
# it gets no bump — the only case the remedy's diverged paragraph is for.
LINES_TO_SETTLE=0

# One formatter per class, so the call sites cannot word the same fact
# differently: drift is recorded from the version comparison and from the
# synced-from commit comparison, un-assessable from every cause
# references/local-overrides.md lists.
#
# Since #286 drift has ONE call site, which composes the two comparand
# descriptions — `have` from what the override records, `now` from the vendor's
# state — before handing them here. Deliberate, and the reason to keep it that
# way: the two comparisons are one finding about one override, so wording them
# apart would be the "same fact, two ways" this formatter exists to prevent,
# and a SECOND call site is how that creeps back in (CR 5).
record_override_drift() {
  local dir="$1" target="$2" have="$3" now="$4"
  DRIFTED+=("$dir overrides $target: last synced at $have, vendor now at $now")
}

record_override_unassessed() {
  local dir="$1" target="$2" why="$3"
  UNASSESSED+=("$dir overrides $target: $why")
}

# #290 — the recorded commit is AHEAD of the submodule's HEAD. Not drift, and
# deliberately not a variant of drift's wording: the two remedies are
# opposites. Drift says re-sync the override onto newer upstream text; here the
# override already carries the newer text and it is the POINTER that lags, so
# the fix is one submodule bump and no edit to the override at all. The entry
# names the submodule path because "your submodule is behind" sends a reader to
# the auto-refresh hook, when the repair is one directory.
#
# `merge --ff-only` rather than `checkout <commit>`: it only ever moves a
# pointer forwards, so a bump run against a pointer that has since passed its
# commit is a no-op rather than a step back — `checkout` would leave it
# wherever the command pointed. That is NOT what makes several overrides of one
# vendor safe, which this comment used to claim ("any order … ends at the
# newer"): their recorded commits need not lie on one line of history, and no
# fast-forward reaches two lines (#312). The bump is settled per submodule at
# report time instead: see settle_pointer_entries.
#
# A pinned submodule changes the remedy (#290 CR 13). The bump alone ends a
# hold the operator took on purpose — an experiment's control arm, a
# known-good release — and the auto-refresh hook then reports pin drift at
# every session, because a pin holds the recorded pointer still but cannot
# move it back. So a held entry says so and offers the two repairs that keep
# pin and pointer agreeing: re-pin the line to the recorded commit before the
# bump, or keep the hold and bring the override down to the pinned commit.
record_override_pointer_behind() {
  local dir="$1" target="$2" repo_dir="$3" rec="$4" head="$5" changed="$6"
  POINTER_BEHIND+=("$dir overrides $target: synced from commit $rec, AHEAD of the checkout of $repo_dir at $head ($changed differs between the two)")
  POINTER_REPO+=("$repo_dir")
  POINTER_REC+=("$rec")
}

# settle_pointer_entries — fills POINTER_BUMP and POINTER_NOTE, one of each
# per submodule, and sets HOLD_TO_SETTLE and LINES_TO_SETTLE (#290 CR 41,
# #312).
#
# Per SUBMODULE, not per entry, because a pointer is one commit per submodule
# and a pin one line. Both used to be settled entry by entry. Two overrides of
# one vendor at different recorded commits got a bump each; where the two lay
# on one line the second was redundant, and where they lay on diverged lines —
# overrides re-synced from different vendor branches, a history rewritten
# between two syncs, a fork — whichever ran second failed, and left its
# override reading as diverged from the pointer (#312). Held, they also got two
# re-pin lines for the one pin line, contradicting each other: followed entry
# by entry they left whichever came last, and when that was the older commit
# the bumps still took the pointer to the newer — the pin drift the note exists
# to prevent (#290 CR 41).
#
# So both name the TIP, the recorded commit every other one of that
# submodule's entries is an ancestor of: one bump reaches it, and it is the
# one re-pin. Where no entry is that (commits on diverged lines, or an
# ancestry git could not answer), no single pointer serves them all, so NO
# bump is printed: an unheld submodule's note says to put its overrides on one
# line first, and a held one's offers only the hold.
#
# The pin is RESOLVED, never compared as text: the state the note's own
# first repair produces — the line re-pinned to the recorded commit, the bump
# not yet run — used to read "re-pin that line to <the commit it names>" and
# "a bump alone ends that hold", when there the bump is what puts the hold
# into effect. A pin that resolves to the tip gets a note saying so, which
# asks for no choice. One that resolves to nothing (a typo, a ref not
# fetched) is compared as unequal: the choice is still the operator's.
settle_pointer_entries() {
  local i j k repo pin pin_file tip n pin_sha tip_sha these
  pin_file="$(skills_pin_file)"
  POINTER_NOTE=()
  POINTER_BUMP=()
  HOLD_TO_SETTLE=0
  LINES_TO_SETTLE=0
  for i in "${!POINTER_BEHIND[@]}"; do
    POINTER_NOTE[i]=""
    POINTER_BUMP[i]=""
    repo="${POINTER_REPO[$i]}"
    # Under the first of the submodule's entries only.
    for j in "${!POINTER_BEHIND[@]}"; do
      [ "$j" -lt "$i" ] || break
      [ "${POINTER_REPO[$j]}" != "$repo" ] || continue 2
    done
    tip=""
    n=0
    for j in "${!POINTER_BEHIND[@]}"; do
      [ "${POINTER_REPO[$j]}" = "$repo" ] || continue
      n=$((n + 1))
      [ -z "$tip" ] || continue
      for k in "${!POINTER_BEHIND[@]}"; do
        # Every commit contains itself, so a lone entry is its own tip without
        # asking git — which could otherwise fail and leave it with no bump.
        [ "$k" != "$j" ] || continue
        [ "${POINTER_REPO[$k]}" = "$repo" ] || continue
        git -C "$repo" merge-base --is-ancestor "${POINTER_REC[$k]}" "${POINTER_REC[$j]}" 2>/dev/null ||
          continue 2
      done
      tip="${POINTER_REC[$j]}"
    done
    [ -z "$tip" ] || POINTER_BUMP[i]="git -C $repo merge --ff-only $tip"
    these="the $n overrides of $repo listed here"
    pin="$(skills_pin_for "$pin_file" "$repo")"
    if [ -z "$pin" ]; then
      if [ -z "$tip" ]; then
        LINES_TO_SETTLE=1
        POINTER_NOTE[i]="none of the commits $these record can be shown to contain the others, so no one pointer serves them all and no bump is printed — re-sync them onto one line of the vendor's history first"
      elif [ "$n" -gt 1 ]; then
        POINTER_NOTE[i]="one bump serves $these: $tip, the newest commit they record, contains the others"
      fi
      continue
    fi
    if [ -z "$tip" ]; then
      HOLD_TO_SETTLE=1
      POINTER_NOTE[i]="pinned at $pin by $pin_file, but none of the commits $these record can be shown to contain the others, so no single re-pin serves them all and no bump is printed — keep the hold and re-sync each of them to $pin instead"
      continue
    fi
    pin_sha="$(git -C "$repo" rev-parse --verify --quiet "$pin^{commit}" 2>/dev/null || true)"
    tip_sha="$(git -C "$repo" rev-parse --verify --quiet "$tip^{commit}" 2>/dev/null || true)"
    if [ -n "$pin_sha" ] && [ "$pin_sha" = "$tip_sha" ]; then
      if [ "$n" -gt 1 ]; then
        POINTER_NOTE[i]="pinned at $pin by $pin_file, which already names $tip, the newest commit $these record — the one bump, to it, completes the hold rather than ending it"
      else
        POINTER_NOTE[i]="pinned at $pin by $pin_file, which already names this commit — the bump completes the hold rather than ending it"
      fi
    elif [ "$n" -gt 1 ]; then
      HOLD_TO_SETTLE=1
      POINTER_NOTE[i]="pinned at $pin by $pin_file — re-pin that line to \"$repo $tip\", the newest commit $these record and the one bump's target, before the bump, or keep the hold and re-sync each of them to $pin instead"
    else
      HOLD_TO_SETTLE=1
      POINTER_NOTE[i]="pinned at $pin by $pin_file — re-pin that line to \"$repo $tip\" before the bump, or keep the hold and re-sync the override to $pin instead"
    fi
  done
}

# skills_pin_file — the pin file the auto-refresh hook reads, resolved the
# way it resolves it: $SKILLS_PIN_FILE, then .skills/skills-pin (the hook's
# PIN_FILE; docs/KNOBS.md). A relative path means the repo root in both, the
# hook running from there and this script having cd'd to it. An absent file
# means no pins, as it does there.
skills_pin_file() {
  printf '%s' "${SKILLS_PIN_FILE:-.skills/skills-pin}"
}

# skills_pin_for <pin-file> <submodule-path> — the commit-ish that file pins
# the submodule at, as written, or nothing. Read with the hook's grammar: a
# `#` starts a comment anywhere on the line, blank lines are skipped, and only
# a line of exactly two words is an entry — a malformed one pins nothing (the
# hook refuses the whole refresh over it and says so itself). A pin file that
# cannot be read pins nothing here either: this only words advice.
skills_pin_for() {
  local file="$1" path="$2"
  [ -f "$file" ] || return 0
  awk -v p="$path" '
    { sub(/\r$/, ""); sub(/#.*/, "") }
    NF == 2 && $1 == p { print $2; exit }
  ' "$file" 2>/dev/null || true
}

# override_ancestry <repo_dir> <commit> — which side of the symmetric synced-from
# diff moved, printed as one word: `behind` (the commit is an ancestor of the
# vendor's HEAD — the override fell behind), `ahead` (HEAD is an ancestor of the
# commit — the pointer is behind the override), `diverged` (neither), or
# `error` (git could not answer).
#
# Equal commits read `behind`, which never reaches a report: the diff that
# calls this has already found the two trees different.
override_ancestry() {
  local repo_dir="$1" rec="$2" rc=0
  # --is-ancestor: 0 yes, 1 no, anything else an error — which must not be
  # read as "no" and fall through to a verdict it did not earn.
  git -C "$repo_dir" merge-base --is-ancestor "$rec" HEAD 2>/dev/null || rc=$?
  case "$rc" in
    0) echo behind; return 0 ;;
    1) ;;
    *) echo error; return 0 ;;
  esac
  rc=0
  git -C "$repo_dir" merge-base --is-ancestor HEAD "$rec" 2>/dev/null || rc=$?
  case "$rc" in
    0) echo ahead ;;
    1) echo diverged ;;
    *) echo error ;;
  esac
}

# version_order <a> <b> — how version <a> stands to <b>, as one word: `older`,
# `newer`, `same`, or `unordered` when either is not dotted numbers (a leading
# v allowed). The version stamps' own direction, for when they are the only
# verdict left (#290 CR 3): unequal stamps used to be drift whichever way they
# differed, so an override synced from a release its pointer has not reached
# yet — 1.5 over a checkout at 1.4 — got the re-sync remedy, onto older text.
#
# Field by field as numbers, never as strings: 1.14 is newer than 1.4, and the
# library ships both. Not `sort -V`, which a stock macOS host lacks. A field
# past 18 digits is `unordered` rather than an arithmetic overflow, and so is
# anything else that is not plainly a number — a stamp nobody can order is
# reported as such, never guessed at.
version_order() {
  local a="${1#[vV]}" b="${2#[vV]}" x y
  case "$a" in ''|.*|*.|*..*|*[!0-9.]*) echo unordered; return 0 ;; esac
  case "$b" in ''|.*|*.|*..*|*[!0-9.]*) echo unordered; return 0 ;; esac
  while [ -n "$a$b" ]; do
    x="${a%%.*}" y="${b%%.*}"
    case "$a" in *.*) a="${a#*.}" ;; *) a="" ;; esac
    case "$b" in *.*) b="${b#*.}" ;; *) b="" ;; esac
    # Leading zeros off, so the arithmetic below never reads a field as octal;
    # a field one side lacks, or one of zeros, is 0.
    x="${x#"${x%%[!0]*}"}" y="${y#"${y%%[!0]*}"}"
    x="${x:-0}" y="${y:-0}"
    if [ "${#x}" -gt 18 ] || [ "${#y}" -gt 18 ]; then
      echo unordered
      return 0
    fi
    if [ "$x" -lt "$y" ]; then
      echo older
      return 0
    elif [ "$x" -gt "$y" ]; then
      echo newer
      return 0
    fi
  done
  echo same
}

report_drifted_overrides() {
  local i
  echo "doctor: an override has fallen behind its vendor:" >&2
  for i in "${!DRIFTED[@]}"; do
    echo "  ${DRIFTED[$i]}" >&2
  done
  echo "doctor: copy each override aside BEFORE merging, then re-sync by" >&2
  echo "doctor: reapplying the local deltas onto the newer upstream text —" >&2
  echo "doctor: never upstream changes onto the old fork — and bump the" >&2
  echo "doctor: override's version: AND synced-from: to what was just" >&2
  echo "doctor: synced — a synced-from: left at the old commit re-reports" >&2
  echo "doctor: the drift you just paid down." >&2
  echo "doctor: Last, diff that copy against the merged file and account for" >&2
  echo "doctor: every removed line: a presence-only check cannot see a local" >&2
  echo "doctor: delta the merge dropped. Advisory: nothing is auto-merged." >&2
}

report_pointer_behind_overrides() {
  local i
  settle_pointer_entries
  echo "doctor: an override is AHEAD of its submodule pointer — the override is" >&2
  echo "doctor: not behind, the pointer is:" >&2
  for i in "${!POINTER_BEHIND[@]}"; do
    echo "  ${POINTER_BEHIND[$i]}" >&2
    [ -z "${POINTER_NOTE[$i]}" ] || echo "    ${POINTER_NOTE[$i]}" >&2
    [ -z "${POINTER_BUMP[$i]}" ] || echo "    ${POINTER_BUMP[$i]}" >&2
  done
  echo "doctor: bump only that submodule pointer, with the one command printed for" >&2
  echo "doctor: it — to the newest commit any of its entries records — then" >&2
  echo "doctor: \`git add\` the submodule path and commit it. Do NOT re-sync or edit" >&2
  echo "doctor: the override: it already carries the newer text, and reapplying" >&2
  echo "doctor: its deltas onto the pointer's older text would undo that sync." >&2
  echo "doctor: Advisory: nothing is changed for you." >&2
  if [ "$LINES_TO_SETTLE" = "1" ]; then
    # The one case the paragraph above is wrong about: no command is printed,
    # because the one each entry would have got fails for all but the first
    # to run (#312). "Cannot be shown", as the entry's note says, because an
    # ancestry git could not answer lands here too (CR 8).
    echo "doctor: Except where an entry prints no bump: the commits its submodule's" >&2
    echo "doctor: entries record cannot be shown to lie on one line, so no pointer is" >&2
    echo "doctor: known to contain them all. Re-sync those overrides onto one line" >&2
    echo "doctor: first — onto a commit one of them records, or one descending from" >&2
    echo "doctor: each — their text, version: and synced-from: all; the next run then" >&2
    echo "doctor: prints the one bump." >&2
  fi
  [ "$HOLD_TO_SETTLE" = "1" ] || return 0
  # "Where an entry shows one": on diverged lines the note offers no re-pin,
  # and this paragraph used to offer it "as shown" beneath it (#290 CR 67).
  echo "doctor: Except where an entry offers to keep the hold: a bump alone ends it," >&2
  echo "doctor: and the auto-refresh hook then reports pin drift at every session." >&2
  echo "doctor: Either re-pin the line where the entry shows one and commit the pin" >&2
  echo "doctor: file with the pointer, or keep the hold and re-sync each override to" >&2
  echo "doctor: the pinned commit instead — its text, version: and synced-from: —" >&2
  echo "doctor: with the pointer at the pinned commit." >&2
}

report_unassessed_overrides() {
  local i
  echo "doctor: an override's drift cannot be assessed:" >&2
  for i in "${!UNASSESSED[@]}"; do
    echo "  ${UNASSESSED[$i]}" >&2
  done
  echo "doctor: an override nothing can compare is the same failure as not" >&2
  echo "doctor: detecting drift at all (#238)." >&2
}

# #260 — version equality is a check on the STAMP, not on the content.
#
# #238's detector catches an override that has fallen BEHIND. It cannot catch
# divergence AT THE SAME VERSION, and #63 was reintroduced a second time through
# that opening: CannObserv/cannabis.observer-wordpress' shipping-work-php
# override recorded `version: "1.1"` against a vendor also at 1.1 — the doctor
# exited 0, correctly by its own contract — while its Step 1 had replaced
# upstream's `bash "<SKILL_SCRIPTS>/pre-ship.sh"` with `bash scripts/pre-ship.sh`
# for all six scripts. The stamp was honest; the content diverged underneath it.
# `version:` records the vendor version last synced from, and the failure mode
# is not "someone forgot to bump it" — it is "someone synced from 1.1 and, in
# the same edit, replaced upstream text with something worse".
#
# Divergence is also the EXPECTED state: an override exists to differ, so a
# check cannot simply diff and warn on any difference. What can be checked is a
# vendor's own claim about which fragments are not optional. Upstream fences
# those in its SKILL.md:
#
#   <!-- skill:required -->
#   ```bash
#   …the fragment…
#   ```
#
# The marker arms the fenced block that FOLLOWS it, and only a fenced block —
# prose gets legitimately reworded, and a fence is exactly delimited, so a
# fragment check over prose would flag every honest edit. An override must carry
# each armed block; anything else in the file is the override's own business.
#
# Compared whitespace-insensitively, because reflowing a code block is not
# dropping it. Absent a fence anywhere in the vendor file, this contributes
# nothing and says nothing: an upstream that marks nothing required is making no
# claim, which is different from an override that satisfies every claim made.
#
# #265 — the marker may name the fragment:
#
#   <!-- skill:required id=skill-scripts -->
#
# because an override can omit a fragment ON PURPOSE and the check had no way to
# hear that. A CannObserv/cli override of using-git-worktrees ships no scripts/
# at all — the project fixes the worktree root and enforces it from its own
# script — so the <SKILL_SCRIPTS> resolution loop resolves nothing there. Both
# offered remedies made that file worse: pasting the fragment back in puts a
# fence that cannot succeed into a skill file, which is the #63 shape arriving
# through the remedy, and "drop the override for per-file symlinks" has nothing
# to apply to when the whole delta IS SKILL.md. Meanwhile the check was already
# satisfiable by dead text — it is a whole-file substring search, so pasting the
# block under a "not used here" heading silenced it. The declaration is the
# honest version of that move, and check_silent_forks' .skills/forked-ok is the
# same escape hatch one check away.
#
# The id is what keeps the declaration from becoming a blanket mute: a
# declaration names the ONE fragment it excuses, so a fragment armed in a later
# release still reports against a file that already carries one. An un-idded
# marker cannot be declared at all — its vendor adds an id first. Each line is
# "<id>\t<fragment>", tab-delimited because the fragment is whitespace-collapsed
# and so can contain no tab of its own.
# The one arming form, shared with malformed_markers below so the two cannot
# drift into disagreeing about what a marker is.
MARKER_RE='^[[:space:]]*<!--[[:space:]]*skill:required([[:space:]]+id=[A-Za-z0-9][A-Za-z0-9._-]*)?[[:space:]]*-->[[:space:]]*$'

# #265 CR round 2 — code-fence bookkeeping, shared by both scanners for the
# same reason MARKER_RE is: they answer the same question about the same file.
#
# Each tracked fences only far enough for its own job, and a marker inside a
# FENCED EXAMPLE was live text to both. A vendor SKILL.md documenting this very
# convention therefore armed a fragment nobody claimed — every override of it
# was told it had dropped the sample — and a "never write this" note showing the
# malformed form was reported as committing it. Both are the shape #260 CR round
# 1 already paid for once: the false positive landing on the most careful file
# there is.
#
# The fence is keyed on its FULL RUN, and closes on a run of the same character
# at least as long, alone on its line — CommonMark's rule, and the only one
# under which a ```` block quoting ``` is not cut short at the quote.
AWK_FENCE='
  function fence_run(line,   t) {
    t = line
    sub(/^[[:space:]]*/, "", t)
    if (match(t, /^`+/) || match(t, /^~+/)) return substr(t, RSTART, RLENGTH)
    return ""
  }
  # 3 = this line opened a fence, 2 = closed one, 1 = inside one, 0 = outside.
  function fence_scan(line,   run) {
    run = fence_run(line)
    if (incode) {
      if (run != "" \
          && substr(run, 1, 1) == substr(openfence, 1, 1) \
          && length(run) >= length(openfence) \
          && line ~ ("^[[:space:]]*" run "[[:space:]]*$")) {
        incode = 0
        return 2
      }
      return 1
    }
    if (length(run) >= 3) {
      incode = 1; openfence = run; openline = NR; opentext = line
      return 3
    }
    return 0
  }
'

required_fragments() {
  awk -v marker="$MARKER_RE" "$AWK_FENCE"'
    {
      state = fence_scan($0)
      # A fence opens: it is the armed block only if a marker armed before it.
      if (state == 3) { if (armed) { infence = 1; buf = "" } next }
      if (state == 2) {
        if (infence) {
          infence = 0; armed = 0
          gsub(/[[:space:]]+/, " ", buf)
          sub(/^ /, "", buf); sub(/ $/, "", buf)
          if (buf != "") printf "%s\t%s\n", fid, buf
          fid = ""
        }
        next
      }
      if (state == 1) { if (infence) buf = buf " " $0; next }
      # Outside every fence, which is the only place a marker is a claim rather
      # than an example. A second marker before any fence just re-arms.
      if ($0 ~ marker) {
        armed = 1
        fid = ""
        if (match($0, /id=[A-Za-z0-9][A-Za-z0-9._-]*/)) {
          fid = substr($0, RSTART + 3, RLENGTH - 3)
        }
        next
      }
      # An armed marker followed by prose rather than a fence is a malformed
      # mark, not a licence to claim the next fence further down the file.
      if (armed && $0 !~ /^[[:space:]]*$/) { armed = 0; fid = "" }
    }
  ' "$1"
}

# #265 CR round 1 — a marker that misses the arming form arms NOTHING, and the
# silence is total: the vendor's strongest claim about its own file degrades
# into a comment, and neither side is told. `id=` with no slug after it,
# `id=two words`, a stray attribute — the id syntax #265 added is the reason
# there are now more ways to write one wrong, and this repo's suite can only
# hold its OWN markers.
#
# Only a line OUTSIDE every code fence that OPENS with `<!--` counts as an
# attempt, so neither a SKILL.md discussing the convention mid-sentence nor one
# showing the wrong form inside a fenced example is accused of malforming one.
malformed_markers() {
  awk -v marker="$MARKER_RE" "$AWK_FENCE"'
    {
      if (fence_scan($0) != 0) next
      if ($0 ~ /^[[:space:]]*<!--/ && $0 ~ /skill:required/ && $0 !~ marker) {
        printf "%d\t%s\n", NR, $0
      }
    }
  ' "$1"
}

# #265 CR round 3 — a fence with no closing line runs to EOF, which is
# CommonMark's rule and therefore the right parse of a wrong file. What is not
# right is losing what that swallows in silence: in a vendor, every
# <!-- skill:required --> below the open fence is inert, so a guarantee is gone
# to a missing line and nothing says so; in an override, the mirror — prose
# below it is read as an instruction to execute.
#
# The END of the file is the only place this is DECIDABLE, and the check claims
# no more than that. A marker sitting inside a fence is textually identical
# whether it was quoted as an example (which #265 CR round 2 made deliberately
# inert) or swallowed by a fence someone failed to close mid-file; nothing can
# separate the two, and guessing would either re-arm every documented sample or
# accuse every honest one. A file that ENDS inside a fence is not ambiguous.
unclosed_fence() {
  awk "$AWK_FENCE"'
    { fence_scan($0) }
    END { if (incode) printf "%d\t%s\n", openline, opentext }
  ' "$1"
}

# The whole file as one whitespace-collapsed line, so a fragment match is
# insensitive to line wrapping and indentation and nothing else.
#
# Joined first and collapsed ONCE at the end, not per line. Collapsing each line
# before appending leaves an indented line contributing its own leading space
# next to the joining one, so every re-indented block in the override missed a
# fragment that was verbatim apart from its indentation — a whitespace-sensitive
# check wearing a whitespace-insensitive one's clothes.
flatten_md() {
  awk '
    { flat = flat " " $0 }
    END {
      gsub(/[[:space:]]+/, " ", flat)
      sub(/^ /, "", flat); sub(/ $/, "", flat)
      print flat
    }
  ' "$1"
}

# Output channels for the three content checks, at top scope for the same reason
# FORKED is: one remedy block for the whole list, not one per finding. The two
# drift voices have their own channels — DRIFTED and UNASSESSED, declared beside
# the reporters that drain them — so this block is three of five, not the list.
declare -a MISSING_FRAGMENT=()
declare -a MISSING_FRAGMENT_ID=()
declare -a MISSING_FRAGMENT_TEXT=()
declare -a BARE_SCRIPT_PATH=()
declare -a BARE_SCRIPT_UNRESOLVED=()
declare -a STALE_DECLARATION=()
declare -a MALFORMED_MARKER=()
declare -a UNCLOSED_FENCE=()
# Vendor files already scanned, so two overrides of one target report its
# markers once. Space-delimited, matched whole, like FORK_EXEMPT_NAMES.
MALFORMED_SEEN=" "

report_missing_fragments() {
  local i
  echo "doctor: an override omits text its vendor marks as required:" >&2
  for i in "${!MISSING_FRAGMENT[@]}"; do
    echo "  ${MISSING_FRAGMENT[$i]}" >&2
    echo "      missing (${MISSING_FRAGMENT_ID[$i]}): ${MISSING_FRAGMENT_TEXT[$i]}" >&2
  done
  echo "doctor: upstream fences these with <!-- skill:required id=… --> as" >&2
  echo "doctor: dropping one reintroduces a fixed failure. An override is" >&2
  echo "doctor: SUPPOSED to differ, so this is not a diff — it is the small" >&2
  echo "doctor: set the vendor says is not optional, and a version: stamp" >&2
  echo "doctor: cannot see it: #63 came back a second time under a version" >&2
  echo "doctor: that matched exactly (#260). Re-sync the fragment. If it" >&2
  echo "doctor: genuinely cannot apply here — the override ships none of the" >&2
  echo "doctor: scripts the block resolves, say — declare that rather than" >&2
  echo "doctor: pasting back a fence that cannot run (#265):" >&2
  echo "doctor:   metadata:" >&2
  echo "doctor:     omits-required: \"<id>: why it cannot apply here\"" >&2
  echo "doctor: naming the id printed above. A declaration excuses that one" >&2
  echo "doctor: fragment, so a newly armed one still reports; one printed as" >&2
  echo "doctor: 'no id' cannot be declared until its vendor names it." >&2
  echo "doctor: Advisory: nothing is changed for you." >&2
}

# #265 — a declaration that excuses nothing is worse than no declaration: it
# reads, to the next person, as a decision already taken. The two ways to get
# there are a vendor that renamed or dropped the fragment since the line was
# written, and an override that has since re-synced the fragment it excuses.
# Both leave a mute in the frontmatter with nothing under it.
report_stale_declarations() {
  local i
  echo "doctor: an override's omits-required: excuses nothing:" >&2
  for i in "${!STALE_DECLARATION[@]}"; do
    echo "  ${STALE_DECLARATION[$i]}" >&2
  done
  echo "doctor: the declaration names the id on a vendor's <!-- skill:required" >&2
  echo "doctor: id=<slug> --> marker, then the reason after a colon:" >&2
  echo "doctor:   omits-required: \"skill-scripts: this project ships none\"" >&2
  echo "doctor: A line matching no armed fragment still reads as a decision" >&2
  echo "doctor: taken while excusing nothing, and the next fragment the vendor" >&2
  echo "doctor: arms will not be covered by it either (#265). Correct the id," >&2
  echo "doctor: or drop the line. Advisory: nothing is changed for you." >&2
}

report_malformed_markers() {
  local i
  echo "doctor: a vendor marks a fragment required in a form that arms" >&2
  echo "doctor: nothing, so the claim is not checked against any override:" >&2
  for i in "${!MALFORMED_MARKER[@]}"; do
    echo "  ${MALFORMED_MARKER[$i]}" >&2
  done
  echo "doctor: write it exactly, naming the fragment:" >&2
  echo "doctor:   <!-- skill:required id=<slug> -->" >&2
  echo "doctor: The bare <!-- skill:required --> also arms, but a consumer for" >&2
  echo "doctor: whom that fragment cannot apply then has no way to declare it" >&2
  echo "doctor: — the id is what a declaration names (#265). Anything else is" >&2
  echo "doctor: a comment: the block it meant to arm is compared against" >&2
  echo "doctor: nothing, and nothing said so until now. The file is the" >&2
  echo "doctor: VENDOR'S — fix it upstream, or report it there; a consumer" >&2
  echo "doctor: cannot repair a claim it does not own. Advisory." >&2
}

report_unclosed_fences() {
  local i
  echo "doctor: a file ends inside a code fence, so everything below the" >&2
  echo "doctor: fence is read as code:" >&2
  for i in "${!UNCLOSED_FENCE[@]}"; do
    echo "  ${UNCLOSED_FENCE[$i]}" >&2
  done
  echo "doctor: in a vendor that makes every <!-- skill:required --> marker" >&2
  echo "doctor: below it inert — a guarantee lost to a missing line, and no" >&2
  echo "doctor: override is checked against it. In an override it is the" >&2
  echo "doctor: mirror: prose below the fence reads as an instruction to" >&2
  echo "doctor: execute. An unclosed fence runs to the end of the file, so" >&2
  echo "doctor: the parse is right and the file is wrong (#265): close the" >&2
  echo "doctor: fence. Advisory: nothing is changed for you." >&2
}

report_bare_script_paths() {
  local i
  echo "doctor: an override tells an agent to run a script by a path that" >&2
  echo "doctor: resolves from nowhere:" >&2
  for i in "${!BARE_SCRIPT_PATH[@]}"; do
    echo "  ${BARE_SCRIPT_PATH[$i]}" >&2
    # Only when the line carries more than one invocation: there the finding is
    # about a path the reader cannot pick out, and the exemption below reads as
    # if it had covered the whole line (#265 CR round 2).
    [ -z "${BARE_SCRIPT_UNRESOLVED[$i]}" ] ||
      echo "      unresolved: ${BARE_SCRIPT_UNRESOLVED[$i]}" >&2
  done
  echo "doctor: the agent's cwd is the PROJECT root, and a skill's scripts/" >&2
  echo "doctor: ships inside the skill — so 'bash scripts/X.sh' fails with" >&2
  echo "doctor: 'No such file or directory' (#63). A script that cd's to" >&2
  echo "doctor: 'git rev-parse --show-toplevel' does not fix this: that" >&2
  echo "doctor: resolves the root it OPERATES on, not the path bash uses to" >&2
  echo "doctor: OPEN the file. Use the resolved placeholder form instead:" >&2
  echo "doctor:   bash \"<X.sh>\"   (the path the resolution block printed, #301)" >&2
  echo "doctor: A path that EXISTS at the project root is the project's own" >&2
  echo "doctor: script, not the skill's, and is not listed here (#266)." >&2
  echo "doctor: The vendor's own suite gates this; nothing gated a consumer's" >&2
  echo "doctor: override until #260. Advisory: nothing is changed for you." >&2
}

# Both content checks for one override, run whatever the version stamps say —
# which is the point: the two occurrences of #63 differed only in whether the
# stamp had been kept honest, and the second one had.
check_override_content() {
  local dir="$1" target="$2" vendor_md="$3" md="$4"
  local flat line fid frag label decl ids reason declared armed excused tok
  local n rest paths text unresolved
  local invalid unknown unknown_n carried seen declared_n
  local -a toks=()
  local -a plist=()
  # Findings already on the channel from earlier overrides. A declaration that
  # is broken in more than one way is one finding, not a pile: the missing
  # warrant is only worth saying when the ids themselves are sound.
  local before="${#STALE_DECLARATION[@]}"

  # #265 — the override's declaration, parsed before the fragments it excuses.
  # Grammar: "<id>[, <id>…]: <why>". Ids FIRST, because frontmatter_value reads
  # a single line and a reason long enough to be worth writing gets folded
  # across two — the ids stay parseable, the tail of the prose is for people.
  # A declaration with no reason is honoured and reported: the ids are what the
  # check needs, and an unexplained mute is the thing that rots.
  declared=" "
  decl="$(frontmatter_value "$md" omits-required)"
  if [ -n "$decl" ]; then
    ids="${decl%%:*}"
    reason=""
    [ "$ids" != "$decl" ] && reason="${decl#*:}"
    reason="${reason#"${reason%%[![:space:]]*}"}"
    IFS=', ' read -r -a toks <<<"$ids"
    invalid=""
    for tok in ${toks[@]+"${toks[@]}"}; do
      [ -n "$tok" ] || continue
      # A fragment id is a slug. Validating rejects the shapes that would
      # otherwise be matched as one — a stray quote, a glob, half a sentence.
      case "$tok" in
        *[!A-Za-z0-9._-]*)
          invalid="${invalid:+$invalid, }$tok"
          continue
          ;;
      esac
      declared="$declared$tok "
    done
    # One line for the whole value, not one per token: a declaration written as
    # prose splits into a word per finding, and the reader learns to skim
    # (#265 CR round 1).
    if [ -n "$invalid" ]; then
      STALE_DECLARATION+=("$dir/SKILL.md: omits-required: names what is not a fragment id: $invalid")
    fi
    if [ "$declared" = " " ] && [ -z "$invalid" ]; then
      STALE_DECLARATION+=("$dir/SKILL.md: omits-required: \"$decl\" names no id before its colon")
    fi
  fi

  flat="$(flatten_md "$md")"
  armed=" "
  excused=" "
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    fid="${line%%$'\t'*}"
    frag="${line#*$'\t'}"
    [ -n "$frag" ] || continue
    [ -n "$fid" ] && armed="$armed$fid "
    # Quoted inside the pattern, so every glob character in the fragment is
    # matched literally — a required block is code, and code is full of them.
    case "$flat" in *"$frag"*) continue ;; esac
    if [ -n "$fid" ]; then
      case "$declared" in
        *" $fid "*) excused="$excused$fid "; continue ;;
      esac
    fi
    label="no id"
    [ -n "$fid" ] && label="id=$fid"
    MISSING_FRAGMENT+=("$dir/SKILL.md (overrides $target)")
    MISSING_FRAGMENT_ID+=("$label")
    MISSING_FRAGMENT_TEXT+=("$(printf '%.100s' "$frag")…")
  done <<EOF
$(required_fragments "$vendor_md")
EOF

  # A declared id that excused nothing — see report_stale_declarations. Checked
  # after the fragments rather than during, because "the override carries that
  # fragment" is only knowable once every armed block has been looked for.
  unknown=""
  unknown_n=0
  carried=""
  declared_n=0
  seen=" "
  for tok in ${toks[@]+"${toks[@]}"}; do
    [ -n "$tok" ] || continue
    case "$declared" in *" $tok "*) ;; *) continue ;; esac
    # A repeated id is one declaration, however many times it is written.
    case "$seen" in *" $tok "*) continue ;; esac
    seen="$seen$tok "
    declared_n=$((declared_n + 1))
    case "$armed" in
      *" $tok "*)
        case "$excused" in
          *" $tok "*) ;;
          *) carried="${carried:+$carried, }$tok" ;;
        esac
        ;;
      *) unknown="${unknown:+$unknown, }$tok"; unknown_n=$((unknown_n + 1)) ;;
    esac
  done
  if [ -n "$unknown" ]; then
    STALE_DECLARATION+=("$dir/SKILL.md: id=$unknown — the vendor arms no such fragment")
    # Nothing matched, and there is more than one token: the likeliest cause is
    # a reason written where the ids go, which splits into a word per id.
    if [ "$unknown_n" -eq "$declared_n" ] && [ "$unknown_n" -gt 1 ]; then
      STALE_DECLARATION+=("      (a reason written before the colon parses as ids — the grammar is \"<id>[, <id>…]: <why>\")")
    fi
  fi
  if [ -n "$carried" ]; then
    STALE_DECLARATION+=("$dir/SKILL.md: id=$carried — already carried by the override")
  fi
  if [ -n "$decl" ] && [ -z "$reason" ] && [ "$declared" != " " ] \
    && [ "${#STALE_DECLARATION[@]}" -eq "$before" ]; then
    STALE_DECLARATION+=("$dir/SKILL.md: omits-required: \"$decl\" carries no reason after the id")
  fi

  # The #63 shape itself, checked directly rather than only through a fence.
  # It costs the vendor nothing to mark, and this catches it in an override of
  # a skill whose upstream marks nothing at all — which is every vendor that
  # has not adopted the fence yet, and the state the report arrived from.
  #
  # INSIDE A FENCED CODE BLOCK ONLY, which is where both occurrences of #63
  # lived and where the string is an instruction to execute. A whole-file grep
  # flagged prose that WARNS against the pattern — an override carrying
  # upstream's own "never write `bash scripts/X.sh`" note was reported as
  # committing it. That lands the false positive on the most careful override
  # there is, and a brand-new advisory detector that cries wolf on its first
  # encounter is one operators learn to skim.
  #
  # #266 — and NOT when the named path exists at the project root, because
  # `scripts/` there is also where a consumer keeps its OWN scripts and the
  # check read both as the skill's. CannObserv/cli's override names
  # `scripts/setup-worktree.sh`, a project-owned script committed at that repo's
  # root, from a step that has just cd'd into a worktree — correct as written,
  # reported anyway, and with no correct substitution to offer, since
  # <SKILL_SCRIPTS> resolves to a skill directory and that override ships no
  # scripts/ at all. The doctor's cwd is the project root, so the
  # distinguishing fact is directly testable and precise in both directions: a
  # skill's scripts/X.sh does not exist at the project root, so #63's shape
  # still reports; a project's does, so a correct instruction stays quiet. It
  # also covers the copy the vendor already blesses — using-git-worktrees says
  # "a project-local scripts/ copy wins if one exists", which is a consumer copy
  # this check would have flagged the moment anyone spelled it out.
  #
  # It makes the check state-dependent — delete the project script later and the
  # line starts reporting — and that is the right signal rather than a cost: the
  # instruction really did break, and a declared exemption would have gone on
  # asserting a file that is no longer there.
  #
  # `N\tpaths\ttext` from awk, split here rather than glued into one string: the
  # fork and seam reports print copy-pasteable `path:line` locators, and
  # `path: N:` was neither.
  #
  # EVERY invocation on the line, not just the first (#265 CR round 1). A single
  # match per line meant the exemption was line-scoped where the instruction is
  # what it judges: `bash scripts/present.sh && bash scripts/absent.sh` was
  # decided entirely by `present.sh`, so a project-owned script at the head of a
  # line silently laundered a broken one behind it — a false negative this
  # exemption INTRODUCED, since the line reported unconditionally before it.
  # The line is reported once if any of its paths resolves nowhere.
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    n="${line%%$'\t'*}"
    rest="${line#*$'\t'}"
    paths="${rest%%$'\t'*}"
    text="${rest#*$'\t'}"
    # read -a rather than word splitting: a path is unquoted here and a fenced
    # `scripts/*.sh` would otherwise be expanded against the project tree.
    IFS=' ' read -r -a plist <<<"$paths"
    unresolved=""
    for path in ${plist[@]+"${plist[@]}"}; do
      [ -f "$path" ] || unresolved="${unresolved:+$unresolved, }$path"
    done
    [ -n "$unresolved" ] || continue
    BARE_SCRIPT_PATH+=("$dir/SKILL.md:$n  $text")
    # One invocation on the line is its own locator; naming it again would be
    # the same string twice.
    if [ "${#plist[@]}" -gt 1 ]; then
      BARE_SCRIPT_UNRESOLVED+=("$unresolved")
    else
      BARE_SCRIPT_UNRESOLVED+=("")
    fi
  done <<EOF
$(awk "$AWK_FENCE"'
    {
      # state 1 is INSIDE a fence — not its opening or closing line, and not
      # the prose around it. #265 CR round 3: this scanner kept a fence model
      # of its own, keyed on three characters, and a ```` block quoting an odd
      # number of ``` lines inverted the state for the rest of the file. That
      # reported prose WARNING against the pattern as committing it, which is
      # the false positive #260 CR round 1 removed, reachable again through the
      # one scanner round 2 did not convert. One model, three callers.
      if (fence_scan($0) != 1) next
      rest = $0; paths = ""
      while (match(rest, /bash[[:space:]]+scripts\/[^[:space:]]+\.sh/)) {
        p = substr(rest, RSTART, RLENGTH)
        sub(/^bash[[:space:]]+/, "", p)
        paths = paths " " p
        rest = substr(rest, RSTART + RLENGTH)
      }
      if (paths != "") {
        sub(/^ /, "", paths)
        printf "%d\t%s\t%s\n", NR, paths, $0
      }
    }
  ' "$md")
EOF

  # The vendor's own markers, reported against the vendor file because that is
  # where the repair belongs. Once per vendor file, however many overrides
  # target it.
  case "$MALFORMED_SEEN" in
    *" $vendor_md "*) ;;
    *)
      MALFORMED_SEEN="$MALFORMED_SEEN$vendor_md "
      while IFS= read -r line; do
        [ -n "$line" ] || continue
        MALFORMED_MARKER+=("$vendor_md:${line%%$'\t'*}  ${line#*$'\t'}")
      done <<EOF
$(malformed_markers "$vendor_md")
EOF
      while IFS= read -r line; do
        [ -n "$line" ] || continue
        UNCLOSED_FENCE+=("$vendor_md:${line%%$'\t'*}  ${line#*$'\t'}")
      done <<EOF
$(unclosed_fence "$vendor_md")
EOF
      ;;
  esac

  # The override too: an unclosed fence there is what makes the scan above read
  # the tail of the file as code.
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    UNCLOSED_FENCE+=("$md:${line%%$'\t'*}  ${line#*$'\t'}")
  done <<EOF
$(unclosed_fence "$md")
EOF
}

# #238 — a local override is the one file the drift mitigations cannot reach.
# The auto-refresh hook moves the submodule pointer, which never touches a
# forked file; per-script symlinks track upstream for free; and the symlink
# scans skip regular directories by construction. So an override fell further
# behind on every release and the only detector was a consumer hitting a
# broken instruction: one sat at v1.2 against vendor's v1.4 and reintroduced
# #63's exact failure sixteen months after it was closed, because the file
# carrying the fix was the fork.
#
# The frontmatter already carries the machine-readable link, from the override
# recipe: `overrides:` names the vendor path and `version:` sits beside it.
# `version:` in an override records THE VENDOR VERSION LAST SYNCED FROM — not
# a version of the local file — bumped on every re-sync even when the local
# deltas are unchanged; the two readings diverge as soon as someone edits an
# override after syncing, which is an override's whole job. The `synced-from:`
# sibling key pins the vendor commit last synced from ("<repo> <tag>
# (<commit>)"), and the comparison is a diff between that commit and HEAD
# scoped to the override's own files — so a submodule bump that touches OTHER
# skills stays silent rather than training the reader to skim.
#
# #286 — BOTH comparisons run, and either one reports. The commit comparison
# used to be an unversioned-vendor FALLBACK, reached only after the versioned
# branch's `continue`, so a vendor that changed a SKILL.md WITHOUT bumping
# `version:` was invisible: the stamps matched, which is the whole of what the
# versioned branch can see. CannObserv/archiver's shipping-work-python-fastapi
# override recorded `synced-from: 662de71` at a vendor also at 1.4, and four
# separate SKILL.md changes had landed at that same 1.4 between the two
# commits — Step 1.5's `.skills/doc-sections` paragraph, Step 2's exit-2 note,
# a `skill:required` marker, and one more since. The doctor ran clean and the
# gap was found by reading a report. The comparand was already in the
# frontmatter, one `git diff` away.
#
# This is NOT #260's declined "stored hash" direction. That one compares the
# override with the vendor, where divergence is the EXPECTED state and so
# tells you only that something differs. This compares the vendor WITH ITSELF
# — the commit the override synced from against the vendor now — so the
# override's own deltas never enter it and it cannot fire on expected
# divergence. Measured over this repo's own history, every versioned SKILL.md
# but one has changed since its last bump, so keying staleness on `version:`
# alone misses most of what moves.
#
# An override that records no `synced-from:` behaves exactly as before: the
# absence is a finding only when nothing else can compare (an unversioned
# vendor). Warning on it for a versioned vendor would fire on every override
# in the cohort at once over a key none of them have been asked for yet, which
# is how a new detector teaches its reader to skim.
#
# Warn only, in every mode. Never an exit code — not even under --check-only,
# whose gate covers damage and wiring gaps (#231); drift is doc-sync debt the
# operator pays down on their schedule, and a probe that failed on it would
# push consumers toward deleting overrides rather than re-syncing them. Never
# an auto-merge — upstream text cannot be applied to a fork blindly.

# The vendor paths a `synced-from:` diff is scoped to: the ones the override
# keeps as REAL FILES, printed one per line and relative to the vendor repo.
#
# Whole-skill-directory scope was a false-positive generator (#286). An
# override in the blessed shape symlinks every script it does not change into
# the submodule, so those track upstream BY CONSTRUCTION — a vendor-side
# change there is already in the consumer's hands, with nothing to re-sync.
# The motivating diff reported `scripts/doc-check.sh` alongside the SKILL.md
# that really had fallen behind, and the override followed that script through
# a symlink. Scoping to the override's own real files is the rule that
# explains both halves: a symlink cannot fall behind, and a regular file is
# the only thing that can.
#
# A forked script therefore KEEPS its signal, which scoping to SKILL.md alone
# would have dropped — check_silent_forks skips a declared override wholesale,
# so this comparison is the only detector an override's forked script has.
#
# SKILL.md unconditionally and first: it is the file the caller selected the
# override on, and it is what #286 is about. Same three-directory glob
# enumeration check_silent_forks uses, for the same reason — an unmatched glob
# stays literal and the -f test rejects it, so this needs no subprocess.
override_real_files() {
  local dir="$1" skill_rel="$2" f rel
  printf '%s\n' "$skill_rel/SKILL.md"
  for f in "$dir"/*.md "$dir"/scripts/* "$dir"/references/* "$dir"/assets/*; do
    [ -L "$f" ] && continue
    [ -f "$f" ] || continue
    rel="${f#"$dir"/}"
    [ "$rel" = "SKILL.md" ] && continue
    printf '%s\n' "$skill_rel/$rel"
  done
}

check_override_drift() {
  [ -d skills ] || return 0
  DRIFTED=()
  UNASSESSED=()
  POINTER_BEHIND=()
  POINTER_BUMP=()
  POINTER_REPO=()
  POINTER_REC=()
  POINTER_NOTE=()
  HOLD_TO_SETTLE=0
  LINES_TO_SETTLE=0
  MISSING_FRAGMENT=()
  MISSING_FRAGMENT_ID=()
  MISSING_FRAGMENT_TEXT=()
  BARE_SCRIPT_PATH=()
  BARE_SCRIPT_UNRESOLVED=()
  STALE_DECLARATION=()
  MALFORMED_MARKER=()
  MALFORMED_SEEN=" "
  UNCLOSED_FENCE=()
  local dir md target repo_dir skill_rel vendor_md o_ver v_ver synced rec rc
  local ver_drift changed have now line moved head rec_why ver_why order
  local -a dpaths=()
  for dir in skills/*; do
    # A regular directory carrying a SKILL.md whose frontmatter names an
    # overrides: target. Symlinked skills track upstream by construction, and
    # a local directory without the key is project-authored — a fork of
    # nothing, with nothing to fall behind.
    if [ -L "$dir" ] || [ ! -d "$dir" ] || [ ! -f "$dir/SKILL.md" ]; then
      continue
    fi
    md="$dir/SKILL.md"
    target="$(frontmatter_value "$md" overrides)"
    [ -n "$target" ] || continue

    repo_dir="skills-vendor/${target%%/*}"
    skill_rel="skills/${target#*/}"
    vendor_md="$repo_dir/$skill_rel/SKILL.md"
    if [ ! -f "$vendor_md" ]; then
      record_override_unassessed "$dir" "$target" \
        "no vendor copy at $vendor_md (uninitialized submodule, or the skill moved upstream)"
      continue
    fi

    # BEFORE the version comparisons, and outside every `continue` below them.
    # An override that matches the vendor's version exactly takes the first
    # `continue` in the block that follows, which is exactly the state #260
    # reports: the content check must not sit behind a verdict that says there
    # is nothing to look at.
    check_override_content "$dir" "$target" "$vendor_md" "$md"

    v_ver="$(frontmatter_value "$vendor_md" version)"
    o_ver="$(frontmatter_value "$md" version)"
    synced="$(frontmatter_value "$md" synced-from)"

    # Comparison 1 of 2 — the version stamps, for a vendor that ships one.
    # Deferred rather than reported here: when the commit comparison also
    # fires, the two are one finding about one override, and the operator
    # re-syncs once (#286).
    ver_drift=0
    if [ -n "$v_ver" ]; then
      if [ -z "$o_ver" ]; then
        record_override_unassessed "$dir" "$target" \
          "the vendor is at version $v_ver and the override records no version: (the vendor version last synced from)"
      elif [ "$o_ver" != "$v_ver" ]; then
        ver_drift=1
      fi
    fi

    # Comparison 2 of 2 — the recorded commit against the vendor now. Run
    # whenever the override records one, versioned vendor or not (#286): this
    # is the only comparison that can see an un-bumped change, and gating it
    # behind an absent `version:` is what hid four of them.
    #
    # Why the commit could not be compared, when it could not, is held in
    # rec_why rather than recorded on the spot: a version comparison that
    # cannot be ordered either joins it below as ONE entry for the override.
    changed=""
    moved=""
    rec=""
    rec_why=""
    ver_why=""
    if [ -z "$synced" ]; then
      # Absent is a finding only when nothing else can compare.
      if [ -z "$v_ver" ]; then
        record_override_unassessed "$dir" "$target" \
          "the vendor ships no version: and the override records no synced-from: (\"<repo> <tag> (<commit>)\")"
      fi
    else
      rec="${synced##*(}"
      rec="${rec%%)*}"
      if [ "$rec" = "$synced" ] || [ -z "$rec" ]; then
        rec_why="synced-from: \"$synced\" carries no (commit) to compare against"
        rec=""
      elif ! git -C "$repo_dir" rev-parse --verify --quiet "$rec^{commit}" >/dev/null 2>&1; then
        # Not fetched yet leads (#290 CR 3): it is the likeliest cause and the
        # one with a command. An override re-synced from upstream's newest
        # text records a commit the consumer's submodule has not fetched until
        # something does, and a re-run after the fetch reads the history.
        rec_why="the recorded commit $rec is not in the local history of $repo_dir — not fetched yet: \`git -C $repo_dir fetch\`, then re-run (else a shallow clone, \`fetch --unshallow\`, or a typo)"
        rec=""
      else
        dpaths=()
        while IFS= read -r line; do
          [ -n "$line" ] || continue
          dpaths+=("$line")
        done <<EOF
$(override_real_files "$dir" "$skill_rel")
EOF
        # diff --quiet: 0 unchanged, 1 changed, anything else is an error —
        # which must land in "cannot be assessed" rather than in either
        # verdict. --name-only runs only once that says there is something to
        # name, so the clean path stays one git call.
        rc=0
        git -C "$repo_dir" diff --quiet "$rec" HEAD -- "${dpaths[@]}" 2>/dev/null || rc=$?
        if [ "$rc" -eq 1 ]; then
          # The files, not just the fact: an operator re-syncing by hand needs
          # to know whether it is the SKILL.md or a forked script, and the
          # list is the work order.
          # Joined in awk, not `paste -sd ', '`: paste reads -d as a LIST of
          # delimiters used cyclically, so two files joined on a bare comma
          # and three alternated comma and space.
          changed="$(git -C "$repo_dir" diff --name-only "$rec" HEAD -- "${dpaths[@]}" 2>/dev/null |
            sed "s|^$skill_rel/||" |
            awk '{ printf "%s%s", sep, $0; sep = ", " } END { print "" }' || true)"
          [ -n "$changed" ] || changed="$skill_rel"
          # #290 — the diff is symmetric, so it cannot say WHICH side moved,
          # and the two answers call for opposite remedies. A synced-from:
          # commit ahead of the pointer is the state #286's own consumer-side
          # fix left behind: CannObserv/archiver re-synced its override text,
          # stamped 178ec64, and left the pointer 26 commits back at 980a0d1.
          # Reported as drift, that sent the operator to reapply local deltas
          # onto OLDER text. Only the diagnosis branches; detection is the
          # diff above, unchanged.
          moved="$(override_ancestry "$repo_dir" "$rec")"
        elif [ "$rc" -ne 0 ]; then
          rec_why="'git diff $rec HEAD' over ${#dpaths[@]} path(s) under $skill_rel failed in $repo_dir"
          rec=""
        fi
      fi
    fi

    # One entry per override, naming whichever comparison fired.
    #
    # A commit comparison that fired is diagnosed by ancestry first (#290),
    # for the versioned and unversioned vendor alike — both reach it through
    # the one diff above. Only `behind` is drift. The other answers take the
    # version comparison's place rather than joining it: the stamps disagree
    # too whenever the pointer lags a bumped release, and a drift line beside
    # the pointer finding would print both opposite remedies for one override.
    if [ -n "$changed" ] && [ "$moved" != "behind" ]; then
      head="$(git -C "$repo_dir" rev-parse --short HEAD 2>/dev/null || echo HEAD)"
      case "$moved" in
        ahead)
          record_override_pointer_behind "$dir" "$target" "$repo_dir" "$rec" "$head" "$changed"
          ;;
        diverged)
          record_override_unassessed "$dir" "$target" \
            "the recorded commit $rec and the checkout of $repo_dir at $head are on diverged histories — neither contains the other (a rewritten vendor history, or a fork), so which side moved cannot be told"
          ;;
        *)
          record_override_unassessed "$dir" "$target" \
            "'git merge-base --is-ancestor' could not relate $rec to $repo_dir's HEAD, so which side moved cannot be told"
          ;;
      esac
    elif [ -n "$changed" ]; then
      # The matching-stamps case says SO: a reader told an override has fallen
      # behind checks `version:` first, finds it equal, and concludes the
      # doctor is wrong — which is the state #286 exists to report.
      #
      # Branch on whether the VENDOR ships a version, not on whether the two
      # stamps are EQUAL (CR 1). An override recording no version: at all made
      # the equality false and fell through to the unversioned-vendor prose,
      # so the line said "a vendor tree" about a vendor the doctor had just
      # read 1.4 from — on the one line that is meant to be the work order.
      # The version gap is its own un-assessable finding above; this line
      # still names what is known.
      if [ -z "$v_ver" ]; then
        now="a vendor tree with $changed changed since that commit"
      elif [ "$o_ver" = "$v_ver" ]; then
        now="version $v_ver still — the stamps match and $changed changed anyway (#286)"
      else
        now="version $v_ver, with $changed changed since that commit"
      fi
      # `have` describes what the OVERRIDE recorded, so it conditions on the
      # override's own field rather than on the vendor's.
      have="commit $rec"
      [ -z "$o_ver" ] || have="version $o_ver (commit $rec)"
      record_override_drift "$dir" "$target" "$have" "$now"
    elif [ "$ver_drift" = "1" ]; then
      # The stamps disagree and the commit comparison fired no finding. Four
      # ways to get here: no synced-from:, one that could not be read, a
      # commit not fetched — and a commit fetched and compared CLEAN, which
      # `rec` still holding it marks (every other way empties it above).
      #
      # Compared clean, the stamps get no verdict at all (#290 CR 40). The
      # diff always covers the vendor's SKILL.md, which carries version:, so
      # a clean diff means the vendor's version at the recorded commit IS the
      # one at HEAD: history has just shown nothing moved, and a stamp that
      # disagrees is stale whichever way it points. Only a newer stamp used
      # to be told so. An older one read "last synced at version 1.4, vendor
      # now at version 1.5" with the full re-sync remedy over unchanged files
      # — the common case being a re-sync that bumped synced-from: and forgot
      # version: — and an unordered one "which side moved cannot be told".
      #
      # With no compared commit the stamps are the only verdict, so they
      # decide by DIRECTION (#290 CR 3). Only an older stamp is drift. A
      # newer one is the pointer-lag state again, seen without the history
      # that would prove it: an override re-synced from upstream's newest
      # text, recording a commit its submodule has not fetched, read "last
      # synced at version 1.5, vendor now at version 1.4" with the re-sync
      # remedy — the opposite of the fix, which a fetch and a re-run then
      # printed correctly. So it is un-assessable, with the reason and the
      # likely cause, never drift.
      order="$(version_order "$o_ver" "$v_ver")"
      if [ "$order" = same ]; then
        # Spelled apart, numerically one release (1.4 and 1.4.0).
        :
      elif [ -n "$rec" ]; then
        ver_why="its version: $o_ver is not the $v_ver its synced-from: commit $rec carries, yet that commit's files are the same as the checkout of $repo_dir — nothing moved since it, so this is not drift: the two keys disagree, so correct whichever is wrong (a re-sync that bumped synced-from: and not version: leaves exactly this)"
      else
        case "$order" in
          older)
            record_override_drift "$dir" "$target" "version $o_ver" "version $v_ver"
            ;;
          newer)
            ver_why="it records version $o_ver, NEWER than the $v_ver at the checkout of $repo_dir — its pointer most likely lags the release it was synced from, which is not drift: do not re-sync it onto the older text"
            [ -n "$synced" ] ||
              ver_why="$ver_why; record synced-from: (\"<repo> <tag> (<commit>)\") and the doctor names the commit to bump to"
            ;;
          *)
            ver_why="its version $o_ver and the vendor's $v_ver do not both read as dotted numbers, so which is newer — and which side moved — cannot be told"
            ;;
        esac
      fi
    fi
    # One un-assessable entry per override for the two comparisons: the
    # commit's reason first, since fixing it (a fetch) is what lets the next
    # run decide by history rather than by stamps.
    if [ -n "$rec_why" ] && [ -n "$ver_why" ]; then
      record_override_unassessed "$dir" "$target" "$rec_why; and $ver_why"
    elif [ -n "$rec_why$ver_why" ]; then
      record_override_unassessed "$dir" "$target" "$rec_why$ver_why"
    fi
  done
  # After the loop, so a repo with several overrides gets one remedy block per
  # class rather than one per file — the shape check_silent_forks settled on.
  [ "${#DRIFTED[@]}" -eq 0 ] || report_drifted_overrides
  [ "${#POINTER_BEHIND[@]}" -eq 0 ] || report_pointer_behind_overrides
  [ "${#UNASSESSED[@]}" -eq 0 ] || report_unassessed_overrides
  [ "${#MISSING_FRAGMENT[@]}" -eq 0 ] || report_missing_fragments
  [ "${#STALE_DECLARATION[@]}" -eq 0 ] || report_stale_declarations
  [ "${#MALFORMED_MARKER[@]}" -eq 0 ] || report_malformed_markers
  [ "${#UNCLOSED_FENCE[@]}" -eq 0 ] || report_unclosed_fences
  [ "${#BARE_SCRIPT_PATH[@]}" -eq 0 ] || report_bare_script_paths
  return 0
}

check_override_drift

# #256 — a vendored file committed as a REGULAR FILE where a symlink was
# expected stops tracking upstream forever, and nothing detected it: not this
# doctor, not managing-skills, not the consumer's own tooling.
#
# Two vendoring shapes are in use across the cohort and they look identical
# from a shell, which is why this survived several sweeps:
#
#   - a whole-directory symlink at skills/<name> — everything beneath it is
#     upstream by construction, and nothing can drift;
#   - a real directory of PER-FILE symlinks — a change reaches it file by
#     file, so any one file committed as 100644/100755 silently opts out.
#
# The cost, measured: cannabis.observer-wordpress carried
# skills/shipping-work-php/scripts/doc-check.sh as a regular file among five
# symlinked siblings, still running the pre-#252 matcher, with its own tailored
# path list matching nothing — the exact bug #252 fixed, sitting undetected in
# the repo that had tailored the list most carefully. Three others carried a
# forked SKILL.md, so their scripts updated and the instructions describing
# them did not.
#
# Reported, never healed. A project-local divergence is sometimes deliberate,
# so the remedy is named and the operator decides. Two ways to say "deliberate":
# pre-ship.sh by name (upstream ships a stub for the bare variant, and
# docs/STYLE.md blesses a project-supplied wrapper), and a .skills/forked-ok
# list for anything else.
#
# Warn-only in every mode, including --check-only — same call as the override
# drift above it (#238). A fork is sync debt an operator pays down on their
# schedule, and a probe that failed on it would push consumers toward deleting
# the local file rather than declaring it.

# Basenames a consumer is expected to supply itself. Space-delimited, matched
# whole.
FORK_EXEMPT_NAMES=" pre-ship.sh "

# A declared-deliberate fork, one repo-relative path per line, `#` comments and
# blank lines ignored. Same shape and the same no-trailing-newline guard as
# doc-check.sh's .skills/doc-sensitive-paths.
fork_declared() {
  local want="$1" line
  [ -f .skills/forked-ok ] || return 1
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in ''|\#*) continue ;; esac
    line="${line#"${line%%[![:space:]]*}"}"
    line="${line%"${line##*[![:space:]]}"}"
    [ "$line" = "$want" ] && return 0
  done < .skills/forked-ok
  return 1
}

# FORKED is check_silent_forks' output channel, declared at top scope for the
# same reason BROKEN and UNINIT are. One remedy block for the whole list, not
# one per file: the three repos that forked a SKILL.md would otherwise print
# the same six lines for every file they link.
#
# Two parallel arrays rather than one "path (vendor: path)" string, because the
# consumer path is the exact text .skills/forked-ok has to hold. The combined
# form printed a line that could not be pasted into the ack file — the obvious
# and only implied workflow — and the paste then declared nothing, silently,
# with the doctor reporting the same fork again next run (#256 CR round 1). An
# escape hatch that quietly does not apply is the defect it exists to declare.
declare -a FORKED=()
declare -a FORKED_VENDOR=()

report_forked() {
  local i
  echo "doctor: silently forked — regular files where the vendor ships one:" >&2
  for i in "${!FORKED[@]}"; do
    echo "  ${FORKED[$i]}" >&2
    echo "      (upstream: ${FORKED_VENDOR[$i]})" >&2
  done
  echo "doctor: they will never receive upstream fixes, and nothing else" >&2
  echo "doctor: detects that. Replace each with a relative symlink into" >&2
  echo "doctor: skills-vendor/ (wrap, don't fork — docs/STYLE.md), or declare" >&2
  echo "doctor: it deliberate in .skills/forked-ok — one path per line, copied" >&2
  echo "doctor: exactly as listed above and nothing else on the line; the" >&2
  echo "doctor: (upstream: …) line is context, not part of the path (#256)." >&2
  echo "doctor: Advisory: nothing is changed for you." >&2
}

check_silent_forks() {
  FORKED=()
  FORKED_VENDOR=()
  [ -d skills ] || return 0
  local dir name vendor_dir vendor_file rel local_file
  for dir in skills/*; do
    # A whole-directory symlink cannot fork. A declared override is local by
    # definition — its drift is check_override_drift's business, not this
    # one's, and reporting every file in it would bury the real finding.
    [ -L "$dir" ] && continue
    [ -d "$dir" ] || continue
    if [ -f "$dir/SKILL.md" ] \
      && [ -n "$(frontmatter_value "$dir/SKILL.md" overrides)" ]; then
      continue
    fi
    name="${dir#skills/}"
    for vendor_dir in skills-vendor/*/skills/"$name"; do
      [ -d "$vendor_dir" ] || continue
      # The three directories the spec defines, plus the SKILL.md itself.
      # Enumerated by glob rather than by `find` so this needs no subprocess
      # and no exit code to check: an unmatched glob stays literal and the
      # -f test rejects it.
      for vendor_file in "$vendor_dir"/*.md "$vendor_dir"/scripts/* \
        "$vendor_dir"/references/* "$vendor_dir"/assets/*; do
        [ -f "$vendor_file" ] || continue
        rel="${vendor_file#"$vendor_dir"/}"
        case "$FORK_EXEMPT_NAMES" in *" ${rel##*/} "*) continue ;; esac
        local_file="$dir/$rel"
        # Absent is not forked: a consumer that links only some of a skill's
        # files is using less of it, not diverging from it.
        [ -e "$local_file" ] || continue
        [ -L "$local_file" ] && continue
        [ -f "$local_file" ] || continue
        fork_declared "$local_file" && continue
        FORKED+=("$local_file")
        FORKED_VENDOR+=("$vendor_file")
      done
      # First matching vendor wins, as everywhere else in this script.
      break
    done
  done
  if [ "${#FORKED[@]}" -gt 0 ]; then
    report_forked
  fi
  return 0
}

# Call site 1 of 2. A fresh clone has no vendor tree to compare against, so
# this pass is silent there and the one below — after the heal, where the tree
# has only just become readable — is the one that reports. Same two-call shape
# sync_self uses, for the same reason: the check that needs the vendor content
# cannot run before the content exists, and a fresh clone or a new worktree is
# exactly where a consumer runs the doctor first (#256 CR round 1).
check_silent_forks

# #231 — the audience split, enforced. The unregistered-hook state was detected
# (#224) and still ungated: every review preflight runs the default invocation,
# whose exit code cannot change without hard-blocking nine skills' reviews in
# every affected consumer over a defect that is not in the diff under review —
# the same absent-vs-unusable failure #140 removed from the shellcheck gate. So
# the severity stays and the audience splits: --check-only is a deliberate
# probe, and a probe that reports damage and then signals "fine" to the CI job
# branching on it is the #185 shape all over again. Called at every point
# --check-only would otherwise exit 0; the default mode always falls through.
# Finer-grained alternative for consumers gating per hook:
# `install-hook.sh --check` exits 3 for exactly one hook's wiring.
check_only_registration_gate() {
  if [ "$CHECK_ONLY" = "1" ] && [ "$REG_GAPS" = "1" ]; then
    echo "doctor: --check-only: the unregistered hook(s) above fail this" >&2
    echo "doctor: probe (#231). The default invocation still warns and" >&2
    echo "doctor: exits 0, so review preflights are unaffected." >&2
    exit 1
  fi
  return 0
}

# Directories whose direct children are scanned for dangling symlinks.
# skills/ is the vendored-skill chain; .claude/hooks/ holds the hook symlinks
# skill installers write into a consumer (issue #99). .claude/skills/ needs no
# entry — it links through skills/<name>, so a break there is already reported
# at its source rather than twice.
SCAN_DIRS=(skills .claude/hooks)

# An `if`, not `[ -d "$d" ] && present=1` — under `set -e` the && form makes the
# loop's exit status that of the last test, so a run whose final scan dir is
# absent would abort the script instead of reporting.
present=0
for d in "${SCAN_DIRS[@]}"; do
  if [ -d "$d" ]; then
    present=1
  fi
done

# Nothing to check if the consumer uses none of those patterns.
if [ "$present" -eq 0 ]; then
  [ "$VERBOSE" = "1" ] && echo "doctor: no skills/ or .claude/hooks/ directory — nothing to check" >&2
  exit 0
fi

# BROKEN is the output channel of scan_broken — declared at top scope so the
# function's communication pattern is visible without reading every call
# site. Using an array (rather than a single string) preserves
# paths-with-spaces correctly when later expanded as "${BROKEN[@]}".
declare -a BROKEN=()

# Walks each SCAN_DIRS entry and populates BROKEN with any dangling symlinks.
# A symlink is "broken" when it exists but its target does not resolve. Local
# overrides (regular directories) and project-authored hook scripts (regular
# files) are skipped — they're not symlinks.
#
# One nested level too: <dir>/*/scripts/* (#238). An override that follows the
# per-script pattern is a regular directory whose scripts/ symlinks into the
# submodule everything it does not change, and those links sit one level below
# the walk this function used to do. The blind spot is narrow but real: with an
# INITIALIZED submodule whose upstream renamed or deleted a script, every
# top-level symlink resolves and scan_uninit reports nothing, so the dangling
# nested link surfaced as `No such file or directory` mid-run — the failure
# mode this script exists to turn into an actionable message. That is the new
# risk the per-script pattern introduces, which is why this scan is a
# prerequisite of the skill recommending it. The nested pass skips top-level
# symlinks: a symlinked skill IS the healthy vendor chain, and its target's
# internals belong to the vendor tree, not to this consumer's damage report.
scan_broken() {
  BROKEN=()
  local dir sub entry
  for dir in "${SCAN_DIRS[@]}"; do
    [ -d "$dir" ] || continue
    for entry in "$dir"/*; do
      [ -L "$entry" ] || continue
      if [ ! -e "$entry" ]; then
        BROKEN+=("$entry")
      fi
    done
    for sub in "$dir"/*; do
      if [ -L "$sub" ] || [ ! -d "$sub" ]; then
        continue
      fi
      for entry in "$sub"/scripts/*; do
        [ -L "$entry" ] || continue
        if [ ! -e "$entry" ]; then
          BROKEN+=("$entry")
        fi
      done
    done
  done
}

# UNINIT is scan_uninit's output channel, declared at top scope for the same
# reason BROKEN is. UNHELD is the subset .gitmodules does NOT deliberately hold
# uninitialized, and it is the one that decides an exit code — see uninit_held.
declare -a UNINIT=()
declare -a UNHELD=()
# HELD is UNINIT minus UNHELD, built where the classification already happens
# rather than recovered later by matching one against the other. The obvious
# `case " ${UNHELD[*]} " in *" $p "*` membership test is space-DELIMITED, which
# silently defeats the space-PRESERVING prefix strip below: with UNHELD=("a b"),
# the unrelated path "a" matches (#199 CR round 2, finding 10).
declare -a HELD=()

# uninit_held <path> -> 0 when .gitmodules pins this path with `update = none`.
#
# The reason the two arrays exist. An uninitialized submodule is either a
# deliberate hold or a broken checkout, and `git submodule status` prefixes
# both with '-'. Only .gitmodules can tell them apart, and only before an init
# is attempted — which is exactly the position --check-only is in, since it
# makes no changes and therefore never gets to observe what survives a repair.
#
# Verified rather than assumed: with `update = none`, `git submodule update
# --init --recursive` registers the path, prints "Skipping submodule", exits 0,
# and leaves the '-' in place permanently. The heal here carries no `--merge`,
# so the hold is honoured — note that the sibling refresh hook reaches for
# .skills/skills-pin instead precisely because `--merge` overrides this (#100).
#
# A pin is NOT a hold: a pinned submodule is initialized and sits at a recorded
# commit, so it never appears here in the first place.
uninit_held() {
  local path="$1" name key value
  [ -f .gitmodules ] || return 1
  name=""
  while read -r key value; do
    [ "$value" = "$path" ] || continue
    key="${key#submodule.}"
    name="${key%.path}"
    break
  done < <(git config -f .gitmodules --get-regexp '^submodule\..*\.path$' 2>/dev/null || true)
  [ -n "$name" ] || return 1
  [ "$(git config -f .gitmodules --get "submodule.$name.update" 2>/dev/null || true)" = "none" ]
}

# Populates UNINIT with skills-vendor/ submodules recorded in the index that
# git has not initialized. `git submodule status` prefixes exactly those with
# '-', and it says so whether or not their content happens to be on disk —
# which is what makes it the right probe for the half-healed checkout that the
# symlink scan above cannot see (#185, header note).
#
# Scoped to skills-vendor/, unlike the repo-wide heal it triggers. The doctor
# exists for the vendored-skill chain; a project may carry an unrelated
# submodule it deliberately leaves uninitialized, and a Phase 1 preflight that
# cloned it before every review would be a worse defect than the one this
# closes. When a skills-vendor/ submodule *does* need repair, the existing
# repo-wide command runs — the same blast radius the dangling-symlink path has
# always had.
#
# #100's pin filter needs nothing here. The heal is `--init --recursive` with
# no `--remote`, so it can only check out the gitlink the superproject already
# records — which is precisely what a pin holds. Initializing a pinned
# submodule is fine; refreshing it is not, and this cannot refresh.
scan_uninit() {
  UNINIT=()
  UNHELD=()
  HELD=()
  # Absent skills-vendor/ means this consumer doesn't use the pattern; skip
  # the git call entirely rather than reason about its output.
  [ -d skills-vendor ] || return 0

  # stdout only, and never fatal. Outside a git checkout, or with a pathspec
  # matching no submodule, git complains on stderr — neither is a doctor
  # failure, and this probe must not perturb an exit code the Phase 1
  # preflights gate on.
  local status_out line
  status_out="$(git submodule status -- skills-vendor/ 2>/dev/null || true)"
  while IFS= read -r line; do
    case "$line" in
      -*) ;;
      *) continue ;;
    esac
    # Shortest-match strip of the '-<sha> ' prefix, so a submodule path
    # containing a space survives intact — `awk '{print $2}'` truncates it.
    local path="${line#-* }"
    UNINIT+=("$path")
    if uninit_held "$path"; then HELD+=("$path"); else UNHELD+=("$path"); fi
  done <<UNINIT_EOF
$status_out
UNINIT_EOF
}

# Reports UNINIT and what it means. Shared by --check-only and the post-heal
# re-check, which must not disagree about the diagnosis.
#
# Held paths are named separately, and named as expected rather than as
# damage. Reporting a deliberate `update = none` in the same breath as a broken
# checkout is what would train a reader to skim past both.
report_uninit() {
  echo "doctor: skills-vendor/ submodules recorded but not initialized:" >&2
  printf '  %s\n' "${UNINIT[@]}" >&2
  if [ "${#HELD[@]}" -gt 0 ]; then
    echo "doctor: of those, .gitmodules holds these with 'update = none', which" >&2
    echo "doctor: is deliberate and stays uninitialized through any repair:" >&2
    printf '  %s (held)\n' "${HELD[@]}" >&2
  fi
  echo "doctor: their vendored skills are unreachable, and a bare" >&2
  echo "doctor: 'git submodule update --remote --merge' will skip them and still" >&2
  echo "doctor: exit 0 — pass --init (#176)." >&2
}

# ------------------------------------------------------ retired skills (#537)
#
# A vendor that folds or renames a skill ships a `retired-skills` map at its
# root: one "<old> <new>" pair per line, `#`-comments. Deleting <old> outright
# would leave a dangling skills/<old> in every consumer the day the daily
# refresh bumps them, so the fold takes two releases: the first ships <new> and
# the map and keeps <old>; the second deletes <old>. In between, this moves
# both links of a consumer's chain onto <new> —
#
#   skills/<old>          -> ../skills-vendor/<v>/skills/<old>
#   .claude/skills/<old>  -> ../../skills/<old>
#
# — and the map stays after the deletion, so a straggler still heals.
#
# Run BEFORE the dangling scan, so a release-2 straggler is repointed rather
# than sent through a submodule init that cannot bring <old> back; and again
# after the init when this pass found no map, because a fresh worktree's vendor
# only appears with it — the two-call shape sync_self uses.
#
# Repoints only what is safe to repoint, and reports the rest; the exit code
# never changes, in any mode:
#
#   - a DIRECTORY at skills/<old> — an override, or per-file links — is the
#     operator's to rewrite against <new>, the way the drift check never merges;
#   - a skills/<new> that is not the vendor's own link is a local choice;
#   - a tracked file that still names skills/<old>/ — a wrapper's DELEGATE, the
#     scaffolded load_env line in AGENTS.md — would break the moment the link
#     moved, so it holds the link until rewritten. Except when the link already
#     dangles: nothing works through it then, and the references are reported.
#     The doctor's own copy is excluded: its comments are history.
#
# Nothing is committed: the report prints the one `git add` that stages it,
# says the change is the adoption, and prints its undo (#814).
declare -a RETIRED_DONE=()
declare -a RETIRED_HELD=()
declare -a RETIRED_PATHS=()
RETIRED_BORN=" "
RETIRED_SEEN=0

retired_name_ok() {
  case "$1" in ''|-*|*-|*--*|*[!a-z0-9-]*) return 1 ;; esac
  return 0
}

# retired_claude_blocked <old> <new> — 0, with the hold recorded, when the
# .claude/skills half could not follow the skills/ half: an existing
# .claude/skills/<new> that is not the link it would create. Asked before
# anything moves, because moving skills/<old> first strands
# .claude/skills/<old> on a target that is gone, and .claude/skills/ is not in
# the dangling scan (CR 1398).
retired_claude_blocked() {
  local old="$1" new="$2" link=".claude/skills/$1" dest=".claude/skills/$2" tgt
  if [ ! -d .claude/skills ] || [ -L .claude/skills ] || [ ! -L "$link" ]; then
    return 1
  fi
  tgt="$(readlink "$link")"
  case "$tgt" in "$old"|*/"$old") ;; *) return 1 ;; esac
  if [ ! -L "$dest" ] && [ ! -e "$dest" ]; then
    return 1
  fi
  if [ -L "$dest" ] && [ "$(readlink "$dest")" = "${tgt%"$old"}$new" ]; then
    return 1
  fi
  RETIRED_HELD+=("skills/$old — retired for $new, but $dest exists and is not the link to ${tgt%"$old"}$new, so $link could not follow it")
  return 0
}

# retired_claude_link <old> <new> — the .claude/skills half, after skills/<new>
# exists (or, under --check-only, would).
retired_claude_link() {
  local old="$1" new="$2" link=".claude/skills/$1" dest=".claude/skills/$2"
  local tgt newtgt
  # A .claude/skills that is itself a symlink to ../skills has no links of its
  # own: repointing skills/ was all there was.
  if [ ! -d .claude/skills ] || [ -L .claude/skills ] || [ ! -L "$link" ]; then
    return 0
  fi
  tgt="$(readlink "$link")"
  case "$tgt" in "$old"|*/"$old") ;; *) return 0 ;; esac
  newtgt="${tgt%"$old"}$new"
  if [ -L "$dest" ] || [ -e "$dest" ]; then
    if [ -L "$dest" ] && [ "$(readlink "$dest")" = "$newtgt" ]; then
      if [ "$CHECK_ONLY" = "1" ]; then
        RETIRED_DONE+=("$link (removed; $dest already links $new)")
      elif rm -f "$link"; then
        RETIRED_DONE+=("$link (removed; $dest already links $new)")
        RETIRED_PATHS+=("$link")
      fi
    else
      RETIRED_HELD+=("$link — $dest exists and is not a link to $newtgt")
    fi
    return 0
  fi
  if [ "$CHECK_ONLY" = "1" ]; then
    RETIRED_DONE+=("$link -> $dest")
    return 0
  fi
  if ! (cd .claude/skills && [ -e "$newtgt" ]); then
    RETIRED_HELD+=("$link — $dest would not resolve ($newtgt)")
    return 0
  fi
  if ln -s "$newtgt" "$dest" && rm -f "$link"; then
    RETIRED_DONE+=("$link -> $dest")
    RETIRED_PATHS+=("$link" "$dest")
    RETIRED_BORN="$RETIRED_BORN$dest "
  else
    RETIRED_HELD+=("$link — could not repoint it")
  fi
}

# retire_one <vendor-root> <vendor-name> <old> <new> — the skills/ half.
# Returns 1 when the .claude/skills half must wait for it.
retire_one() {
  local vroot="$1" vname="$2" old="$3" new="$4"
  local link="skills/$3" dest="skills/$4" tgt newtgt refs rc dangling=0 shown n f
  local note=""
  if [ ! -L "$link" ]; then
    if [ -e "$link" ]; then
      RETIRED_HELD+=("$link — retired for $new, but a directory (an override, or per-file links): replace it with a symlink to $new, moving its local changes into .skills/ configuration or a wrapper")
      return 1
    fi
    return 0
  fi
  tgt="$(readlink "$link")"
  case "$tgt" in
    "skills-vendor/$vname/skills/$old"|*"/skills-vendor/$vname/skills/$old") ;;
    *) return 1 ;;
  esac
  if [ ! -d "$vroot/skills/$new" ]; then
    RETIRED_HELD+=("$link — $vname names $new as its replacement but ships none")
    return 1
  fi
  newtgt="${tgt%"$old"}$new"
  [ -e "$link" ] || dangling=1

  # git grep searches tracked files as they stand in the working tree, so an
  # uncommitted fix releases the hold. Exit 1 is "no match"; above that, git
  # failed, and an unread reference must not be taken for none.
  rc=0
  refs="$(git grep -l -F -e "skills/$old/" -- . ':(exclude).skills/doctor.sh' 2>/dev/null)" || rc=$?
  if [ "$rc" -gt 1 ] && [ "$dangling" = "0" ]; then
    # git's own first line, from a reporting-only re-run: the exit code alone
    # leaves the operator nothing to act on (CR 1402).
    f="$(git grep -l -F -e "skills/$old/" -- . 2>&1 >/dev/null | head -n 1)" || true
    RETIRED_HELD+=("$link — retired for $new; could not search for references to it (git grep exit $rc${f:+: $f})")
    return 1
  fi
  if [ -n "$refs" ]; then
    shown="" n=0
    while IFS= read -r f; do
      n=$((n + 1))
      if [ "$n" -le 5 ]; then
        shown="${shown:+$shown, }$f"
      fi
    done <<<"$refs"
    if [ "$n" -gt 5 ]; then
      shown="$shown and $((n - 5)) more"
    fi
    if [ "$dangling" = "0" ]; then
      RETIRED_HELD+=("$link — retired for $new; still named as skills/$old/ by $shown: point them at skills/$new/ and re-run")
      return 1
    fi
    # Repointed regardless, so reported with the repointed — under "not
    # repointed" the report contradicted itself (CR 1399).
    note="; skills/$old/ is still named by $shown: point them at skills/$new/"
  fi
  if retired_claude_blocked "$old" "$new"; then
    return 1
  fi

  if [ -L "$dest" ] || [ -e "$dest" ]; then
    if [ ! -L "$dest" ] || [ "$(readlink "$dest")" != "$newtgt" ]; then
      RETIRED_HELD+=("$link — retired for $new, but $dest exists and is not $vname's link: remove $link by hand once $dest serves")
      return 1
    fi
    if [ "$CHECK_ONLY" = "1" ]; then
      RETIRED_DONE+=("$link (removed; $dest already links $new)$note")
    elif rm -f "$link"; then
      RETIRED_DONE+=("$link (removed; $dest already links $new)$note")
      RETIRED_PATHS+=("$link")
    fi
    return 0
  fi
  if [ "$CHECK_ONLY" = "1" ]; then
    RETIRED_DONE+=("$link -> $dest$note")
    return 0
  fi
  if ln -s "$newtgt" "$dest" && rm -f "$link"; then
    RETIRED_DONE+=("$link -> $dest$note")
    RETIRED_PATHS+=("$link" "$dest")
    RETIRED_BORN="$RETIRED_BORN$dest "
    return 0
  fi
  RETIRED_HELD+=("$link — could not repoint it")
  return 1
}

# The repoint is the consumer's adoption of <new>, left unstaged in every tree
# the doctor runs in (each worktree, each preflight) until it is committed.
# One `git commit -a` there sweeps it into unrelated work (#814). So the notice
# says what it is, how to commit it, and how to undo it until then. Each run
# repoints again, so the undo is per run.
#
# Each path is classed by what git tracks, not by what this run did (CR 5166):
# a map listing a chain backwards (`b c` before `a b`) deletes skills/b and
# creates it again, and it is still a tracked path to restore, never one to
# remove. A tracked path is staged and restored. An untracked link that exists
# now is removed, and staged unless ignored, since `git add` refuses an ignored
# path (CR 5167). An untracked link the run deleted is in neither command, and
# is named, since `git restore` can't bring it back; one the run created and
# then deleted (pairs that cancel) was never there, so it isn't. Lists are
# strings: names
# passed retired_name_ok, and an empty array is unset under bash 3.2's -u
# (CR 5168).
report_adoption() {
  local p seen=" " staged="" restore="" remove="" lost=""
  for p in "${RETIRED_PATHS[@]}"; do
    case "$seen" in *" $p "*) continue ;; esac
    seen="$seen$p "
    if git ls-files --error-unmatch -- "$p" >/dev/null 2>&1; then
      staged="$staged $p"
      restore="$restore $p"
    elif [ -L "$p" ]; then
      remove="$remove $p"
      git check-ignore -q -- "$p" 2>/dev/null || staged="$staged $p"
    else
      case "$RETIRED_BORN" in
        *" $p "*) ;;
        *) lost="$lost $p" ;;
      esac
    fi
  done
  if [ -n "$staged" ]; then
    echo "doctor: each change above is the adoption of its new skill. Commit it alone," >&2
    echo "doctor: on its own branch or PR, with what the repo's inventory and docs say" >&2
    echo "doctor: about the old name:" >&2
    echo "doctor: commit it: git add -A --$staged" >&2
  fi
  if [ -n "$restore" ] || [ -n "$remove" ]; then
    echo "doctor: until then, undo it after each run, so a git commit -a can't take it:" >&2
    if [ -n "$restore" ] && [ -n "$remove" ]; then
      echo "doctor: undo it: git restore --$restore && rm -f --$remove" >&2
    elif [ -n "$restore" ]; then
      echo "doctor: undo it: git restore --$restore" >&2
    else
      echo "doctor: undo it: rm -f --$remove" >&2
    fi
  fi
  if [ -n "$lost" ]; then
    echo "doctor: not tracked, so no undo brings back:$lost" >&2
  fi
}

report_retired() {
  if [ "${#RETIRED_DONE[@]}" -gt 0 ]; then
    if [ "$CHECK_ONLY" = "1" ]; then
      echo "doctor: --check-only: would repoint skills their vendor retired:" >&2
    else
      echo "doctor: repointed skills their vendor retired:" >&2
    fi
    printf '  %s\n' "${RETIRED_DONE[@]}" >&2
    if [ "${#RETIRED_PATHS[@]}" -gt 0 ]; then
      report_adoption
    fi
  fi
  if [ "${#RETIRED_HELD[@]}" -gt 0 ]; then
    echo "doctor: retired skills not repointed (#537):" >&2
    printf '  %s\n' "${RETIRED_HELD[@]}" >&2
    echo "doctor: the vendor deletes a retired skill in a later release. Advisory:" >&2
    echo "doctor: nothing above was changed for you. The rules: \"Retired skills\"" >&2
    echo "doctor: in skills/managing-skills/references/the-doctor.md." >&2
  fi
}

repoint_retired() {
  RETIRED_DONE=()
  RETIRED_HELD=()
  RETIRED_PATHS=()
  RETIRED_BORN=" "
  [ -d skills ] || return 0
  git rev-parse --is-inside-work-tree >/dev/null 2>&1 || return 0
  local map vroot vname line old new extra
  for map in skills-vendor/*/retired-skills; do
    [ -f "$map" ] || continue
    RETIRED_SEEN=1
    if [ ! -r "$map" ]; then
      RETIRED_HELD+=("$map — unreadable")
      continue
    fi
    vroot="${map%/retired-skills}"
    vname="${vroot#skills-vendor/}"
    while IFS= read -r line || [ -n "$line" ]; do
      line="${line%%#*}"
      old="" new="" extra=""
      read -r old new extra <<<"$line" || true
      [ -n "$old" ] || continue
      if [ -n "$extra" ] || [ "$old" = "$new" ] \
        || ! retired_name_ok "$old" || ! retired_name_ok "$new"; then
        RETIRED_HELD+=("$map — not an '<old> <new>' pair: $line")
        continue
      fi
      if retire_one "$vroot" "$vname" "$old" "$new"; then
        retired_claude_link "$old" "$new"
      fi
    done < "$map"
  done
  report_retired
}

# Call site 1 of 2.
repoint_retired

scan_broken
scan_uninit

if [ "${#BROKEN[@]}" -eq 0 ] && [ "${#UNINIT[@]}" -eq 0 ]; then
  check_only_registration_gate
  # Names both checks, because the fast path now clears both. The old wording
  # claimed only the symlink half, which is the substitution this fix removed.
  [ "$VERBOSE" = "1" ] && \
    echo "doctor: all scanned symlinks resolve; skills-vendor/ submodules initialized" >&2
  exit 0
fi

# At least one dangling symlink. Distinguish archive-checkout (no .git) from
# the normal git-submodule case before either self-healing or reporting,
# so --check-only never suggests a `git submodule` command in a checkout
# that doesn't have a .git dir.
#
# Guarded on BROKEN because this branch prints BROKEN and nothing else. It is
# already unreachable with an empty one — UNINIT can only be populated where
# `git submodule status` works, which requires the .git this branch tests for
# — but the invariant is cheaper to state than to re-derive.
if [ "${#BROKEN[@]}" -gt 0 ] && [ ! -d .git ] && [ ! -f .git ]; then
  echo "doctor: dangling symlinks detected and no .git directory present:" >&2
  printf '  %s\n' "${BROKEN[@]}" >&2
  echo "" >&2
  echo "This checkout was likely created from a source archive (zip/tarball)" >&2
  echo "rather than 'git clone'. The submodule pattern this repo uses is not" >&2
  echo "compatible with archive downloads. Clone with --recurse-submodules" >&2
  echo "instead, or vendor the skill scripts manually." >&2
  exit 1
fi

if [ "$CHECK_ONLY" = "1" ]; then
  if [ "${#UNINIT[@]}" -gt 0 ]; then
    report_uninit
  fi
  if [ "${#BROKEN[@]}" -gt 0 ]; then
    echo "doctor: dangling symlinks detected:" >&2
    printf '  %s\n' "${BROKEN[@]}" >&2
    echo "Run 'git submodule update --init --recursive' to repair." >&2
    exit 1
  fi
  # An UNHELD path fails this mode, and it is the whole reason uninit_held
  # exists. --check-only changes nothing, so it never gets to see what survives
  # a repair — which means the exemption has to be read out of .gitmodules
  # here, or this mode reports the half-healed checkout and then signals "fine"
  # to the CI job branching on its exit code. That silence is the shape of the
  # defect #185 was filed for: something exited 0 and a consumer sat broken.
  if [ "${#UNHELD[@]}" -gt 0 ]; then
    echo "doctor: the paths above are not held by 'update = none' — this" >&2
    echo "doctor: checkout is half-healed. Run 'git submodule update --init" >&2
    echo "doctor: --recursive', or drop --check-only to self-heal." >&2
    exit 1
  fi
  check_only_registration_gate
  exit 0
fi

# Targeted remediation printed when an auth failure is detected — either by
# the pre-flight ping below or by classifying submodule init's stderr.
# Kept generic across hosts (github.com is the dominant case but we don't
# hard-code it in the message) and explicit about each layer the user
# might need to fix: agent reachable, key loaded, agent visible to
# subprocesses, fallback to HTTPS.
print_ssh_remediation() {
  cat >&2 <<'EOF'

doctor: the auth check above failed — auth to one of the submodule
remotes was refused. Common causes (and fixes):

  1. SSH agent not reachable from this shell.
       ssh-add -l
     "Error connecting to authentication agent" → start the agent and
     re-add keys.

  2. Agent has no identities loaded.
     Add the default key (macOS keychain integration):
       ssh-add --apple-use-keychain ~/.ssh/id_ed25519
     (adjust the key path if yours isn't id_ed25519 — `ls ~/.ssh/id_*`
     shows what's available.)
     And persist via ~/.ssh/config so the key auto-loads:
       Host github.com
         AddKeysToAgent yes
         UseKeychain yes
         IdentityFile ~/.ssh/id_ed25519

  3. Auth works in your terminal but not from a wrapper script.
       ssh -T git@github.com
     If that succeeds interactively but fails here, a wrapper in the
     chain (e.g. dev.sh) is scrubbing SSH_AUTH_SOCK from the env.

  4. Public submodule, no SSH credentials available.
     Force HTTPS for github.com globally (affects ALL repos on this
     machine — use only if you understand the scope):
       git config --global url."https://github.com/".insteadOf "git@github.com:"

EOF
}

# Companion remediation for the host-key-verification failure path. Surfaced
# when the pre-flight ping under StrictHostKeyChecking=yes is rejected
# because the remote's host key isn't in ~/.ssh/known_hosts. The agent
# remediation above doesn't apply here — the operator just needs to trust
# the host key.
print_host_key_remediation() {
  cat >&2 <<'EOF'

doctor: SSH refused to talk to one of the submodule remotes because its
host key isn't in ~/.ssh/known_hosts. Trust the host key (verify the
fingerprint against the forge's published list first):

  ssh-keyscan github.com >> ~/.ssh/known_hosts

GitHub publishes its current host-key fingerprints at
https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/githubs-ssh-key-fingerprints —
compare the ssh-keyscan output before appending. For other forges, check
their docs for the equivalent.

EOF
}

# Pre-flight: when .gitmodules references SSH remotes, verify SSH auth to
# each referenced host before attempting submodule init. Catches the
# common "agent not reachable / key not loaded" case with a clean
# message instead of letting submodule init produce a wall of clone
# errors. Skipped when .gitmodules is HTTPS-only or absent, and skippable
# entirely with --no-preflight.
preflight_ssh_check() {
  [ "$NO_PREFLIGHT" = "1" ] && return 0
  [ -f .gitmodules ] || return 0

  # Extract unique host names from SSH-style submodule URLs:
  #   url = git@<host>:<path>
  #   url = ssh://git@<host>[:<port>]/<path>
  local hosts
  hosts="$(awk '
    /^[[:space:]]*url[[:space:]]*=[[:space:]]*git@/ {
      # url = git@host:path → split on @ and :
      sub(/^[^@]*@/, "", $0); sub(/:.*$/, "", $0); print
    }
    /^[[:space:]]*url[[:space:]]*=[[:space:]]*ssh:\/\/git@/ {
      # url = ssh://git@host[:port]/path → strip scheme+user, then host
      sub(/^.*@/, "", $0); sub(/[:\/].*$/, "", $0); print
    }
  ' .gitmodules | sort -u)"
  [ -n "$hosts" ] || return 0

  local host out failed=0
  local -a auth_failed=()
  local -a hostkey_failed=()
  for host in $hosts; do
    # GitHub (and most forges) return exit 1 even on successful auth
    # because there's no shell to allocate ("PTY allocation request
    # failed" / "successfully authenticated"). The reliable signal is in
    # the output, not the exit code. Two failure modes worth
    # distinguishing:
    #
    #   - "Permission denied (...)" — auth refused. The parenthesized
    #     methods vary by server config (publickey / password /
    #     publickey,password,keyboard-interactive / etc.), so we match
    #     on the open-paren form to catch all variants without false-
    #     positiving on banners that happen to contain the literal
    #     string "Permission denied".
    #   - "Host key verification failed" — server's host key isn't in
    #     known_hosts. We run with StrictHostKeyChecking=yes
    #     deliberately: the alternative (accept-new) silently expands
    #     the operator's known_hosts on first contact, which is a
    #     security choice this script shouldn't make on the operator's
    #     behalf. BatchMode=yes prevents the script from hanging on the
    #     interactive trust prompt.
    #
    # Other failures (DNS, timeout, network) are not classified — we
    # don't want false positives that block valid retries on flaky
    # network conditions.
    out="$(ssh -T -o BatchMode=yes -o ConnectTimeout=3 \
              -o StrictHostKeyChecking=yes "git@${host}" 2>&1 || true)"
    if printf '%s\n' "$out" | grep -qE "Permission denied \("; then
      auth_failed+=("$host")
      failed=1
    elif printf '%s\n' "$out" | grep -qi "Host key verification failed"; then
      hostkey_failed+=("$host")
      failed=1
    fi
  done

  if [ "$failed" -eq 1 ]; then
    if [ "${#auth_failed[@]}" -gt 0 ]; then
      echo "doctor: SSH pre-flight failed — agent cannot authenticate to: ${auth_failed[*]}" >&2
      print_ssh_remediation
    fi
    if [ "${#hostkey_failed[@]}" -gt 0 ]; then
      echo "doctor: SSH pre-flight failed — host key not trusted for: ${hostkey_failed[*]}" >&2
      print_host_key_remediation
    fi
    return 1
  fi
  return 0
}

if ! preflight_ssh_check; then
  exit 1
fi

# Both reasons are printed, not whichever one was checked first. An operator
# watching a slow clone should see everything that provoked it — reporting one
# of two causes is how the second one gets rediscovered later as a surprise.
if [ "${#UNINIT[@]}" -gt 0 ]; then
  report_uninit
fi
if [ "${#BROKEN[@]}" -gt 0 ]; then
  echo "doctor: dangling symlinks detected — initializing submodules..." >&2
else
  echo "doctor: initializing submodules..." >&2
fi

# Capture stderr for post-hoc classification while also streaming it live
# so the user sees git's output during slow clones. We use a named pipe
# (fifo) + explicit-backgrounded tee with a known PID instead of the
# more compact `2> >(tee … >&2)` process-substitution form: bash 3.2
# (the default on macOS without Homebrew) does not track process
# substitutions in the jobs table, so `wait` can't reliably reap the
# tee, leaving a microsecond-wide race between tee's final flush and
# our grep. A real backgrounded job with `wait "$TEE_PID"` works on
# every bash from 3.2 onward. Both temp paths live inside a single
# mktemp -d directory so the trap can `rm -rf` once.
SUBMODULE_TMP="$(mktemp -d "${TMPDIR:-/tmp}/doctor-submodule.XXXXXX")"
# Install the cleanup trap before any further setup that could fail (mkfifo,
# tee &) so a partial-init failure still removes the tempdir.
trap 'rm -rf "$SUBMODULE_TMP"' EXIT
SUBMODULE_FIFO="$SUBMODULE_TMP/stderr"
SUBMODULE_ERR="$SUBMODULE_TMP/captured"
mkfifo "$SUBMODULE_FIFO"

tee "$SUBMODULE_ERR" < "$SUBMODULE_FIFO" >&2 &
TEE_PID=$!

RC=0
# When git exits, the fifo write side closes; tee reads EOF and exits.
git submodule update --init --recursive 2>"$SUBMODULE_FIFO" || RC=$?
# `|| true` so a non-zero tee exit (e.g., write error) doesn't trip set -e.
wait "$TEE_PID" || true

if [ "$RC" -ne 0 ]; then
  # Match the open-paren form of SSH auth refusal so we catch every
  # variant (publickey / password / publickey,password,keyboard-interactive
  # / ...). HTTPS auth has its own signature unrelated to SSH; "Could not
  # read from remote repository" appears for both SSH and HTTPS clone
  # failures rooted in auth.
  if grep -qE "Permission denied \(|Could not read from remote repository|Authentication failed for 'https://" "$SUBMODULE_ERR"; then
    print_ssh_remediation
  else
    echo "doctor: 'git submodule update --init --recursive' failed" >&2
  fi
  exit 1
fi

# Call site 2 of 2: the vendor tree may have only just become readable — call
# site 1 ran before the init and would have found nothing to sync against.
sync_self

# Call site 2 of 2, for the same reason — but only when call site 1 read no
# map, or a vendor that was already present would report its holds twice.
[ "$RETIRED_SEEN" = "1" ] || repoint_retired

# Re-check after self-heal.
scan_broken
if [ "${#BROKEN[@]}" -gt 0 ]; then
  echo "doctor: symlinks still dangling after submodule init:" >&2
  printf '  %s\n' "${BROKEN[@]}" >&2
  echo "" >&2
  echo "The .gitmodules entry for the vendor repo may be missing, or the" >&2
  echo "symlink target points to a path that does not exist upstream." >&2
  exit 1
fi

# A submodule that survives its own successful init is HELD or it is broken,
# and uninit_held is what tells them apart. Verified: with
# `submodule.<name>.update = none` in .gitmodules, `git submodule update --init
# --recursive` registers the path, prints "Skipping submodule", exits 0, and
# leaves `git submodule status` still showing '-'. That is a legitimate
# configuration, so failing on it would block every Phase 1 preflight in such a
# consumer forever, over a state where all the symlinks resolve and every skill
# is reachable.
#
# The exemption is for the held paths, not for the condition. A path that is
# NOT held and still uninitialized after a repair that was supposed to
# initialize it is an unrepaired failure, and this is the one place in the
# script that can say so with evidence — the init ran and the residue survived
# it. Blanket non-fatality here would have made the heal path quieter than
# --check-only, which is backwards: the mode that attempted a fix knows more.
scan_uninit
if [ "${#UNINIT[@]}" -gt 0 ]; then
  echo "doctor: still uninitialized after 'git submodule update --init --recursive':" >&2
  printf '  %s\n' "${UNINIT[@]}" >&2
fi
if [ "${#UNHELD[@]}" -gt 0 ]; then
  echo "doctor: and these are not held by 'update = none' in .gitmodules, so" >&2
  echo "doctor: the repair did not take:" >&2
  printf '  %s\n' "${UNHELD[@]}" >&2
  exit 1
fi

# Call site 2 of 2, for the same reason (#256): before the init there was no
# vendored skill to compare a consumer's regular file against.
#
# BELOW the post-heal gates, not above them. This report is advisory and the
# two checks above exit 1; printing a fork list ahead of a hard failure buries
# the failure under output the operator does not have to act on today.
check_silent_forks

[ "$VERBOSE" = "1" ] && echo "doctor: self-healed; all scanned symlinks resolve" >&2
exit 0
