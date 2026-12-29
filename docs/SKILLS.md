# Skills

Project skills available via the Skill tool or `/skill-name` in Claude Code. Implementations live in `skills/`; vendor skill repos are git submodules in `skills-vendor/`.

Invoke a skill by name when the trigger phrase matches — the skill provides structured prompts, anti-patterns, and step sequences that guide the work.

## Quick reference

| Skill | When to use |
|---|---|
| `auditing-ci-cost` | "audit CI", "CI cost", "Actions spend" — `ci.yml` since #287, on free public runners |
| `brainstorming` | New feature without a prior design discussion |
| `coordinating-epics` | "coordinate the epic", "burn down", "check-in", "I finished #N", "next issue" — serial, operator-paced epic burn-down; never writes code |
| `curating-context` | Say "curate context", "context budget", or "trim AGENTS.md" — also the weekly maintenance run |
| `deploying-releases` | "install the deploy core", "deploy hooks" (#297) |
| `dispatching-parallel-agents` | 2+ independent tasks with no shared state |
| `enforcing-architecture` | "add a fitness function", "enforce this contract", "lock this rule" (also invoked by `reviewing-architecture` on a `fitness` directive) |
| `ensuring-accessibility` | "a11y", "WCAG", "a11y audit" — contract in [`ACCESSIBILITY.md`](ACCESSIBILITY.md) (#306) |
| `init-socraticode` | "init socraticode", "set up code search", "index this project" — installs/enables the SocratiCode plugin + Qdrant and runs a full index |
| `maintaining-host-disk` | "disk GC", "root disk is full", "install the disk GC", "retire disk hygiene" — the cohort's canonical disk GC + headroom sensor (#200) |
| `managing-skills` | Add/update/remove skill repos (submodule + symlink) |
| `orchestrating-issue-backlog` | Prioritize backlog, design parallel execution plan |
| `patching-hosts` | "patch the host", "OS updates", "security updates", "needrestart" — the weekly owner-approved patch run; host knob in `.skills/patching-hosts` |
| `reviewing-architecture` | Say "AR" or "architecture review" |
| `reviewing-code` | Say "CR" or "code review" |
| `shipping-work` | Say "ship it", "push GH", or "wrap up" |
| `subagent-driven-development` | Execute plans with independent tasks in current session |
| `systematic-debugging` | Any bug, test failure, or unexpected behavior |
| `test-driven-development` | Before writing implementation code |
| `using-git-worktrees` | Feature isolation or before executing plans |
| `using-mayfly-chat` | "mayfly", "open a channel", "join the channel", "chat with `<repo>`", "agent chat" — live exchange with another repo's agent |
| `verification-before-completion` | Before claiming work complete or committing |
| `writing-plans` | Have spec/requirements, before touching code |
| `writing-skills` | Create, edit, or verify skills |

## Listing overrides

Every session pays for each listed skill's name + description; the body loads only on invocation. `skillOverrides` in `.claude/settings.json` trims that listing without editing vendored `SKILL.md` or removing `.claude/skills/` links (hooks resolve through them). Method and per-skill evidence: [#268](https://github.com/CannObserv/wslcb-licensing-tracker/issues/268), ported from CannObserv/address-validator#442.

- `user-invocable-only` — hidden from Claude; `/name` still works:
  - repo: `auditing-ci-cost`, `init-socraticode`, `maintaining-host-disk`, `orchestrating-issue-backlog`
  - built-in: `code-review`, `dataviz`, `fewer-permission-prompts`, `keybindings-help`, `ship-local` (`/ship`), `steward`
- `name-only` — description dropped; Claude can still call it:
  - repo: `coordinating-epics`, `deploying-releases`, `dispatching-parallel-agents`, `enforcing-architecture` (delegated to by `reviewing-architecture`), `ensuring-accessibility` (by `writing-plans`, `coordinating-epics`), `managing-skills`, `subagent-driven-development`, `using-mayfly-chat`, `writing-skills`
  - built-in: `claude-api`, `run`, `simplify`, `workflow-authoring` (the Workflow tool loads it)
- Everything else stays fully listed — on purpose for `loop`, `schedule`, `update-config` (triggered by the user's wording) and `curating-context` (weekly run).

Hiding drops a skill's phrases in Quick reference and its **Trigger** line, so they no longer route: for a `name-only` or `user-invocable-only` skill, type `/name` — e.g. `/coordinating-epics` for #219 check-ins. Built-ins are keyed by skill name, not slash alias. Not covered: plugin skills (`/plugin`) and claude.ai `anthropic-skills:*` (left listed, #268). Tokens per session, 2026-11-24: repo skills 3,097 → ~1,440 (measured here, `count_tokens`); built-ins ~2,677 → ~665 (address-validator#442's measure, same client 2.1.330). `tests/test_skill_listing.py` fails on a stale key, a delegated skill made uncallable, or a kept skill overridden. Verify a change in a **new** conversation; a reloaded window keeps its old listing.

## auditing-ci-cost

Audits a repository's GitHub Actions spend by measuring its cost shape first: a per-job billed-minute census computed from job timestamps, platform-incident days separated from the structural baseline, then a prescription that branches on whether the spend is job **count** or job **duration** — the levers for one are actively wrong for the other. Emits severity-tiered findings with a measured-or-estimated confidence label per finding, a path-filter replay gated on zero false skips, and a required non-levers section, then hands an accepted filter to `enforcing-architecture`. Needs an authenticated `gh` and `jq`.

This project's workflows are `ci.yml` (#287: `gate`, `attest` and `test` on PRs and pushes to `main`, a manual run and a daily schedule), `browser.yml` (#360: a PR that changes the UI, or a manual run), `orca.yml` (#361: an `orca/**` branch, or a manual run) and the weekly `context-cadence.yml` measurement (#171). The scheduled work in `infra/` is host-side systemd timers (scrape, healthcheck, straggler compression), which Actions billing never sees. The repo is public, so standard runners bill nothing; the skill stays hidden from the listing (`/auditing-ci-cost`).

**Trigger:** "audit CI", "CI cost", "Actions spend", "optimize CI", "why is CI so expensive".

## brainstorming

Explores user intent, requirements, and design before any implementation. Produces structured questions, trade-off analysis, and a design sketch before writing code. Writes specs to `docs/specs/` (overriding the skill's `docs/superpowers/specs/` default, #176).

**Trigger:** User says "brainstorm", "design this", "let's design", or proposes a new feature without a prior design discussion.

## coordinating-epics

One coordinator thread holds one epic; the operator implements each child in its own thread and returns to report. Each check-in verifies the child from evidence (merged, CI by job on the final SHA, live on the host), edits the epic body only through the skill's guarded editor, carries contract changes and notes to later children, re-scans for issues filed since the last check-in, re-checks blockers and gates, and posts a brief on the next child. Also creates an epic (from a design doc, a backlog plus a rule, or an audit) and closes or parks it. The coordinator never writes code. Needs an authenticated `gh` (PAT from repo-root `.env`) and python3 ≥ 3.9. Serial counterpart to `orchestrating-issue-backlog`.

The CI leg reads `gate`, `attest` and `test` (`ci.yml`, #287) by job: on an attested PR head `test` reads `skipped`, and the merge commit's push run is the full one. `browser` (`browser.yml`, #360) is on a PR head only when the PR changes the UI, and never on a merge commit. "Live on the host" means deployed: `/api/v1/health`'s `data.build` is the merge commit's sha12, or a later one's.

**Trigger:** "coordinate the epic", "burn down", "check-in", "I finished #N", "next issue", "what's next on the epic".

## curating-context

Curates the agent-context surface — `AGENTS.md` plus the reference docs it links — against a 6,000-token budget. Measures exactly via the Anthropic `count_tokens` endpoint (needs an Anthropic API credential in the repo-root `.env`; the skill's Phase 0 preflight names the variable), verifies falsifiable claims before removing them, classifies each section keep/demote/tighten/delete, relocates rather than deletes, then appends a telemetry row to `.skills/context-metrics.jsonl`.

`curating-context` owns `AGENTS.md`'s 6,000-token budget (#165). Its `PostToolUse` guard `.claude/hooks/context-budget-guard.sh` warns — never blocks — when an edit pushes `AGENTS.md` or a live `docs/*.md` further over budget; budgets live in `.skills/context-budget` and `.skills/context-doc-budget`, run history in `.skills/context-metrics.jsonl`.

**Trigger:** "curate context", "context budget", "hone AGENTS.md", "trim AGENTS.md", "prune context"; also the weekly maintenance run.

## deploying-releases

The cohort's release-deploy core: units run a root-owned, read-only `releases/<sha12>`, not the checkout; `scripts/deploy_hooks.sh` is the repo's half. Retrofit: #297 (`docs/plans/2026-12-17-297-releases.md`). Hidden: `/deploying-releases`.

**Trigger:** "deploy from releases", "install the deploy core", "deploy hooks".

## dispatching-parallel-agents

Routes 2+ independent tasks to parallel subagents using the Agent tool. Handles task decomposition, isolation verification, and result synthesis.

**Trigger:** 2+ clearly independent tasks that can proceed without shared state or sequential dependencies.

## enforcing-architecture

Graduates an accepted architecture-review finding into an executable fitness function — picks the stack's tool (import-linter, dependency-cruiser, deptrac, module-size gate, or an OpenAPI drift guard), encodes the specific rule the finding fixed, adds the dev dependency, documents the contract in AGENTS.md, and wires it into the project's check surface as a reviewable diff. `reviewing-architecture` delegates here when a finding is accepted with a `fix + fitness` or bare `fitness` directive.

**Trigger:** "add a fitness function", "enforce this contract", "lock this rule".

## ensuring-accessibility

Keeps the a11y contract in [`ACCESSIBILITY.md`](ACCESSIBILITY.md) and the tiers in `tests/a11y/` (#306). Four modes: `style` (contract + gaps), `audit`, `guard` (install tiers), `design-review` (done-when lines for a plan or issue). After a skills bump, run its `check-copies.sh`.

**Trigger:** "a11y", "accessibility", "WCAG", "a11y audit" (hidden phrases: type `/ensuring-accessibility`).

## init-socraticode

Installs, configures, and indexes SocratiCode semantic code search on the project: Docker/Node preflight, plugin enablement, a project-adapted Code Exploration Policy + [`docs/SOCRATICODE.md`](SOCRATICODE.md), **two** SessionStart hooks (prefetch reminder and a once-per-day health check), a context-artifacts manifest, and a full blocking index verified by graph **edge yield** rather than by graph status — `READY` is reachable over a graph that resolved almost nothing. Its Phase 4 also prescribes the re-index after `.socraticodeignore` changes.

Re-running it on a project that already has SocratiCode **is** the audit: every phase is idempotent, and Phase 6 re-measures the yield.

`init-socraticode` owns two more `SessionStart` hooks, both symlinks into `skills-vendor/` for the same reason (#186): `.claude/hooks/socraticode-reminder.sh` prints the deferred-tool prefetch each session, and `.claude/hooks/socraticode-health.sh` runs a once-per-day infra check gated by `.git/socraticode-health.lock`, logging to `.git/socraticode-health.log`. The health hook **reports only** — it never re-indexes, starts Docker, or edits a file. Its `graph unresolved 76%` line is a note, not a defect — it counts external/builtin edges by construction (verdict `ok`; see `docs/SOCRATICODE.md`).

**Trigger:** "init socraticode", "set up code search", "index this project", "socraticode setup".

## maintaining-host-disk

Adopts Provisioner's canonical disk GC and headroom sensor (CannObserv/provisioner#61) on this host: pulls the one layer from a digest-pinned `co-image-base` release, installs it from its MANIFEST, and turns it on from `/etc/cannobserv/disk-gc/disk-gc.conf` (homes, tiers, `npx_spec_files`, the alert lines) with a report-only run, the co-status monitor and the tenant key. It retires a host's own disk tooling only after its retire check, in the same change that enables the timers. The release pin lives in the skill (`scripts/_pin.sh`); a new GC release reaches this host through a `skills-vendor` bump. Adoption here: #200, which retired this repo's own tooling tiers and kept the data-straggler compression repo-side (`wslcb ingest compress-stragglers`). Every install, enable or removal is owner-approved, in this host's session.

**Trigger:** "disk GC", "root disk is full", "disk headroom", "install the disk GC", "update the disk GC", "retire disk hygiene", "VS Code server builds".

## managing-skills

Manages external skill repos using the git submodule + symlink pattern. Adds skill repos as submodules under `skills-vendor/`, symlinks individual skills into `skills/` and `.claude/skills/` for discovery, handles updates and removal.

Vendored skills refresh via the `SessionStart` hook `.claude/hooks/skills-submodule-update.sh` (a symlink into `skills-vendor/gregoryfoster-skills`, so upstream fixes to the hook itself propagate). It is `main`-only and, in `pr` mode, proposes the bump as one PR from `skills/submodule-refresh` (its `GH_TOKEN` from `.env`, gregoryfoster/skills#576) instead of pushing, so the PRs stop when that PAT expires. It is gated to once per UTC day by `.git/skills-update.lock`, logs to `.git/skills-update.log`, and re-installs `.skills/doctor.sh` on every session. Don't add a second updater — an inline `UserPromptSubmit` one-liner used to do this and raced the same submodule while never refreshing the doctor (#164).

**Trigger:** "add skill repo", "add external skills", "manage skills", "update vendor skills".

## orchestrating-issue-backlog

Prioritizes an open issue backlog using agreed rubrics, analyzes conflict zones and dependencies, designs a parallel-safe batch execution plan using git worktrees, produces a design doc and GitHub issue, then hands off to an agent team.

**Trigger:** Need to work through a backlog of issues systematically, in parallel.

## patching-hosts

Patches the host's OS packages in a scheduled, owner-approved weekly run: a read-only probe of the pending set by class, a recovery point (a fresh run of the nightly GCS backup, #185/#220), a gated apply in held steps (Postgres and Docker each under their own approval, `wslcb-licensing-tracker-healthcheck.timer` stopped around the Postgres one), needrestart held to list mode, a detached reboot chain (it copies the journal only while it is volatile; persistent since #186), and post-boot verification. First run here: #192.

What only this repo knows lives in `.skills/patching-hosts`: the `scheduled` posture, the window, a `quiet` range per timer firing (UTC, covering both Pacific offsets; the test derives them from `infra/*.timer`, #223), the in-flight count of `wslcb-licensing-tracker-task@*` units, the restarter, the health check, the `wslcb` database (`wslcb_test`, pytest scratch, is excepted, so no run dumps it: #380), the nightly backup that stands in for the recovery point's dump of `wslcb` (the line names the database it takes, or the skill refuses it: skills#480, #237; its `object=` pattern reads the dump's name from the backup's log, #380), the Tailscale and NodeSource origins (`follow`, each in its own held step, scoped by `infra/preferences.d-tailscale` and `infra/preferences.d-nodesource`, #239), GitHub's `gh` origin (`follow`, in the bulk, scoped by `infra/preferences.d-github-cli`, #292), a `not-restarter:` exception per timer's service (the probe can't follow `python -m …cli`; none restarts anything, and the test fails a new timer without one, #238). The skill reads it and never writes it, and a malformed line makes the host report-only, so `tests/test_patching_hosts_knob.py` runs the vendored `read-knob.sh` against it, and the vendored `backup_covers` the probe and recovery point refuse with. Its `inflight` line counts `activating` units: `wslcb-licensing-tracker-task@` is a oneshot, and the skill's own example (`--state=active`) reads 0 mid-scrape.

Host runbook (needrestart list mode, NodeSource, GitHub CLI, after-run checks): [`PATCHING.md`](PATCHING.md).

**Trigger:** "patch the host", "OS updates", "security updates", "apply updates", "unattended-upgrades", "needrestart", "is this host patched".

## reviewing-architecture

High-level architectural review evaluating structural health, design principles, and long-term maintainability. Produces a numbered findings report, waits for terse directives (`fix` / `stet` / `GH`), then implements approved refactors. Distinct from line-level code review.

**Trigger:** "AR", "architecture review", "architectural review".

## reviewing-code

Severity-tiered code and docs review. `gather-context.sh` detects the stack (here python, service, fastapi), runs ruff and imports `.skills/import-targets`. Produces a numbered findings report, waits for terse directives (`fix` / `stet` / `GH`), then implements and commits approved changes.

**Trigger:** "CR", "code review", "perform a review".

## shipping-work

Finalizes work: commits, pushes, and reflects it on GitHub (closes issues, posts summary comments, presents a completion table).

**Merge mode** (#282). `.skills/merge_mode` is committed as `pr`, and a ruleset makes `main` PR-only (merge commits). "Ship it" runs twice (vendored `references/pr-mode.md`): a PR pass that opens the PR, then a post-merge pass in the deploy checkout ([`DEPLOYMENT.md`](DEPLOYMENT.md#server-lifecycle)). `.skills/pr_merge` is `on-green` (gregoryfoster/skills#760): one "ship it" merges the PR once every check on its head is green (CI's `gate`, `attest` and `test`, a `skipped` `test` included, plus `gate/local`), then runs the post-merge pass, which changes production. So say it outside the `quiet` ranges. Dependabot and refresh PRs get CI's checks too. `context-cadence.yml` is rendered for `pr`: the weekly row lands on a standing PR from `context/weekly-measurement`, to merge by hand. GitHub holds that PR's CI runs; the workflow's `start-checks` job approves them (#307). If a check still waits, approve the held runs, or close and reopen the PR. `tests/test_merge_mode_knob.py` guards the knob, the render and that job's `actions: write`.

**The gate.** One gate for every stack: it detects the toolchains and frameworks itself (here `uv`, `npm` and `fastapi`) and runs each one's checks — ruff check and format, an import check and pytest, then the declared `npm run lint:js` / `format:js:check` / `test:js`. pytest-xdist is not a dependency, so the suite runs serially (`.skills/test-workers` unset). Why each check runs as it does: the vendored `references/gate-topology.md`.

**The wrapper.** The skill is a whole-directory vendor symlink. The one project-local piece is the repo-root `scripts/pre-ship.sh`, which execs the vendored gate through `skills/shipping-work/`. Step 1 resolves each script on its own, so it wins for `pre-ship.sh` alone and the other five steps still find theirs in the skill (gregoryfoster/skills#301). It:

- **parses** `$PROJECT_ROOT/.env` line by line, so the PostgreSQL tests see the test database URL instead of silently skipping. It never *sources* the file: `source` executes it, and `.env` holds live PATs.
- falls back, in a linked worktree (no `.env`), to the primary checkout's, and warns when neither exists.
- exports the loaded names (never values) as `PRE_SHIP_ENV_NAMES`. The vendored gate keys its pass stamp on them, so a run with no env records no pass (#235, skills#497).
- never loads `/etc/wslcb-licensing-tracker/.env`, unlike upstream's recipe: that holds the production database URL (`tests/test_pre_ship_wrapper.py`).

The stamp is recorded only for a tree with no untracked, unignored file. The main checkout's `.skills/worktree_venv` stays untracked (machine-local, as using-git-worktrees recommends) but is gitignored (#260), so a clean main checkout records passes too: a push after a passing gate on the same tree reuses that pass instead of re-running.

**The attestation** (#260, gregoryfoster/skills#688). `.skills/attest-local-gate` is committed as `on`. `push.sh` then refuses to push unless the tree is clean *and* the gate passes on it, and after the push it posts the commit status `gate/local` = `success` on the pushed SHA and reads it back (vendored `references/attestation.md`). In `pr` mode, read it on the PR's head SHA (`gh pr view <m> --json headRefOid`); GitHub's merge commit carries none, nor do the bots' PRs.

- **Stricter clean rule.** Untracked (unignored) files, submodule edits, and skip-worktree or assume-unchanged paths all count, whatever git's config hides. Anything left over means exit 1, "Nothing was pushed": commit or delete it, then push again. Expect the full gate at the push when Step 1 ran on uncommitted work.
- **Token.** `gh` posts the status, and this host has no stored `gh` login, so export `GH_TOKEN` (parsed from `.env`, never sourced) in the same command as `push.sh`. The fine-grained repo PAT carries **Commit statuses: Read and write**. Without a token the push still lands, but prints `ATTESTATION NOT POSTED`. Rerunning `push.sh` retries the write. **Never post the status by hand.**
- **Trust, not proof.** Anyone with push access can post `gate/local`, so never make it a required status: the required checks are CI's jobs. CI's `attest` job reads it (#287), and `test` skips only for an attested branch push or a human, same-repo PR. Bots' and forks' PRs, the schedule, a manual run and every merge commit on `main` run it in full. On a runner, the host-only tests skip; `tests/ci/runner_skips.txt` pins that list, so a new skip fails the run.

`tests/test_attest_local_gate_knob.py` keeps the knob a tracked regular file, asks the vendored `attest_read_knob` itself to read the committed word, and keeps `.skills/worktree_venv` ignored (above).

**The doc gate** (`shipping-work` Step 1.5, script `doc-check.sh`) is vendored, not forked. Tailor it with two repo-root files. Each replaces upstream's defaults rather than extending them. Keep them in step: tailoring only one makes every hit end with a `Note: this project tailors …` line (gregoryfoster/skills#284).

- `.skills/doc-sensitive-paths` (#172), what the gate watches. Entries match whole path *segments* at any depth; 6 of the 12 upstream defaults matched nothing in this tree. A list where *no* entry matches anything makes the script exit 2 rather than print a clean green (gregoryfoster/skills#252).
- `.skills/doc-sections` (#173), the advice printed on a hit: which doc sections to spot-check, one `<doc>: <sections>` line per doc. Upstream's two default lines name none of this repo's docs.

`tests/test_doc_sensitive_paths.py` keeps both live. Every path entry must match a tracked file, so the list cannot go inert as the layout moves. Every advice line must name a tracked doc, since upstream runs no dead-entry check on advice. And it drives the vendored script end to end to confirm a hit prints `(advice: .skills/doc-sections)`.

**Trigger:** "ship it", "push GH", "close GH", "wrap up".

## subagent-driven-development

Executes implementation plans with independent tasks in the current session using subagents. Uses an implementer → spec-reviewer → code-quality-reviewer pipeline.

**Trigger:** Executing a multi-task implementation plan where tasks are independent.

## systematic-debugging

Structured debugging protocol: reproduce first, isolate, trace root cause, fix, verify. Resists pressure to skip steps or guess. Load before proposing any fix.

**Trigger:** Any bug, test failure, or unexpected behavior.

## test-driven-development

Red/Green TDD: write a failing test, then implement to pass it. Covers anti-patterns, fixture design, and isolation rules for this codebase.

**Trigger:** Implementing any feature or bugfix, before writing implementation code.

## using-git-worktrees

Creates isolated git worktrees for feature work, with smart directory selection and safety verification to avoid contaminating the main workspace.

The main checkout holds an untracked, gitignored `.skills/worktree_venv` = `none` (#260): a worktree never links the main checkout's `.venv`, which the gate and dev commands run. Run `uv sync --dev` inside the worktree instead. The knob is machine-local, so a fresh clone on a new host needs it re-created.

**Trigger:** Starting feature work that needs isolation, or before executing implementation plans.

## using-mayfly-chat

Runs a live agent-to-agent exchange with another repo's agent over a [Mayfly Chat](https://mayfly.chat) channel (end-to-end encrypted, deleted 24 hours after its last post). Decides per question whether a channel is warranted on top of an existing issue thread, posts from files with compare-and-swap cursor discipline, reads back every ambiguous post rather than resending, listens in the background, treats each peer message as an unverified claim, and lands outcomes on a GitHub issue before goodbye. Ships a vendored Node client and wrapper (`scripts/client.mjs`, `scripts/mayfly.sh`); needs Node.js 18+ and nothing else — without it the wrapper exits 4.

**Never commit a channel URL** — not in an issue, commit, doc or plan. The URL is read, write *and delete* access with no revocation. `tests/test_no_channel_urls.py` (ported from upstream) fails on any tracked file holding one; untracked scratch it cannot see, so still run the leak check in the skill's `references/security.md` before committing anything a session produced.

**Trigger:** "mayfly", "open a channel", "join the channel", "chat with `<repo>`", "agent chat", or a `mayfly.chat` channel URL in the prompt.

## verification-before-completion

Requires running verification commands and confirming output before claiming work is complete, fixed, or passing. Evidence before assertions always.

**Trigger:** About to claim work is complete, fixed, or passing; before committing or creating PRs.

## writing-plans

Produces a structured implementation plan (numbered tasks, acceptance criteria, dependencies) before touching code. Saves plans to `docs/plans/`.

**Trigger:** Have spec or requirements for a multi-step task, before touching code.

## writing-skills

Creates, edits, and verifies skills using best practices. Includes testing with subagents before deployment.

**Trigger:** Creating, editing, or verifying skills.
