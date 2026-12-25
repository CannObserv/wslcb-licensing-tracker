#!/usr/bin/env bash
# init-project-fastapi-ci-service: version 1
# init-project-fastapi-ci-service-sha256: b50e43fa2bf0d513f7105611fb5e5a9be2c130ec288379a6d57fbddc61341158
#
# Start a CI job's service container, from a second registry when the first
# refuses the pull (gregoryfoster/skills#854). Copied to scripts/ci_service.sh;
# a step in ci.yml runs it in place of `services:`, which takes one image: when
# that image's registry refuses, the job fails before any step, and the commit
# has no verdict. Never edited here: raise a change upstream, or the next copy
# drops it. The guard (tests/ci/test_ci_workflow.py) fails on an edit and warns
# when the vendored skill has a newer version.
#
# The registries, in the order tried. Docker Hub itself is never one: its token
# service failing is what this replaced (skills#793).
#   mirror.gcr.io caches Docker Hub, and started Postgres in 43 of 43 runs at
#     CannObserv/wslcb-licensing-tracker. It refuses a tag it hasn't cached when
#     its quota of reads from Docker Hub is spent (`Quota exceeded`), by others'
#     pulls too.
#   ECR Public has its own copy, so it covers that, and Docker Hub being down.
#     It caps anonymous pulls by source IP, which GitHub's runners share: three
#     refusals in two days (`Data limit exceeded`).
#
# A tag can name a newer build in one registry than the other for a while after
# a release. For a throwaway database that is a patch release at most; a job
# that needs one build passes a digest, postgres@sha256:<digest>.
#
# Needs bash and Docker 25 or later (--health-start-interval), as GitHub's
# runners have; `timeout`, when there is one, bounds each pull.
set -euo pipefail

IMAGE=""
NAME=""
HEALTH=""
WAIT=60
PULL_TIMEOUT=120
OPTS=()

usage() {
  cat <<'USAGE'
Usage: scripts/ci_service.sh --image <name:tag> --name <container> --health-cmd <cmd>
                             [--publish <host:container>]... [--env <K=V>]...
                             [--wait <s>] [--pull-timeout <s>]
       scripts/ci_service.sh --refs <name:tag>

Pulls the image from the first registry that serves it (mirror.gcr.io, then
ECR Public), starts it detached, and returns once its health check passes.

  --image <name:tag>    an Official Image by its bare name (postgres:16), or
                        valkey/valkey:<tag>; never with a registry
  --name <container>    the container's name, for `docker logs` in a later step
  --health-cmd <cmd>    run in the container; pg_isready and mysqladmin need
                        -h 127.0.0.1
  --publish <h:c>       a port on the runner, as in `services:`; repeatable
  --env <K=V>           the container's environment; repeatable
  --wait <s>            how long it may take to get healthy (60)
  --pull-timeout <s>    how long one registry may take (120)
  --refs <name:tag>     print what would be pulled, in order, and stop

Exit 0 healthy, 1 no registry served it or it never got healthy, 2 usage.
USAGE
}

say() { echo "ci_service: $*" >&2; }
broke() {
  say "$*"
  exit 2
}
# An annotation on the run's page, on GitHub only.
annotate() { # <warning|error> <message>
  [[ "${GITHUB_ACTIONS:-}" != true ]] || echo "::$1 title=ci_service::$2"
}

# The image in each registry, in the order tried. An Official Image has one
# path rule per registry. Any other needs its publisher's own ECR alias, which
# need not be the Docker Hub name's owner, so each is listed by hand.
refs() { # <name:tag>
  local name="${1%%[:@]*}"
  local tag="${1#"$name"}"
  [[ "$tag" == [:@]?* && "$tag" != */* && "$tag" != *[[:space:]]* ]] ||
    broke "'$1' is not <name:tag>: give an Official Image's bare name and a tag, as postgres:16"
  if [[ "$name" =~ ^[a-z0-9]+([._-][a-z0-9]+)*$ ]]; then
    printf '%s\n' "mirror.gcr.io/library/$1" "public.ecr.aws/docker/library/$1"
    return
  fi
  case "$name" in
  valkey/valkey) printf '%s\n' "mirror.gcr.io/$1" "public.ecr.aws/$1" ;;
  *) broke "'$1' is no Official Image's bare name, nor one refs() lists: the registries are this script's to choose" ;;
  esac
}

while (($#)); do
  case "$1" in
  -h | --help)
    usage
    exit 0
    ;;
  --refs | --image | --name | --health-cmd | --publish | --env | --wait | --pull-timeout)
    (($# >= 2)) || broke "$1 needs a value (see --help)"
    case "$1" in
    --refs)
      refs "$2"
      exit 0
      ;;
    --image) IMAGE="$2" ;;
    --name) NAME="$2" ;;
    --health-cmd) HEALTH="$2" ;;
    --publish | --env) OPTS+=("$1" "$2") ;;
    --wait) WAIT="$2" ;;
    --pull-timeout) PULL_TIMEOUT="$2" ;;
    esac
    shift 2
    ;;
  *) broke "unknown option $1 (see --help)" ;;
  esac
done
[[ -n "$IMAGE" ]] || broke "--image is missing (see --help)"
[[ -n "$NAME" ]] || broke "--name is missing (see --help)"
[[ -n "$HEALTH" ]] || broke "--health-cmd is missing (see --help)"
[[ "$WAIT" =~ ^[1-9][0-9]*$ && "$PULL_TIMEOUT" =~ ^[1-9][0-9]*$ ]] ||
  broke "--wait and --pull-timeout take whole seconds"
# While they initialise, the Postgres, MariaDB and MySQL images run a temporary
# server that listens on the socket only, then stop it. A check over the socket
# passes there, and the job's first connection is refused. MariaDB's and
# MySQL's clients read `localhost` as the socket too.
if [[ "$HEALTH" == *pg_isready* && ! "$HEALTH" =~ [[:space:]](-h|--host) ]]; then
  broke "--health-cmd: pg_isready needs -h 127.0.0.1, or it passes while the image is still initialising"
fi
if [[ "$HEALTH" =~ (mysqladmin|mariadb-admin) && "$HEALTH" != *127.0.0.1* ]]; then
  broke "--health-cmd: ${BASH_REMATCH[1]} needs -h 127.0.0.1, or it passes while the image is still initialising"
fi

list="$(refs "$IMAGE")" || exit 2

bounded=()
if command -v timeout >/dev/null 2>&1; then bounded=(timeout -k 10 "$PULL_TIMEOUT"); fi

served=""
missing=()
tried=0
while read -r ref; do
  tried=$((tried + 1))
  began=$SECONDS
  code=0
  # stdin is the list this loop reads.
  answer="$(${bounded[@]+"${bounded[@]}"} docker pull --quiet "$ref" 2>&1 </dev/null)" || code=$?
  if ((code == 0)); then
    served="$ref"
    echo "ci_service: pulled $ref in $((SECONDS - began)) s"
    break
  fi
  # 124: it stopped at the TERM. 137: it needed the KILL ten seconds later.
  ((code != 124 && code != 137)) || answer="no answer in $PULL_TIMEOUT s"
  answer="$(tail -n 1 <<<"$answer")"
  say "$ref: $answer"
  annotate warning "$ref: $answer"
  # A registry's own answer, never `docker: command not found`.
  [[ "$answer" != *"manifest unknown"* && "$answer" != *": not found" ]] || missing+=("$ref")
done <<<"$list"
if [[ -z "$served" ]]; then
  why="no registry served $IMAGE"
  if ((${#missing[@]} == tried)); then
    why+=": no registry has that tag, so check it"
  elif ((${#missing[@]} > 0)); then
    why+=": ${missing[0]} does not exist, so check the tag; if it is right, re-run the failed job"
  else
    why+=": re-run the failed job, which gets another runner"
  fi
  say "$why"
  annotate error "$why"
  exit 1
fi

# Checked every second until the first pass, then every five.
began=$SECONDS
docker run --detach --name "$NAME" ${OPTS[@]+"${OPTS[@]}"} \
  --health-cmd "$HEALTH" --health-interval 5s --health-timeout 5s \
  --health-start-period "${WAIT}s" --health-start-interval 1s \
  "$served" >/dev/null || {
  say "docker could not start $NAME from $served"
  annotate error "docker could not start $NAME from $served: its reason is in the log"
  exit 1
}

gave_up() { # <why>
  say "$NAME: $1"
  say "its health check's last answers:"
  docker inspect --format '{{range .State.Health.Log}}{{.ExitCode}} {{.Output}}{{end}}' "$NAME" >&2 || true
  say "its log:"
  docker logs "$NAME" >&2 || true
  annotate error "$NAME ($served): $1"
  exit 1
}

while :; do
  state="$(docker inspect --format '{{.State.Status}} {{.State.Health.Status}}' "$NAME")" ||
    gave_up "docker inspect failed"
  case "$state" in
  "running healthy") break ;;
  running* | created*) ;;
  *) gave_up "stopped before it was healthy ($state)" ;;
  esac
  ((SECONDS - began < WAIT)) || gave_up "not healthy after $WAIT s"
  sleep 0.5
done
echo "ci_service: $NAME is healthy after $((SECONDS - began)) s"
