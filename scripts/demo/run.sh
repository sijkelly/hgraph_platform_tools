#!/usr/bin/env bash
# Runs the scripted demo in Docker. See README.md beside this file.
#
#   scripts/demo/run.sh           start it, keeping what happened last time
#   scripts/demo/run.sh --fresh   start it from the beginning (do this before each showing)
#   scripts/demo/run.sh --stop    stop it
#   scripts/demo/run.sh --live <settings file>
#                                 have a real AI model read the messages, which may cost money
set -euo pipefail
cd "$(dirname "$0")/../.."

fresh=false stop=false settings=""
while [ $# -gt 0 ]; do
  case "$1" in
    --fresh) fresh=true ;;
    --live)
      [ -f "${2:-}" ] || { echo "--live needs the file that holds the API's AI model settings."; exit 2; }
      settings="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"
      shift
      ;;
    --stop) stop=true ;;
    *) sed -n '2,8p' "$0"; exit 2 ;;
  esac
  shift
done

# Named explicitly, so COMPOSE_FILE or COMPOSE_PROJECT_NAME in the shell cannot redirect this
compose() { docker compose -p hgraph-demo -f compose.demo.yaml "$@"; }

if $stop; then
  compose down
  exit
fi

docker info > /dev/null 2>&1 || { echo "Docker is not running. Start Docker Desktop and try again."; exit 1; }
for repo in hg_oap hgraph_oms_ui; do
  [ -d "../$repo" ] || { echo "$repo must be checked out next to this repository."; exit 1; }
done

# The demo has no AI model settings, and so cannot call one, unless a live run is asked for
export DEMO_MODEL_SETTINGS=/dev/null DEMO_STAGE_ARGS=""
if [ -n "$settings" ]; then
  export DEMO_MODEL_SETTINGS="$settings" DEMO_STAGE_ARGS="--live"
  echo "Live AI reading: each message sent makes one call to the AI model, which may cost money."
fi

if $fresh; then
  compose down --volumes  # only the demo's own data
fi
compose up --build --detach --wait

echo
echo "Client inbox and ETRM:  http://localhost:8090"
echo "Trading platform:       http://localhost:5180"
if command -v open > /dev/null; then
  open http://localhost:5180 http://localhost:8090
fi
