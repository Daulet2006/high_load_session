#!/bin/sh
# Runs the demo and failure scripts on macOS (zsh) and Linux (bash) with nothing but Docker:
# the PowerShell scripts run in a small container with pwsh and the docker CLI.
#   ./run.sh demo        ./run.sh chaos/leader-failover        ./run.sh demo -NoPause
set -e
cd "$(dirname "$0")"
if [ -z "$1" ]; then
  echo "usage: ./run.sh demo | seed | chaos/<name> [-NoPause]"
  echo "failure scenarios:"
  for f in scripts/chaos/*.ps1; do echo "  chaos/$(basename "$f" .ps1)"; done
  exit 1
fi
script=$1; shift
docker build -q -t omnistock/scripts scripts >/dev/null
tty=; [ -t 0 ] && tty=-t
# Services are reached on their published ports via host.docker.internal;
# HOST_ROOT is the repo path the Docker daemon sees, for k6 and Go containers.
exec docker run --rm -i $tty \
  -v /var/run/docker.sock:/var/run/docker.sock -v "$PWD:/w" -w /w \
  --add-host host.docker.internal:host-gateway \
  -e OMNI_HOST=host.docker.internal -e HOST_ROOT="$PWD" \
  omnistock/scripts pwsh -NoProfile -File "scripts/$script.ps1" "$@"
