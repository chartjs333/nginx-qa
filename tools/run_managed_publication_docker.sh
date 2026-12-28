#!/usr/bin/env bash
# Never use production credentials, expose host ports, or mount Docker socket.
set -euo pipefail
umask 077
root="$(mktemp -d)"
suffix="$(python -c 'import secrets; print(secrets.token_hex(8))')"
network="git-staging-${suffix}"
server="git-staging-${suffix}"
image="nginx-qa-publication-staging:${suffix}"
cleanup() {
    docker rm -f "$server" >/dev/null 2>&1 || true
    docker network rm "$network" >/dev/null 2>&1 || true
    docker image rm "$image" >/dev/null 2>&1 || true
    rm -rf -- "$root"
}
trap cleanup EXIT
python -m tools.smoke_managed_publication_docker provision "$root"
docker build -f Dockerfile.publication-staging -t "$image" .
docker network create --internal "$network" >/dev/null
docker run -d --name "$server" --network "$network" --network-alias git-staging \
    --mount "type=bind,source=$root/server,target=/seed,readonly" \
    --security-opt no-new-privileges:true "$image" serve /seed >/dev/null
if ! docker run --rm --network "$network" \
    --mount "type=bind,source=$root/client,target=/credentials,readonly" \
    --security-opt no-new-privileges:true "$image" client /credentials; then
    docker logs "$server" || true  # only redacted server phase messages
    exit 1
fi
