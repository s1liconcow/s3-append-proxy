#!/bin/bash
# Deploys to Fly.io, or updates a deployment that this script made.
#
#   deploy/fly/deploy.sh single|ha|sqlite APP REGION [ORGANIZATION]
#
# VOLUME_GB sets the size of new volumes, 1 for the SQLite demo and 10 otherwise.
set -euo pipefail

mode=${1:-} app=${2:-} region=${3:-} organization=${4:-personal}
image=deploy/image
demo=false
if [[ $mode == sqlite ]]; then
  mode=ha
  demo=true
  image=deploy/fly/sqlite
  VOLUME_GB=${VOLUME_GB:-1}
  if [[ ! $app =~ ^[a-z0-9][a-z0-9-]{1,55}[a-z0-9]$ ]]; then
    echo "Supply a dedicated Fly app name, 3 to 57 lowercase letters, digits or hyphens." >&2
    exit 2
  fi
fi
if [[ $mode != single && $mode != ha ]] || [[ -z $app || -z $region ]]; then
  sed -n '2,6p' "$0" >&2
  exit 2
fi
root=$(cd "$(dirname "$0")/../.." && pwd)
fly=$(command -v fly || command -v flyctl) || { echo "install flyctl first" >&2; exit 1; }
voters=(1)
[[ $mode == ha ]] && voters=(1 2 3)

if ! "$fly" status --app "$app" >/dev/null 2>&1; then
  if $demo && [[ -n ${GITHUB_ACTIONS:-} ]]; then
    echo "The demo workflow needs an existing, dedicated app and its deploy token." >&2
    exit 1
  fi
  "$fly" apps create "$app" --org "$organization"
fi

secrets=$("$fly" secrets list --app "$app" --json)
has() { grep -q "\"$1\"" <<<"$secrets"; }

if $demo; then
  if has APPEND_BEARER_TOKEN && ! has DEMO_PEER_KEY; then
    echo "Use a new Fly app. An existing append cluster cannot switch to the demo." >&2
    exit 1
  fi
  if ! has APPEND_BEARER_TOKEN; then
    machines=$("$fly" machines list --app "$app" --json)
    if grep -q '"id"' <<<"$machines"; then
      echo "Refusing to replace an existing app with the SQLite demo." >&2
      exit 1
    fi
  fi
  if ! has AWS_ACCESS_KEY_ID; then
    if [[ -n ${GITHUB_ACTIONS:-} ]]; then
      echo "Attach the private Tigris bucket $app-log before deploying." >&2
      exit 1
    fi
    # flyctl prints the generated credentials. Never put them in logs.
    "$fly" storage create --app "$app" --name "$app-log" --no-default-permissions >/dev/null
    secrets=$("$fly" secrets list --app "$app" --json)
  fi
  if ! has AWS_ACCESS_KEY_ID || ! has AWS_SECRET_ACCESS_KEY; then
    echo "Missing Tigris credentials" >&2
    exit 1
  fi
elif has DEMO_PEER_KEY; then
  echo "Use sqlite mode to update a demo app." >&2
  exit 1
elif ! has AWS_ACCESS_KEY_ID; then
  "$fly" storage create --app "$app" --name "$app-log" --yes
fi

if ! has APPEND_BEARER_TOKEN; then
  umask 077
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  token=$(openssl rand -hex 24)
  {
    echo "APPEND_BEARER_TOKEN=$token"
    if $demo; then
      echo "DEMO_PEER_KEY=$(openssl rand -hex 32)"
      echo "DEMO_KEY=$(openssl rand -hex 24)"
    fi
    if [[ $mode == ha ]]; then
      # Voters only accept each other over TLS. The authority's key is discarded.
      names=$(printf ",DNS:voter%s.process.$app.internal" "${voters[@]}")
      openssl ecparam -genkey -name prime256v1 -noout -out "$work/ca.key"
      openssl req -x509 -new -key "$work/ca.key" -days 3650 -subj "/CN=$app voters" -out "$work/ca.crt" \
        -addext "keyUsage=critical,keyCertSign,cRLSign"
      openssl ecparam -genkey -name prime256v1 -noout -out "$work/node.key"
      openssl req -new -key "$work/node.key" -subj "/CN=append-proxy" -out "$work/node.csr"
      openssl x509 -req -in "$work/node.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
        -days 3650 -out "$work/node.crt" \
        -extfile <(printf 'subjectAltName=DNS:append-proxy%s\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE\n' "$names")
      echo "APPEND_RAFT_TOKEN=$(openssl rand -hex 24)"
      echo "TLS_CA=$(base64 <"$work/ca.crt" | tr -d '\n')"
      echo "TLS_CERT=$(base64 <"$work/node.crt" | tr -d '\n')"
      echo "TLS_KEY=$(base64 <"$work/node.key" | tr -d '\n')"
    fi
  } >"$work/secrets"
  # Keep the client token here first. Fly does not show secrets again.
  if $demo; then
    sed -n 's/^DEMO_KEY=//p' "$work/secrets" >"$root/deploy/fly/$app-demo.token"
  else
    echo "$token" >"$root/deploy/fly/$app.token"
  fi
  "$fly" secrets import --app "$app" --stage <"$work/secrets"
fi

volumes=$("$fly" volumes list --app "$app" --json)
for id in "${voters[@]}"; do
  # A voter without its volume must not start with an empty one, so this
  # creates volumes only here and the node checks that it kept its own.
  if ! grep -q "\"name\": *\"data$id\"" <<<"$volumes"; then
    "$fly" volumes create "data$id" --app "$app" --region "$region" --size "${VOLUME_GB:-10}" \
      --require-unique-zone --unique-zone-app-wide --yes
  fi
done

settings=(--env "APPEND_S3_BUCKET=$app-log")
if [[ $mode == ha ]]; then
  peers=$(printf ",%s=https://voter%s.process.$app.internal:8443" 1 1 2 2 3 3)
  settings+=(--env "RAFT_PEERS=${peers#,}")
fi
cd "$root"
if $demo; then
  settings+=(--env "APPEND_PREFIX=sqlite-demo-v1" --env "APPEND_S3_ENDPOINT=https://t3.storage.dev"
    --env "DEMO_VERSION=$(git rev-parse --short=12 HEAD)" --vm-size shared-cpu-1x --vm-memory 1024
    --wait-timeout 5m)
fi
"$fly" deploy . --app "$app" --config "deploy/fly/$mode.toml" --primary-region "$region" \
  --dockerfile "$image/Dockerfile" --ignorefile "$image/Dockerfile.dockerignore" \
  --ha=false --yes "${settings[@]}"

echo
echo "URL:   https://$app.fly.dev"
if $demo; then
  echo "Use the demo key from the first deployment (deploy/fly/$app-demo.token)."
else
  echo "Token: deploy/fly/$app.token"
fi
