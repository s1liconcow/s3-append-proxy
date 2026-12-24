#!/bin/bash
# Deploys to Fly.io, or updates a deployment that this script made.
#
#   deploy/fly/deploy.sh single|ha APP REGION [ORGANIZATION]
#
# VOLUME_GB sets the size of new volumes, 10 by default.
set -euo pipefail

mode=${1:-} app=${2:-} region=${3:-} organization=${4:-personal}
if [[ $mode != single && $mode != ha ]] || [[ -z $app || -z $region ]]; then
  sed -n '2,6p' "$0" >&2
  exit 2
fi
root=$(cd "$(dirname "$0")/../.." && pwd)
fly=$(command -v fly || command -v flyctl) || { echo "install flyctl first" >&2; exit 1; }
voters=(1)
[[ $mode == ha ]] && voters=(1 2 3)

if ! "$fly" status --app "$app" >/dev/null 2>&1; then
  "$fly" apps create "$app" --org "$organization"
fi

secrets=$("$fly" secrets list --app "$app" --json)
has() { grep -q "\"$1\"" <<<"$secrets"; }

if ! has AWS_ACCESS_KEY_ID; then
  "$fly" storage create --app "$app" --name "$app-log" --yes
fi

if ! has APPEND_BEARER_TOKEN; then
  umask 077
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  token=$(openssl rand -hex 24)
  {
    echo "APPEND_BEARER_TOKEN=$token"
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
  echo "$token" >"$root/deploy/fly/$app.token"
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
"$fly" deploy . --app "$app" --config "deploy/fly/$mode.toml" --primary-region "$region" \
  --dockerfile deploy/image/Dockerfile --ignorefile deploy/image/Dockerfile.dockerignore \
  --ha=false --yes "${settings[@]}"

echo
echo "URL:   https://$app.fly.dev"
echo "Token: deploy/fly/$app.token"
