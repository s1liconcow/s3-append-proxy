#!/bin/bash
# Prepares the data disk and the image, then runs the node's container.
#
#   append-node run                   started by append-node.service
#   append-node upgrade REF|IMAGE     build another Git ref, or pull an image
#                                     (contains a slash and a colon), and restart
set -euo pipefail
data=/var/lib/append

fetch() { # RELEASE: make it available as append-proxy:next
  local kind what
  read -r kind what <<<"$1"
  if [[ $kind == image ]]; then
    docker pull "$what"
    docker tag "$what" append-proxy:next
  else
    docker build --file deploy/image/Dockerfile --tag append-proxy:next "$what"
  fi
}

mount_disk() {
  local pattern device type status=0
  pattern=$(cat /etc/append/device)
  [[ -n $pattern ]] || { mkdir -p "$data"; return; }
  mountpoint -q "$data" && return
  # The disk can be attached after boot. The service restarts until it is there.
  device=$(compgen -G "$pattern" | head -n 1) || { echo "no disk $pattern yet" >&2; exit 1; }
  # Status 2 says that there is no file system. Never format after another error.
  type=$(blkid -p -s TYPE -o value "$device") || status=$?
  if ((status == 2)); then
    mkfs.ext4 -q -m 1 "$device"
  elif ((status != 0)); then
    echo "cannot read $device" >&2
    exit 1
  elif [[ $type != ext4 ]]; then
    echo "$device has an unexpected $type file system" >&2
    exit 1
  fi
  mkdir -p "$data"
  mount -o noatime "$device" "$data"
}

case ${1:-} in
run)
  if ! command -v docker >/dev/null; then
    export DEBIAN_FRONTEND=noninteractive
    apt-get -o DPkg::Lock::Timeout=600 update
    apt-get -o DPkg::Lock::Timeout=600 install -y docker.io docker-buildx git
  fi
  mount_disk
  if ! docker image inspect append-proxy:current >/dev/null 2>&1; then
    fetch "$(cat /etc/append/release)"
    docker tag append-proxy:next append-proxy:current
  fi
  docker rm --force append-proxy >/dev/null 2>&1 || true
  exec docker run --rm --name append-proxy --network host --stop-timeout 20 \
    --env-file /etc/append/node.env \
    --volume /etc/append/tls:/etc/append/tls:ro --volume "$data:/data" \
    append-proxy:current
  ;;
upgrade)
  if [[ ${2:?} == */*:* ]]; then
    release="image $2"
  else
    read -r _ old </etc/append/release
    release="build ${old%%#*}#$2"
    [[ $old == *#* ]] || { echo "this node runs a prebuilt image; name another image" >&2; exit 1; }
  fi
  fetch "$release"
  docker tag append-proxy:current append-proxy:previous
  docker tag append-proxy:next append-proxy:current
  echo "$release" >/etc/append/release
  systemctl restart append-node
  ;;
*)
  sed -n '2,7p' "$0"
  exit 2
  ;;
esac
