# For disposable machines only: it installs macFUSE and changes system settings.
set -x
if [ "$(sw_vers -productVersion | cut -d. -f1)" -ge 27 ]; then
  brew install --cask macfuse 2>&1 | tail -3; bash scripts/macos-fskit-dev.sh
  cargo build --release --locked -p append-fs --no-default-features 2>&1 | tail -2
  sed 's/"http": lambda.*$//; s/^ *"preload": lambda.*$//; s/, "nfs": lambda.*items/}.items/' /tmp/probe.py > /tmp/probe2.py
  python3 /tmp/probe2.py 2>&1
fi
