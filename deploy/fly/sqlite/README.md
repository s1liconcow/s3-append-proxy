# SQLite Append recovery lab

Three SQLite processes open `file:field-notes.db?vfs=s3append&coordination=none`.
Each talks to its own append proxy. The three proxies form a single Raft group.
A majority commits each write to local disk. The leader drains appends to the
private S3-compatible bucket in the background.

## Run on Fly.io

From a checkout of `main`, with a signed-in flyctl and OpenSSL, choose a new
app name and one region. The example uses Los Angeles.

```sh
app=your-unique-app
deploy/fly/deploy.sh sqlite "$app" lax
```

Pass the organization slug as a fourth argument to select a different
organization. Use a dedicated app. This creates three always-on Machines
(one shared CPU and 1 GiB each), three 1 GiB local NVMe volumes in separate
zones and an app-attached Tigris bucket named `APP-log`. These incur charges.
If Fly asks you to accept the Tigris terms, review them before proceeding.
For a pre-provisioned app, use that exact bucket name. Keep the original
volumes, region, voter identities, credentials and archive prefix on updates.
Always use the same command to update the cluster.

Open `https://APP.fly.dev`. Use the key saved in `deploy/fly/APP-demo.token`
on the first deployment. Keep it private. Operators can also generate a
temporary code from any Machine, including after a CI deployment.

```sh
fly ssh console -a "$app" -C 'python3 /opt/demo/common.py'
```

The code works for the rest of the current UTC hour and the next.
Only the dashboard and basic liveness check are public. The data API and
kill control require the demo key or temporary code. A separate private
network listener uses TLS and distinct credentials for the node operations
and Raft. No Fly management token is used by the app.

## Try it

1. Select **Add record** and choose a writer. Edit the same row through a
   different node. Stale edits are rejected. The change and history entry
   commit together. Retrying an unconfirmed write with the same request ID
   and content returns its original receipt.
2. Select **Run traffic** to create and edit sample records through rotating
   writers. This tab sends up to 30 writes per run and skips unavailable nodes.
3. Select **Kill node** and confirm. This sends SIGKILL to the isolated process
   group containing the selected SQLite writer and Rust voter. The HTTP gateway
   and supervisor stay up. The other two voters can elect a new leader and
   continue writing. A serializable reservation and a 30-second cooldown
   prevent overlapping crash requests from different gateways.
4. After eight seconds the supervisor starts both processes against the
   same disk. The startup probe checks bucket conditions and disk identity.
   Watch the boot ID change and the Raft index catch up. The dashboard compares
   all three local durable log positions and independent VFS reads of the
   database. The checksum covers every record, including rows outside the
   most recent 60 shown in the table.

The log index includes internal entries. An equal index alone does not prove
a voter has applied every entry, and reads may be forwarded. Archive upload
is asynchronous. This exercise tests process failure with intact disks.
A lost volume cannot be replaced with an empty disk under the same voter ID.
See [SSD recovery](../../../docs/local-tier.md).

## Deploy from GitHub Actions

Create the app and attach its private bucket first. From an authenticated
terminal with `fly` and `gh` installed, use an app-scoped token. Keep the
credentials out of logs.

```sh
fly apps create "$app" --org "$org"
fly storage create --app "$app" --name "$app-log" --no-default-permissions >/dev/null
fly tokens create deploy -a "$app" --expiry 2h | gh secret set SQLITE_DEMO_FLY_TOKEN
gh workflow run sqlite-demo.yml -f app="$app" -f region=lax --ref main
```

The workflow only deploys from main. It runs the destructive demo test on a
fresh deployment and checks liveness on updates. While the dedicated secret
is configured, changes to this demo on main also trigger deployment.
Set the repository variables `SQLITE_DEMO_APP` and `SQLITE_DEMO_REGION` to
match the manual inputs before enabling automatic deployments. Remove the
short-lived secret after use.

## Test on one Linux host

Requires Python 3.11+ with SQLite extension loading, curl with SigV4 support,
OpenSSL and RustFS 1.0.7 on PATH. Use the repository root.

```sh
cargo build --release --locked -p append-proxy -p append-sqlite
deploy/fly/sqlite/local.sh
```

Open [the local dashboard](http://127.0.0.1:8080). It binds to loopback,
uses three separate disk directories and stores the archive in RustFS under
`.local/sqlite-demo`. Only set `PRIVATE_SPRITE=1` behind an authenticated
Sprite URL. That mode listens on all interfaces and relies on the private
Sprite access check. For another layer, set `DEMO_KEY` before launching.

To exercise the API, run the following while the cluster is idle. The test
adds records, races two edits, retries the winning change, makes two competing
kill requests, writes on both survivors, waits for convergence, then writes
from the recovered node. It leaves these records in place.

```sh
python3 deploy/fly/sqlite/smoke.py http://127.0.0.1:8080
# To test a dedicated deployment from its first deployment directory
DEMO_KEY=$(cat "deploy/fly/$app-demo.token") python3 deploy/fly/sqlite/smoke.py "https://$app.fly.dev"
```
