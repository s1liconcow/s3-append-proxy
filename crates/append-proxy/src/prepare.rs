//! Checks before a deployed node starts serving.
use crate::AppendService;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use object_store::{path::Path, Error, ObjectStore, PutMode, PutOptions};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{ErrorKind, Write as _},
    path::Path as FilePath,
    time::{SystemTime, UNIX_EPOCH},
};

const CLAIM: &str = "claim";

pub(crate) struct Node<'a> {
    pub directory: &'a FilePath,
    pub id: u64,
    pub peers: &'a BTreeMap<u64, String>,
    pub shards: usize,
}

fn fresh_token() -> Result<String> {
    let mut random = [0; 16];
    std::io::Read::read_exact(&mut File::open("/dev/urandom")?, &mut random)?;
    let time = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    Ok(format!("{time}-{}", hex::encode(random)))
}

/// Check that the bucket refuses conditional writes whose condition does not
/// hold. A store that ignores conditions would silently lose appends.
pub(crate) async fn probe(archive: &AppendService) -> Result<()> {
    let store = &archive.store;
    let path = Path::from(format!(
        "{}/deployment/probe-{}",
        archive.config.prefix,
        fresh_token()?
    ));
    let put = |mode, body: &'static str| {
        let options = PutOptions {
            mode,
            ..Default::default()
        };
        store.put_opts(&path, Bytes::from_static(body.as_bytes()).into(), options)
    };
    let first = put(PutMode::Create, "first")
        .await
        .context("create an object in the bucket")?;
    let checks = async {
        match put(PutMode::Create, "again").await {
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {}
            Err(error) => return Err(error).context("create an object that exists"),
            Ok(_) => bail!("the bucket replaced an object that a write required to be absent"),
        }
        put(PutMode::Update(first.clone().into()), "second")
            .await
            .context("replace an object at its current version")?;
        match put(PutMode::Update(first.into()), "stale").await {
            Err(Error::Precondition { .. }) => {}
            Err(error) => return Err(error).context("replace an object at a stale version"),
            Ok(_) => bail!("the bucket replaced an object at a version it no longer had"),
        }
        let body = store.get(&path).await?.bytes().await?;
        ensure!(body == "second", "the bucket returned a stale object");
        Ok(())
    }
    .await;
    let deleted = store.delete(&path).await;
    checks?;
    deleted.context("delete an object from the bucket")
}

/// Record a value once in the bucket, or compare it with the one recorded.
async fn settle(archive: &AppendService, name: &str, value: &str) -> Result<bool> {
    let path = Path::from(format!("{}/deployment/{name}", archive.config.prefix));
    let created = archive
        .store
        .put_opts(
            &path,
            Bytes::from(value.to_owned()).into(),
            PutMode::Create.into(),
        )
        .await;
    match created {
        Ok(_) => Ok(true),
        Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {
            Ok(archive.store.get(&path).await?.bytes().await? == value)
        }
        Err(error) => Err(error).with_context(|| format!("record {path}")),
    }
}

/// Bind this directory to its node and the bucket prefix to this set of nodes.
///
/// A voter that comes back with an empty disk has forgotten its votes and the
/// appends it confirmed, so the cluster could lose acknowledged data. The same
/// goes for a single node, whose empty catalog would not match its archive.
pub(crate) async fn claim(archive: &AppendService, node: Node<'_>) -> Result<()> {
    fs::create_dir_all(node.directory)?;
    let file = node.directory.join(CLAIM);
    let token = match fs::read_to_string(&file) {
        Ok(token) => token,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            // Store the token here first, so that a crash cannot strand the claim.
            let token = fresh_token()?;
            let partial = node.directory.join("claim.partial");
            let mut output = File::create(&partial)?;
            output.write_all(token.as_bytes())?;
            output.sync_all()?;
            fs::rename(&partial, &file)?;
            File::open(node.directory)?.sync_all()?;
            token
        }
        Err(error) => return Err(error).with_context(|| format!("read {}", file.display())),
    };
    let cluster = serde_json::to_string(&(node.peers, node.shards))?;
    ensure!(
        settle(archive, "cluster", &cluster).await?,
        "prefix {} belongs to a deployment with other nodes or shards; use a new prefix",
        archive.config.prefix
    );
    ensure!(
        settle(archive, &format!("node-{}", node.id), &token).await?,
        "node {} of prefix {} ran with another disk than {}; restore that disk or use a new prefix",
        node.id,
        archive.config.prefix,
        node.directory.display()
    );
    Ok(())
}
