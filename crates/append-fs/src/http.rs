//! HTTP frontend: whole files by path, and the handle protocol as RPC.

use crate::{
    agent::{Agent, Peer},
    ops::{fail, Cred, Errno, New, Res},
    vfs::{Fs, Handle, Place, Scope, Walk},
    volume::Stats,
};
use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Path, Query, Request as HttpRequest, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{any, get, post},
    Json, Router,
};
use bytes::{Bytes, BytesMut};
use futures::{stream, StreamExt};
use s3afs::protocol::{self, Attr, Kind, SetAttr, MAX_HEAD, MAX_IO};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{atomic::Ordering, Arc};
use subtle::ConstantTimeEq;

const CHUNK: usize = 4 * 1024 * 1024;

#[derive(Clone)]
struct App {
    fs: Fs,
    agent: Arc<Agent>,
    cred: Cred,
    token: Option<[u8; 32]>,
}

/// Every request acts as `cred`. A token, if given, is required.
pub fn router(agent: Arc<Agent>, cred: Cred, token: Option<String>) -> Router {
    let app = App {
        fs: agent.fs.clone(),
        agent,
        cred,
        token: token.map(|token| Sha256::digest(token).into()),
    };
    Router::new()
        .route("/fs/v1/files/", any(root))
        .route("/fs/v1/files/{*path}", any(file))
        .route("/fs/v1/rpc", post(rpc))
        .route("/fs/v1/volume", get(volume))
        .layer(DefaultBodyLimit::disable())
        .layer(middleware::from_fn_with_state(app.clone(), authorize))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(app)
}

async fn authorize(State(app): State<App>, request: HttpRequest, next: Next) -> Response {
    if let Some(expected) = &app.token {
        let given = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()?.strip_prefix("Bearer "))
            .map(|token| <[u8; 32]>::from(Sha256::digest(token)));
        // Comparing digests hides the length as well as the contents.
        if !given.is_some_and(|given| bool::from(given.ct_eq(expected))) {
            return (StatusCode::UNAUTHORIZED, "missing or wrong bearer token\n").into_response();
        }
    }
    next.run(request).await
}

impl IntoResponse for Errno {
    fn into_response(self) -> Response {
        let status = match self.0 {
            libc::ENOENT => StatusCode::NOT_FOUND,
            libc::EACCES | libc::EPERM => StatusCode::FORBIDDEN,
            libc::EEXIST | libc::ENOTEMPTY | libc::EAGAIN | libc::EBUSY => StatusCode::CONFLICT,
            libc::ESTALE => StatusCode::GONE,
            libc::EDQUOT | libc::ENOSPC => StatusCode::INSUFFICIENT_STORAGE,
            libc::EFBIG | libc::EMSGSIZE => StatusCode::PAYLOAD_TOO_LARGE,
            libc::EIO | libc::EHOSTUNREACH => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::BAD_REQUEST,
        };
        let body = json!({"errno": s3afs::wire::errno_to_wire(self.0), "error": self.to_string()});
        (status, Json(body)).into_response()
    }
}

fn describe(attr: &Attr) -> Value {
    json!({
        "ino": attr.ino,
        "type": match attr.kind {
            Kind::File => "file",
            Kind::Dir => "directory",
            Kind::Symlink => "symlink",
            Kind::Fifo => "fifo",
            Kind::Socket => "socket",
            Kind::Char => "character device",
            Kind::Block => "block device",
        },
        "mode": format!("{:04o}", attr.mode),
        "uid": attr.uid,
        "gid": attr.gid,
        "links": attr.nlink,
        "size": attr.size,
        "mtime_ns": attr.mtime,
        "ctime_ns": attr.ctime,
        "version": attr.version,
    })
}

#[derive(Deserialize)]
struct Params {
    op: Option<String>,
    to: Option<String>,
    offset: Option<u64>,
    size: Option<u64>,
    mode: Option<String>,
    #[serde(default)]
    noreplace: bool,
}

async fn root(state: State<App>, query: Query<Params>, request: HttpRequest) -> Response {
    file(state, Path(String::new()), query, request).await
}

async fn file(
    State(app): State<App>,
    Path(path): Path<String>,
    Query(params): Query<Params>,
    request: HttpRequest,
) -> Response {
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    let path = format!("/{path}");
    let result = match parts.method {
        Method::GET | Method::HEAD => app.get(&path, &headers, parts.method == Method::HEAD).await,
        Method::PUT => app.put(&path, &params, body).await,
        Method::POST => app.post(&path, &params, &headers, body).await,
        Method::DELETE => app.delete(&path).await,
        _ => return StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    result.unwrap_or_else(IntoResponse::into_response)
}

/// One satisfiable `bytes=` range. Other forms are ignored, as HTTP allows.
fn range(headers: &HeaderMap, size: u64) -> Option<Result<(u64, u64), ()>> {
    let value = headers
        .get(header::RANGE)?
        .to_str()
        .ok()?
        .strip_prefix("bytes=")?;
    let (first, last) = value.split_once('-')?;
    if first.is_empty() {
        let suffix: u64 = last.parse().ok()?;
        let valid = suffix > 0 && size > 0;
        return Some(
            valid
                .then_some((size.saturating_sub(suffix), size))
                .ok_or(()),
        );
    }
    let first: u64 = first.parse().ok()?;
    let end = match last {
        "" => size,
        last => last.parse::<u64>().ok()?.checked_add(1)?.min(size),
    };
    if !last.is_empty() && last.parse::<u64>().ok()? < first {
        return None;
    }
    Some((first < size).then_some((first, end)).ok_or(()))
}

impl App {
    async fn walk(&self, path: &str, follow: bool) -> Res<Place> {
        match self
            .fs
            .walk(&self.cred, 1, path.as_bytes(), follow, Scope::default())
            .await?
        {
            Walk::Found(place) => Ok(place),
            Walk::Outside(_) => fail(libc::EXDEV),
        }
    }

    fn mode(params: &Params, default: u32) -> Res<u32> {
        match &params.mode {
            Some(mode) => u32::from_str_radix(mode, 8).map_err(|_| Errno(libc::EINVAL)),
            None => Ok(default),
        }
    }

    async fn get(&self, path: &str, headers: &HeaderMap, head: bool) -> Res<Response> {
        let ino = self.walk(path, true).await?.ino()?;
        let handle = self.fs.open(&self.cred, ino, libc::O_RDONLY).await?;
        let attr = handle.attr;
        let mut reply = HeaderMap::new();
        let etag = format!("\"{:x}-{:x}\"", attr.ino, attr.version);
        let text = |value: &str| HeaderValue::from_str(value).expect("printable header");
        reply.insert(header::ETAG, text(&etag));
        reply.insert("fs-mode", text(&format!("{:04o}", attr.mode)));
        if headers
            .get(header::IF_NONE_MATCH)
            .is_some_and(|tag| tag == etag.as_str())
        {
            return Ok((StatusCode::NOT_MODIFIED, reply).into_response());
        }
        if attr.kind == Kind::Dir {
            reply.insert("fs-type", text("directory"));
            if head {
                return Ok(reply.into_response());
            }
            let entries: Vec<_> = handle.listing(true).await?[2..]
                .iter()
                .filter_map(|entry| {
                    let mut value = describe(&self.fs.cached_attr(entry.ino).ok()?);
                    value["name"] = String::from_utf8_lossy(&entry.name).into();
                    Some(value)
                })
                .collect();
            return Ok((reply, Json(json!({ "entries": entries }))).into_response());
        }
        reply.insert("fs-type", text("file"));
        reply.insert(header::ACCEPT_RANGES, text("bytes"));
        reply.insert(header::CONTENT_TYPE, text("application/octet-stream"));
        let (status, start, end) = match range(headers, attr.size) {
            Some(Err(())) => {
                reply.insert(
                    header::CONTENT_RANGE,
                    text(&format!("bytes */{}", attr.size)),
                );
                return Ok((StatusCode::RANGE_NOT_SATISFIABLE, reply).into_response());
            }
            Some(Ok((start, end))) => {
                let value = format!("bytes {start}-{}/{}", end - 1, attr.size);
                reply.insert(header::CONTENT_RANGE, text(&value));
                (StatusCode::PARTIAL_CONTENT, start, end)
            }
            None => (StatusCode::OK, 0, attr.size),
        };
        reply.insert(header::CONTENT_LENGTH, (end - start).into());
        let body = if head {
            Body::empty()
        } else {
            Body::from_stream(send(handle, start, end))
        };
        Ok((status, reply, body).into_response())
    }

    /// Write a request body starting at `offset`, in units of up to 4 MiB.
    async fn receive(&self, handle: &Handle, mut offset: u64, body: Body) -> Res<u64> {
        let first = offset;
        let mut input = body.into_data_stream();
        let mut buffer = BytesMut::new();
        loop {
            let part = input.next().await;
            let done = part.is_none();
            if let Some(part) = part {
                buffer.extend_from_slice(&part.map_err(|_| Errno(libc::ECONNABORTED))?);
            }
            while buffer.len() >= CHUNK || done && !buffer.is_empty() {
                let data = buffer.split_to(buffer.len().min(CHUNK)).freeze();
                let options = crate::data::WriteOptions {
                    behind: true,
                    lease: handle.lease,
                    clear_ids: self.cred.uid != 0,
                    ..crate::data::WriteOptions::at(offset)
                };
                offset += self.fs.volume.write(handle.ino, data, options).await?.1;
            }
            if done {
                handle.sync().await?;
                return Ok(offset - first);
            }
        }
    }

    async fn put(&self, path: &str, params: &Params, body: Body) -> Res<Response> {
        let place = self.walk(path, true).await?;
        let mode = Self::mode(params, 0o644)?;
        if place.node.is_some_and(|(_, kind)| kind == Kind::Dir) || place.dir {
            return fail(libc::EISDIR);
        }
        if let Some(offset) = params.offset {
            let handle = match place.node {
                Some((ino, _)) => self.fs.open(&self.cred, ino, libc::O_WRONLY).await?,
                None => {
                    let (parent, name) = place.entry(libc::EISDIR)?;
                    let flags = libc::O_WRONLY | libc::O_CREAT;
                    self.fs
                        .open_name(&self.cred, parent, &name, flags, mode)
                        .await?
                }
            };
            let count = self.receive(&handle, offset, body).await?;
            return Ok(Json(json!({"offset": offset, "length": count})).into_response());
        }
        // Build the new contents under a temporary name, so that readers see
        // either the old file or the complete new one.
        let mut set = SetAttr::default();
        if let Some((ino, _)) = place.node {
            let old = self.fs.getattr(ino).await?;
            self.cred.check(&old, crate::ops::WRITE)?;
            if params.mode.is_none() {
                set.mode = Some(old.mode);
            }
        }
        let created = place.node.is_none();
        let (parent, name) = place.entry(libc::EISDIR)?;
        let mut random = [0; 8];
        getrandom::fill(&mut random).map_err(|_| Errno(libc::EIO))?;
        let temporary = format!(".s3afs-put-{}", hex::encode(random)).into_bytes();
        let flags = libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL;
        let handle = self
            .fs
            .open_name(&self.cred, parent, &temporary, flags, mode)
            .await?;
        let mut cleanup = Cleanup {
            app: self.clone(),
            parent,
            name: Some(temporary.clone()),
        };
        self.receive(&handle, 0, body).await?;
        if set.mode.is_some() {
            self.fs
                .setattr(&self.cred, handle.ino, set, true, None)
                .await?;
        }
        self.fs
            .rename(&self.cred, (parent, &temporary), (parent, &name), false)
            .await?;
        cleanup.name = None;
        let status = if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        };
        let attr = self.fs.getattr(handle.ino).await?;
        Ok((status, Json(describe(&attr))).into_response())
    }

    async fn post(
        &self,
        path: &str,
        params: &Params,
        headers: &HeaderMap,
        body: Body,
    ) -> Res<Response> {
        let to = || params.to.as_deref().ok_or(Errno(libc::EINVAL));
        let absolute = |path: &str| format!("/{}", path.trim_start_matches('/'));
        match params.op.as_deref() {
            Some("append") => {
                let data = axum::body::to_bytes(body, MAX_IO)
                    .await
                    .map_err(|_| Errno(libc::EMSGSIZE))?;
                let key = match headers.get("idempotency-key") {
                    Some(key) => Some(key.to_str().map_err(|_| Errno(libc::EINVAL))?.to_owned()),
                    None => None,
                };
                let flags = libc::O_WRONLY | libc::O_CREAT;
                let place = self.walk(path, true).await?;
                let handle = match place.node {
                    Some((ino, _)) => self.fs.open(&self.cred, ino, libc::O_WRONLY).await?,
                    None => {
                        let mode = Self::mode(params, 0o644)?;
                        let (parent, name) = place.entry(libc::EISDIR)?;
                        self.fs
                            .open_name(&self.cred, parent, &name, flags, mode)
                            .await?
                    }
                };
                let clear_ids = self.cred.uid != 0;
                let (offset, length) = handle.write(None, data, key, clear_ids).await?;
                Ok(Json(json!({"offset": offset, "length": length})).into_response())
            }
            Some("mkdir") => {
                let (parent, name) = self.walk(path, false).await?.entry(libc::EEXIST)?;
                let mode = Self::mode(params, 0o755)?;
                let attr = self
                    .fs
                    .create(&self.cred, parent, &name, New::Dir, mode)
                    .await?;
                Ok((StatusCode::CREATED, Json(describe(&attr))).into_response())
            }
            Some("symlink") => {
                let (parent, name) = self.walk(path, false).await?.entry(libc::EEXIST)?;
                let new = New::Symlink(to()?.as_bytes().to_vec());
                let attr = self
                    .fs
                    .create(&self.cred, parent, &name, new, 0o777)
                    .await?;
                Ok((StatusCode::CREATED, Json(describe(&attr))).into_response())
            }
            Some("rename") => {
                let from = self.walk(path, false).await?.entry(libc::EBUSY)?;
                let to = self
                    .walk(&absolute(to()?), false)
                    .await?
                    .entry(libc::EBUSY)?;
                let (from, to) = ((from.0, &from.1[..]), (to.0, &to.1[..]));
                self.fs
                    .rename(&self.cred, from, to, params.noreplace)
                    .await?;
                Ok(StatusCode::NO_CONTENT.into_response())
            }
            Some("link") => {
                let ino = self.walk(path, false).await?.ino()?;
                let (parent, name) = self
                    .walk(&absolute(to()?), false)
                    .await?
                    .entry(libc::EEXIST)?;
                let attr = self.fs.link(&self.cred, ino, parent, &name).await?;
                Ok((StatusCode::CREATED, Json(describe(&attr))).into_response())
            }
            Some("setattr") => {
                let ino = self.walk(path, true).await?.ino()?;
                let set = SetAttr {
                    mode: params
                        .mode
                        .as_ref()
                        .map(|_| Self::mode(params, 0))
                        .transpose()?,
                    size: params.size,
                    ..SetAttr::default()
                };
                let attr = self.fs.setattr(&self.cred, ino, set, false, None).await?;
                Ok(Json(describe(&attr)).into_response())
            }
            Some("stat") => {
                let ino = self.walk(path, false).await?.ino()?;
                let mut value = describe(&self.fs.getattr(ino).await?);
                if value["type"] == "symlink" {
                    let target = self.fs.readlink(ino).await?;
                    value["target"] = String::from_utf8_lossy(&target).into();
                }
                Ok(Json(value).into_response())
            }
            _ => fail(libc::EINVAL),
        }
    }

    async fn delete(&self, path: &str) -> Res<Response> {
        let place = self.walk(path, false).await?;
        let dir = place.node.is_some_and(|(_, kind)| kind == Kind::Dir);
        let (parent, name) = place.entry(libc::EBUSY)?;
        self.fs.unlink(&self.cred, parent, &name, dir).await?;
        Ok(StatusCode::NO_CONTENT.into_response())
    }
}

/// Removes an unfinished upload, also when the client disconnects.
struct Cleanup {
    app: App,
    parent: u64,
    name: Option<Vec<u8>>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(name) = self.name.take() {
            let (app, parent) = (self.app.clone(), self.parent);
            tokio::spawn(async move {
                let _ = app.fs.unlink(&app.cred, parent, &name, false).await;
            });
        }
    }
}

fn send(handle: Arc<Handle>, start: u64, end: u64) -> impl stream::Stream<Item = Res<Bytes>> {
    stream::unfold((handle, start), move |(handle, at)| async move {
        if at >= end {
            return None;
        }
        let bytes = match handle.read(at, CHUNK.min((end - at) as usize)).await {
            // The file shrank after the length was sent, so break the body off.
            Ok(bytes) if bytes.is_empty() => return Some((fail(libc::EIO), (handle, end))),
            Ok(bytes) => bytes,
            Err(error) => return Some((Err(error), (handle, end))),
        };
        let next = at + bytes.len() as u64;
        Some((Ok(bytes), (handle, next)))
    })
}

async fn rpc(State(app): State<App>, body: Body) -> Response {
    let Ok(body) = axum::body::to_bytes(body, 8 + MAX_HEAD + MAX_IO).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let request = body.get(..8).and_then(|prefix| {
        let (size, length) = protocol::lengths(prefix.try_into().ok()?)?;
        let message = body.get(8..8 + size)?;
        (body.len() == 8 + size + length)
            .then_some((minicbor::decode(message).ok()?, body.slice(8 + size..)))
    });
    let Some((request, data)) = request else {
        return (StatusCode::BAD_REQUEST, "malformed frame\n").into_response();
    };
    let peer = Peer {
        cred: app.cred.clone(),
        pid: None,
        linux_paths: false,
    };
    let (response, data, _) = app.agent.answer(&peer, request, data).await;
    let mut frame = protocol::head(&response, data.len());
    frame.extend_from_slice(&data);
    ([(header::CONTENT_TYPE, "application/cbor")], frame).into_response()
}

async fn volume(State(app): State<App>) -> Response {
    match status(&app.fs).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => error.into_response(),
    }
}

/// Usage and counters, for `/fs/v1/volume` and `s3afs info`.
pub async fn status(fs: &Fs) -> Res<Value> {
    let usage = fs.statfs().await?;
    let volume = &fs.volume;
    let (epoch, tail) = volume.position();
    let load = |field: fn(&Stats) -> &std::sync::atomic::AtomicU64| {
        field(&volume.stats).load(Ordering::Relaxed)
    };
    Ok(json!({
        "volume": volume.name,
        "uuid": hex::encode(&volume.format.uuid),
        "capacity_bytes": usage.capacity,
        "used_bytes": usage.used,
        "max_inodes": usage.max_inodes,
        "inodes": usage.inodes,
        "revision": volume.revision(),
        "epoch": epoch,
        "epoch_bytes": tail,
        "gateway": {
            "operations": load(|s| &s.operations),
            "commits": load(|s| &s.batches),
            "commit_conflicts": load(|s| &s.conflicts),
            "freshness_probes": load(|s| &s.probes),
            "granted_reads": load(|s| &s.granted),
            "uploaded_bytes": load(|s| &s.uploaded),
            "fetched_bytes": load(|s| &s.fetched),
            "cache_hits": load(|s| &s.cache_hits),
            "cache_misses": load(|s| &s.cache_misses),
            "repacked_bytes": load(|s| &s.repacked),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_clamp_to_the_file_and_reject_what_lies_beyond() {
        let parse = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::RANGE, value.parse().unwrap());
            range(&headers, 100)
        };
        assert_eq!(parse("bytes=0-9"), Some(Ok((0, 10))));
        assert_eq!(parse("bytes=90-500"), Some(Ok((90, 100))));
        assert_eq!(parse("bytes=5-"), Some(Ok((5, 100))));
        assert_eq!(parse("bytes=-30"), Some(Ok((70, 100))));
        assert_eq!(parse("bytes=100-"), Some(Err(())));
        assert_eq!(parse("bytes=-0"), Some(Err(())));
        assert_eq!(parse("bytes=9-3"), None);
        assert_eq!(parse("bytes=0-1,4-5"), None);
        assert_eq!(parse("lines=0-1"), None);
    }
}
