//! HTTP sessions use independent newline-delimited atomic batches. Submission
//! and acknowledgements preserve input order. HTTP/2 permits full duplex.
use super::*;
use axum::{extract::Query, routing::post};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use std::convert::Infallible;
use tokio::sync::OwnedSemaphorePermit;
use wal::{Line, Wal};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route("/v1/sessions/{*key}", post(session))
        .route("/v1/batches/{*key}", post(batch))
        .route("/v1/tail/{*key}", get(tail))
}

fn admit(
    state: &AppState,
    key: &str,
    headers: &HeaderMap,
    long: bool,
) -> Result<(Arc<Wal>, OwnedSemaphorePermit), ProxyError> {
    authenticate(headers, &state.bearer)?;
    AppendService::validate_key(key)?;
    let Backend::Wal(wal) = &state.backend else {
        return Err(ProxyError::NotFound);
    };
    let pool = if long {
        &state.sessions
    } else {
        &state.permits
    };
    let permit = pool
        .clone()
        .try_acquire_owned()
        .map_err(|_| ProxyError::Unavailable)?;
    Ok((wal.clone(), permit))
}

const FRAME: usize = 2 << 20;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    records: Vec<Input>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    id: String,
    offset: Option<u64>,
    body: Option<String>,
    body_b64: Option<String>,
}

fn parse(frame: &[u8]) -> Result<Vec<Line>, ProxyError> {
    let err = || {
        ProxyError::Invalid(
            "expected records with id, optional offset and one of body or body_b64".into(),
        )
    };
    let batch: Batch = serde_json::from_slice(frame).map_err(|_| err())?;
    if batch.records.len() > 1000 || batch.records.is_empty() {
        return Err(err());
    }
    let mut bytes = 0;
    batch
        .records
        .into_iter()
        .map(|r| {
            let payload: Bytes = match (r.body, r.body_b64) {
                (Some(body), None) => body.into(),
                (None, Some(b64)) => STANDARD.decode(b64).map_err(|_| err())?.into(),
                _ => return Err(err()),
            };
            bytes += payload.len();
            if bytes > 1 << 20 {
                return Err(ProxyError::TooLarge);
            }
            Ok(Line::new(&r.id, payload, r.offset))
        })
        .collect()
}

async fn batch(
    State(state): State<AppState>,
    HttpPath(key): HttpPath<String>,
    req: Request,
) -> Result<Response, ProxyError> {
    let (wal, _permit) = admit(&state, &key, req.headers(), false)?;
    let data = timeout(wal.config().io_timeout, to_bytes(req.into_body(), FRAME))
        .await
        .map_err(|_| ProxyError::RequestTimeout)?
        .map_err(|_| ProxyError::TooLarge)?;
    Ok(Json(wal.submit(&key, parse(&data)?).await?).into_response())
}

async fn session(
    State(state): State<AppState>,
    HttpPath(key): HttpPath<String>,
    req: Request,
) -> Result<Response, ProxyError> {
    let (wal, permit) = admit(&state, &key, req.headers(), true)?;
    let input = req.into_body().into_data_stream();
    let deadline = wal.config().io_timeout;
    let frames = stream::unfold(
        (input, BytesMut::new(), 0, false, permit),
        move |(mut input, mut buf, mut scanned, mut eof, permit)| async move {
            loop {
                if let Some(n) = buf[scanned..].iter().position(|&b| b == b'\n') {
                    let len = n + scanned;
                    if len > FRAME {
                        return Some((
                            Err(ProxyError::TooLarge),
                            (input, BytesMut::new(), 0, true, permit),
                        ));
                    }
                    let frame = buf.split_to(len + 1);
                    return Some((parse(&frame), (input, buf, 0, eof, permit)));
                }
                if buf.len() > FRAME {
                    return Some((
                        Err(ProxyError::TooLarge),
                        (input, BytesMut::new(), 0, true, permit),
                    ));
                }
                if eof {
                    if buf.is_empty() {
                        return None;
                    }
                    return Some((parse(&buf), (input, BytesMut::new(), 0, true, permit)));
                }
                scanned = buf.len();
                match timeout(deadline, input.next()).await {
                    Ok(Some(Ok(bytes))) => buf.extend_from_slice(&bytes),
                    Ok(None) => eof = true,
                    _ => {
                        return Some((
                            Err(ProxyError::RequestTimeout),
                            (input, BytesMut::new(), 0, true, permit),
                        ))
                    }
                }
            }
        },
    );
    // Enqueue synchronously in input order, then wait on up to eight durable
    // acknowledgments concurrently. Dropping a response never cancels a commit.
    let replies=frames.enumerate().map(move |(sequence,frame)|{
        let ticket=frame.and_then(|lines| wal.enqueue(&key,lines));
        let deadline=wal.config().append_timeout;
        async move {
            let result=match ticket {
                Ok(rx)=>wal::wait_for_commit(rx,deadline).await,
                Err(e)=>Err(e),
            };
            let value=match result{
                Ok(replies)=>serde_json::json!({"sequence":sequence,"acks":replies}),
                Err(e)=>serde_json::json!({"sequence":sequence,"error":e.to_string(),"status":e.into_response().status().as_u16()}),
            };
            Ok::<_,Infallible>(Bytes::from(format!("{value}\n")))
        }
    }).buffered(8);
    Ok((
        [(header::CONTENT_TYPE, "application/x-ndjson")],
        Body::from_stream(replies),
    )
        .into_response())
}

#[derive(Deserialize)]
struct Cursor {
    offset: Option<u64>,
}

async fn tail(
    State(state): State<AppState>,
    HttpPath(key): HttpPath<String>,
    Query(cursor): Query<Cursor>,
    req: Request,
) -> Result<Response, ProxyError> {
    let (wal, permit) = admit(&state, &key, req.headers(), true)?;
    let signal = wal.subscribe(&key);
    let last = req
        .headers()
        .get("last-event-id")
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| ProxyError::Invalid("invalid Last-Event-ID".into()))
        })
        .transpose()?;
    let initial = wal.view(&key, None, true).await?;
    let offset = last.or(cursor.offset).unwrap_or(initial.length);
    if offset < initial.start || offset > initial.length {
        return Err(ProxyError::RangeNotSatisfiable(initial.length));
    }
    drop(initial);
    let events = stream::try_unfold(
        (offset, wal, key, signal, permit),
        |(pos, wal, key, mut signal, permit)| async move {
            let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
            heartbeat.tick().await;
            loop {
                signal.borrow_and_update();
                let head = wal.view(&key, None, true).await?;
                if pos < head.start {
                    let event = format!("event: trimmed\ndata: {}\n\n", head.start);
                    return Ok::<_, ProxyError>(Some((
                        event,
                        (head.start, wal, key, signal, permit),
                    )));
                }
                let end = head.length.min(pos.saturating_add(64 * 1024));
                drop(head);
                if end > pos {
                    let range = format!("bytes={pos}-{}", end - 1);
                    let bytes = wal
                        .read(&key, Some(&range))
                        .await?
                        .stream
                        .try_collect::<Vec<_>>()
                        .await?
                        .concat();
                    let event = format!("id: {end}\ndata: {}\n\n", STANDARD.encode(bytes));
                    return Ok(Some((event, (end, wal, key, signal, permit))));
                }
                tokio::select! {
                    _=signal.changed()=>{},
                    _=sleep(Duration::from_secs(2))=>{}, // other writers
                    _=heartbeat.tick()=>return Ok(Some((": keepalive\n\n".to_owned(),(pos,wal,key,signal,permit)))),
                }
            }
        },
    );
    Ok((
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(events),
    )
        .into_response())
}
