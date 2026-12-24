//! Shares an object between the process of its service and other processes.
//!
//! Writers that share an object append at the offset they have read up to.
//! Whoever is refused must read the new entries first, and by then the winner
//! has often appended again. So each side lets a refused writer of the other
//! side finish after each append of its own.
use axum::{
    extract::{Request, State},
    http::{Method, StatusCode},
    middleware::Next,
    response::Response,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{timeout, Instant},
};

/// Longest wait for a refused writer to come back.
const WAIT: Duration = Duration::from_millis(50);
/// A writer that needs longer than this gets at most half of the time.
const QUICK: Duration = Duration::from_micros(2500);
/// Time without waiting after a writer did not come back.
const REST: Duration = Duration::from_secs(1);
/// Forget objects that nobody was refused on for this long.
const KEEP: Duration = Duration::from_secs(10);

/// Where a writer runs.
#[derive(Clone, Copy, PartialEq)]
pub enum Side {
    /// In the process of the service.
    Here,
    /// In another process.
    Away,
}

struct Turn {
    /// The other side was refused since the last wait.
    owed: bool,
    /// This side has waited since its last append.
    waited: bool,
    rest_until: Instant,
    /// Signals appends of this side.
    landed: Arc<Notify>,
}

struct Object {
    turns: [Turn; 2],
    refused: Instant,
}

impl Object {
    fn of(&mut self, side: Side) -> &mut Turn {
        &mut self.turns[side as usize]
    }

    fn other(&mut self, side: Side) -> &mut Turn {
        &mut self.turns[1 - side as usize]
    }
}

#[derive(Default)]
pub struct Turns(Mutex<HashMap<String, Object>>);

impl Turns {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Object>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Note that an append of this side came too late.
    pub fn refused(&self, key: &str, side: Side) {
        let now = Instant::now();
        let mut objects = self.lock();
        if !objects.contains_key(key) {
            objects.retain(|_, object| now - object.refused < KEEP);
            let turn = || Turn {
                owed: false,
                waited: false,
                rest_until: now,
                landed: Arc::default(),
            };
            let turns = [turn(), turn()];
            let refused = now;
            objects.insert(key.to_owned(), Object { turns, refused });
        }
        if let Some(object) = objects.get_mut(key) {
            object.refused = now;
            let turn = object.other(side);
            turn.owed = !turn.waited && now >= turn.rest_until;
        }
    }

    /// Note an append of this side.
    pub fn landed(&self, key: &str, side: Side) {
        if let Some(object) = self.lock().get_mut(key) {
            object.other(side).owed = false;
            object.of(side).waited = false;
            object.of(side).landed.notify_waiters();
        }
    }

    /// Wait before an append of this side if it is the other one's turn.
    pub async fn give(&self, key: &str, side: Side) {
        let landed = {
            let mut objects = self.lock();
            let Some(object) = objects.get_mut(key) else {
                return;
            };
            let turn = object.of(side);
            if !std::mem::take(&mut turn.owed) {
                return;
            }
            turn.waited = true;
            object.other(side).landed.clone().notified_owned()
        };
        let started = Instant::now();
        let rest = match timeout(WAIT, landed).await {
            Err(_) => REST,
            Ok(()) if started.elapsed() > QUICK => started.elapsed(),
            Ok(()) => return,
        };
        if let Some(object) = self.lock().get_mut(key) {
            object.of(side).rest_until = Instant::now() + rest;
        }
    }
}

/// Note the outcome of appends that come over HTTP, also from other voters.
pub async fn observe(State(turns): State<Arc<Turns>>, request: Request, next: Next) -> Response {
    let key = (request.method() == Method::POST)
        .then(|| object_key(request.uri().path()))
        .flatten();
    if let Some(key) = &key {
        turns.give(key, Side::Away).await;
    }
    let response = next.run(request).await;
    if let Some(key) = key {
        match response.status() {
            StatusCode::CONFLICT => turns.refused(&key, Side::Away),
            StatusCode::OK | StatusCode::CREATED => turns.landed(&key, Side::Away),
            _ => {}
        }
    }
    response
}

fn object_key(path: &str) -> Option<String> {
    if let Some(key) = path.strip_prefix("/v1/objects/") {
        let key = percent_encoding::percent_decode_str(key).decode_utf8();
        return key.ok().map(Into::into);
    }
    String::from_utf8(hex::decode(path.strip_prefix("/_raft/object/")?).ok()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn waited(turns: &Turns) -> Duration {
        let started = Instant::now();
        turns.give("log", Side::Here).await;
        started.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn one_quick_writer_goes_first_after_each_append() {
        let turns = Arc::new(Turns::default());
        let land = |after| {
            let turns = turns.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(after)).await;
                turns.landed("log", Side::Away);
            })
        };
        assert_eq!(waited(&turns).await, Duration::ZERO);
        for _ in 0..3 {
            turns.landed("log", Side::Here);
            turns.refused("log", Side::Away);
            // Too little to measure.
            land(0);
            assert_eq!(waited(&turns).await, Duration::ZERO);
            assert!(turns.lock()["log"].turns[0].waited);
            // A second refused writer must not keep this process waiting.
            turns.refused("log", Side::Away);
            assert_eq!(waited(&turns).await, Duration::ZERO);
        }
        // Nobody waits for a writer that has come back already.
        turns.landed("log", Side::Here);
        turns.refused("log", Side::Away);
        turns.landed("log", Side::Away);
        assert_eq!(waited(&turns).await, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_and_lost_writers_cost_a_bounded_share() {
        let turns = Arc::new(Turns::default());
        turns.refused("log", Side::Away);
        let other = turns.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            other.landed("log", Side::Away);
        });
        assert_eq!(waited(&turns).await, Duration::from_millis(20));
        for (rest, wait) in [(20, WAIT), (1000, WAIT)] {
            turns.landed("log", Side::Here);
            tokio::time::advance(Duration::from_millis(rest - 1)).await;
            turns.refused("log", Side::Away);
            assert_eq!(waited(&turns).await, Duration::ZERO);
            tokio::time::advance(Duration::from_millis(1)).await;
            turns.refused("log", Side::Away);
            let took = waited(&turns).await;
            assert!(
                took >= wait && took < wait + Duration::from_millis(2),
                "{took:?}"
            );
        }
    }

    #[test]
    fn keys_come_from_both_routes() {
        let key = Some("a b/ü".to_owned());
        assert_eq!(object_key("/v1/objects/a%20b%2F%C3%BC"), key);
        assert_eq!(object_key("/v1/objects/a%20b/%C3%BC"), key);
        let internal = format!("/_raft/object/{}", hex::encode("a b/ü"));
        assert_eq!(object_key(&internal), key);
        assert_eq!(object_key("/healthz"), None);
    }
}
