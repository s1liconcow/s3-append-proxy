//! Shares an object between the process of its service and other processes.
//!
//! Writers that share an object append at the offset they have read up to.
//! Whoever is refused must read the new entries first. The process of the
//! service would have appended again by then, so it lets one refused writer
//! finish after each append of its own.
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
const QUICK: Duration = Duration::from_micros(800);
/// Time without waiting after a writer did not come back.
const REST: Duration = Duration::from_secs(1);
/// Forget objects that nobody was refused on for this long.
const KEEP: Duration = Duration::from_secs(10);

struct Turn {
    /// Another process was refused since the last wait.
    owed: bool,
    /// This process has waited since its last append.
    waited: bool,
    rest_until: Instant,
    refused: Instant,
    landed: Arc<Notify>,
}

#[derive(Default)]
pub struct Turns(Mutex<HashMap<String, Turn>>);

impl Turns {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Turn>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn refused(&self, key: String) {
        let now = Instant::now();
        let mut turns = self.lock();
        if !turns.contains_key(&key) {
            turns.retain(|_, turn| now - turn.refused < KEEP);
        }
        let turn = turns.entry(key).or_insert_with(|| Turn {
            owed: false,
            waited: false,
            rest_until: now,
            refused: now,
            landed: Arc::default(),
        });
        turn.refused = now;
        turn.owed = !turn.waited && now >= turn.rest_until;
    }

    fn landed(&self, key: &str) {
        if let Some(turn) = self.lock().get_mut(key) {
            turn.owed = false;
            turn.landed.notify_waiters();
        }
    }

    /// Wait before an append of this process if it is another one's turn.
    pub async fn give(&self, key: &str) {
        let landed = {
            let mut turns = self.lock();
            let Some(turn) = turns.get_mut(key).filter(|turn| turn.owed) else {
                return;
            };
            turn.owed = false;
            turn.waited = true;
            turn.landed.clone().notified_owned()
        };
        let started = Instant::now();
        let rest = match timeout(WAIT, landed).await {
            Err(_) => REST,
            Ok(()) if started.elapsed() > QUICK => started.elapsed(),
            Ok(()) => return,
        };
        if let Some(turn) = self.lock().get_mut(key) {
            turn.rest_until = Instant::now() + rest;
        }
    }

    /// Note an append of this process.
    pub fn taken(&self, key: &str) {
        if let Some(turn) = self.lock().get_mut(key) {
            turn.waited = false;
        }
    }
}

/// Note the outcome of appends that come over HTTP, also from other voters.
pub async fn observe(State(turns): State<Arc<Turns>>, request: Request, next: Next) -> Response {
    let key = (request.method() == Method::POST)
        .then(|| object_key(request.uri().path()))
        .flatten();
    let response = next.run(request).await;
    if let Some(key) = key {
        match response.status() {
            StatusCode::CONFLICT => turns.refused(key),
            StatusCode::OK | StatusCode::CREATED => turns.landed(&key),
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
        turns.give("log").await;
        started.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn one_quick_writer_goes_first_after_each_append() {
        let turns = Arc::new(Turns::default());
        let land = |after| {
            let turns = turns.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(after)).await;
                turns.landed("log");
            })
        };
        assert_eq!(waited(&turns).await, Duration::ZERO);
        for _ in 0..3 {
            turns.taken("log");
            turns.refused("log".into());
            // Too little to measure.
            land(0);
            assert_eq!(waited(&turns).await, Duration::ZERO);
            assert!(turns.lock()["log"].waited);
            // A second refused writer must not keep this process waiting.
            turns.refused("log".into());
            assert_eq!(waited(&turns).await, Duration::ZERO);
        }
        // Nobody waits for a writer that has come back already.
        turns.taken("log");
        turns.refused("log".into());
        turns.landed("log");
        assert_eq!(waited(&turns).await, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_and_lost_writers_cost_a_bounded_share() {
        let turns = Arc::new(Turns::default());
        turns.refused("log".into());
        let other = turns.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            other.landed("log");
        });
        assert_eq!(waited(&turns).await, Duration::from_millis(20));
        for (rest, wait) in [(20, WAIT), (1000, WAIT)] {
            turns.taken("log");
            tokio::time::advance(Duration::from_millis(rest - 1)).await;
            turns.refused("log".into());
            assert_eq!(waited(&turns).await, Duration::ZERO);
            tokio::time::advance(Duration::from_millis(1)).await;
            turns.refused("log".into());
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
