//! Checkpoints of a journal that stays in use, against a real append service.
use append_journal::{Checkpoint, Journal};
use append_proxy::{router_with_retirement, AppendService, Config};
use axum::{
    extract::{Request, State},
    middleware::{from_fn_with_state, Next},
    response::Response,
};
use object_store::memory::InMemory;
use s3_proxy_client::append::AppendClient;
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

/// Stops the first request whose method and path match, until released.
#[derive(Default)]
struct Gate {
    target: Mutex<Option<(&'static str, &'static str)>>,
    reached: Notify,
    release: Notify,
}

async fn gate(State(gate): State<Arc<Gate>>, request: Request, next: Next) -> Response {
    let path = request.uri().path().replace("%2F", "/");
    let stop = {
        let mut target = gate.target.lock().unwrap();
        let hit = target.is_some_and(|(m, p)| request.method() == m && path.contains(p));
        if hit {
            *target = None;
        }
        hit
    };
    if stop {
        gate.reached.notify_one();
        gate.release.notified().await;
    }
    next.run(request).await
}

struct Service {
    origin: http::Uri,
    gate: Arc<Gate>,
}

impl Service {
    async fn start() -> Self {
        let service = AppendService::new(Arc::new(InMemory::new()), Config::default()).unwrap();
        let held = Arc::new(Gate::default());
        let app = router_with_retirement(Arc::new(service), None, 64, true)
            .layer(from_fn_with_state(held.clone(), gate));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            origin: origin.parse().unwrap(),
            gate: held,
        }
    }

    fn client(&self) -> AppendClient {
        AppendClient::builder(self.origin.clone())
            .allow_http(true)
            .build()
            .unwrap()
    }

    fn journal(&self) -> Journal {
        Journal::new(vec![self.client()], "test/v1", "journal").unwrap()
    }

    fn hold(&self, method: &'static str, path: &'static str) {
        *self.gate.target.lock().unwrap() = Some((method, path));
    }

    async fn recovered(&self) -> (Vec<u8>, Option<Checkpoint>) {
        let mut file = tempfile::tempfile().unwrap();
        let checkpoint = self.journal().recover_latest(&mut file).await.unwrap();
        (contents(&mut file), checkpoint)
    }
}

fn contents(file: &mut File) -> Vec<u8> {
    let mut data = Vec::new();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.read_to_end(&mut data).unwrap();
    data
}

fn snapshot(data: &[u8]) -> File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(data).unwrap();
    file
}

async fn publish(journal: &mut Journal, data: &[u8]) -> Checkpoint {
    let cut = journal.seal().await.unwrap();
    let reserved = journal
        .reserve_snapshot(cut, data.len() as u64)
        .await
        .unwrap();
    journal
        .publish_snapshot(&reserved, &snapshot(data))
        .await
        .unwrap()
}

#[tokio::test]
async fn commits_continue_between_the_cut_and_publication() {
    let service = Service::start().await;
    let mut writer = service.journal();
    let large = vec![7; 2_500_000];
    // An untracked group from a journal that predates reservations.
    writer.commit(&large).await.unwrap();
    writer.commit_tracked(&large).await.unwrap();
    let cut = writer.seal().await.unwrap();
    writer.commit_tracked(b"during ").await.unwrap();
    let reserved = writer.reserve_snapshot(cut, 6).await.unwrap();
    // The full history remains the recovery path until the index is published.
    let (history, none) = service.recovered().await;
    assert!(none.is_none());
    assert_eq!(history, [&large[..], &large, b"during "].concat());

    let mut maintenance = service.journal();
    let checkpoint = maintenance
        .publish_snapshot(&reserved, &snapshot(b"state "))
        .await
        .unwrap();
    writer.commit_tracked(b"after").await.unwrap();
    assert_eq!(service.recovered().await.0, b"state during after");

    // Two groups of three chunks, and the part that lists them.
    assert_eq!(maintenance.collect_history(&checkpoint).await.unwrap(), 7);
    assert_eq!(maintenance.collect_history(&checkpoint).await.unwrap(), 0);
    let fresh = service.journal().collect_history(&checkpoint).await;
    assert_eq!(fresh.unwrap(), 0);
    writer.commit_tracked(b"!").await.unwrap();
    let (data, latest) = service.recovered().await;
    assert_eq!(data, b"state during after!");
    assert_eq!(latest.unwrap().bytes(), 6);
    // A reader that ignores checkpoints fails instead of seeing an empty journal.
    let error = service.journal().recover(&mut std::io::sink()).await;
    assert!(error.unwrap_err().to_string().contains("410"));
}

#[tokio::test]
async fn an_older_cut_cannot_replace_a_newer_checkpoint() {
    let service = Service::start().await;
    let mut old = service.journal();
    old.commit_tracked(b"a").await.unwrap();
    let cut = old.seal().await.unwrap();
    let stalled = old.reserve_snapshot(cut, 1).await.unwrap();

    let mut new = service.journal();
    new.recover_latest(&mut tempfile::tempfile().unwrap())
        .await
        .unwrap();
    new.claim().await.unwrap();
    new.commit_tracked(b"b").await.unwrap();
    let checkpoint = publish(&mut new, b"ab").await;
    new.commit_tracked(b"c").await.unwrap();
    // This covers the stalled reservation and fences chunks not yet uploaded.
    new.collect_history(&checkpoint).await.unwrap();

    let late = old.publish_snapshot(&stalled, &snapshot(b"a")).await;
    assert!(late.is_err());
    assert!(old.commit_tracked(b"x").await.is_err());
    assert_eq!(service.recovered().await.0, b"abc");
}

#[tokio::test]
async fn an_old_collector_leaves_newer_checkpoints_alone() {
    let service = Service::start().await;
    let mut writer = service.journal();
    writer.commit_tracked(b"a").await.unwrap();
    let first = publish(&mut writer, b"a").await;
    writer.commit_tracked(b"b").await.unwrap();
    let second = publish(&mut writer, b"ab").await;
    writer.commit_tracked(b"c").await.unwrap();
    service.journal().collect_history(&first).await.unwrap();
    assert_eq!(service.recovered().await.0, b"abc");
    service.journal().collect_history(&second).await.unwrap();
    // The first snapshot is gone too, but its collector has nothing left to do.
    assert_eq!(service.journal().collect_history(&first).await.unwrap(), 0);
    assert_eq!(service.recovered().await.0, b"abc");
}

#[tokio::test]
async fn collection_requires_a_readable_checkpoint() {
    let service = Service::start().await;
    let mut writer = service.journal();
    writer.commit_tracked(b"a").await.unwrap();
    let checkpoint = publish(&mut writer, b"a").await;
    let id = serde_json::to_value(&checkpoint).unwrap()["id"].clone();
    let id: [u8; 16] = serde_json::from_value(id).unwrap();
    let chunk = format!("test/v1/journal/snapshot/{}/{:016x}", hex::encode(id), 0);
    let client = service.client();
    let tag = client.validator(&chunk).await.unwrap();
    client.retire(&chunk, Some(&tag)).await.unwrap();

    assert!(writer.collect_history(&checkpoint).await.is_err());
    let mut history = Vec::new();
    service.journal().recover(&mut history).await.unwrap();
    assert_eq!(history, b"a");
}

#[tokio::test]
async fn recovery_restarts_when_its_checkpoint_is_collected() {
    for path in ["/snapshot/", "/log/"] {
        let service = Service::start().await;
        let mut writer = service.journal();
        writer.commit_tracked(b"a").await.unwrap();
        publish(&mut writer, b"a").await;
        writer.commit_tracked(b"b").await.unwrap();

        service.hold("GET", path);
        let mut file = tempfile::tempfile().unwrap();
        let mut reader = service.journal();
        let recovery = reader.recover_latest(&mut file);
        let replace = async {
            service.gate.reached.notified().await;
            let checkpoint = publish(&mut writer, b"ab").await;
            service
                .journal()
                .collect_history(&checkpoint)
                .await
                .unwrap();
            writer.commit_tracked(b"c").await.unwrap();
            service.gate.release.notify_one();
        };
        let (latest, ()) = tokio::join!(recovery, replace);
        assert_eq!(latest.unwrap().unwrap().bytes(), 2, "{path}");
        assert_eq!(contents(&mut file), b"abc", "{path}");
        reader.claim().await.unwrap();
        assert!(writer.commit_tracked(b"x").await.is_err());
    }
}
