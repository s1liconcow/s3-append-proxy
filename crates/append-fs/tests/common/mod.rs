//! An in-process append service with fault injection.
#![allow(dead_code)]

use append_fs::{
    vfs::Fs,
    volume::{self, Format, Options, Volume},
};
use append_proxy::{router, AppendService, Config};
use axum::{
    body::Body,
    extract::{Request, State},
    http::{Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    Router,
};
use object_store::memory::InMemory;
use s3_proxy_client::append::AppendClient;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinHandle};

#[derive(Default)]
pub struct Faults {
    /// Out of 100 requests, how many fail before or after they take effect.
    pub rate: AtomicU64,
    /// Out of 100 pack reads, how many return a flipped bit.
    pub corrupt: AtomicU64,
    /// Appends fail at once, and take effect some time after this ends.
    pub delay_appends: AtomicBool,
    /// The storage behind the service takes no more appends.
    pub full: AtomicBool,
    /// The next read of an object whose path contains this waits for a permit.
    held: Mutex<Vec<(String, Arc<Semaphore>)>>,
    pub injected: AtomicU64,
    seed: AtomicU64,
}

impl Faults {
    /// Hold the next read of this object until the result gets a permit.
    pub fn hold(&self, object: &str) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        let entry = (object.to_owned(), gate.clone());
        self.held.lock().unwrap().push(entry);
        gate
    }

    /// Wait until reads have reached all but this many holds.
    pub async fn holding(&self, left: usize) {
        while self.held.lock().unwrap().len() > left {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn held(&self, request: &Request) -> Option<Arc<Semaphore>> {
        let mut held = self.held.lock().unwrap();
        let path = request.uri().path();
        let index = (request.method() == Method::GET)
            .then(|| held.iter().position(|(object, _)| path.contains(object)))??;
        Some(held.remove(index).1)
    }

    fn roll(&self) -> u64 {
        let n = self.seed.fetch_add(1, Ordering::Relaxed);
        let mut x = n.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        x = (x ^ x >> 30).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        (x ^ x >> 27) % 100
    }

    fn hit(&self, rate: &AtomicU64) -> bool {
        let hit = self.roll() < rate.load(Ordering::Relaxed);
        self.injected.fetch_add(hit.into(), Ordering::Relaxed);
        hit
    }
}

async fn inject(State(faults): State<Arc<Faults>>, request: Request, next: Next) -> Response {
    let read = request.method() == Method::GET && request.uri().path().contains("pack");
    let post = request.method() == Method::POST;
    if let Some(gate) = faults.held(&request) {
        let _ = gate.acquire().await;
    }
    if post && faults.delay_appends.load(Ordering::SeqCst) {
        let (parts, body) = request.into_parts();
        let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        tokio::spawn(async move {
            while faults.delay_appends.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            next.run(Request::from_parts(parts, Body::from(bytes)))
                .await;
        });
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if post && faults.full.load(Ordering::SeqCst) {
        return StatusCode::INSUFFICIENT_STORAGE.into_response();
    }
    if faults.hit(&faults.rate) {
        if post && faults.roll() < 50 {
            // The append commits, but its reply is lost.
            let _ = next.run(request).await;
        }
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let response = next.run(request).await;
    if read && faults.hit(&faults.corrupt) {
        let (parts, body) = response.into_parts();
        let mut bytes = axum::body::to_bytes(body, usize::MAX)
            .await
            .unwrap()
            .to_vec();
        if let Some(byte) = bytes.last_mut() {
            *byte ^= 1;
        }
        return Response::from_parts(parts, Body::from(bytes));
    }
    response
}

pub struct Service {
    pub origin: String,
    pub faults: Arc<Faults>,
    task: JoinHandle<()>,
}

impl Drop for Service {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Service {
    pub async fn start() -> Self {
        let service = AppendService::new(Arc::new(InMemory::new()), Config::default()).unwrap();
        let faults = Arc::new(Faults::default());
        let app: Router = router(Arc::new(service), None, 512)
            .layer(middleware::from_fn_with_state(faults.clone(), inject));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let service = Self {
            origin,
            faults,
            task,
        };
        let format = Format::new(0, 0, 0o755, 1 << 40, 1_000_000).unwrap();
        volume::format(service.client(), "test", &format)
            .await
            .unwrap();
        service
    }

    pub fn client(&self) -> AppendClient {
        AppendClient::builder(self.origin.parse().unwrap())
            .allow_http(true)
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap()
    }

    pub async fn mount(&self, options: Options) -> Fs {
        Fs::new(Volume::open(self.client(), "test", options).await.unwrap())
    }
}

/// Reproducible pseudorandom numbers.
pub struct Random(pub u64);

impl Random {
    pub fn below(&mut self, limit: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % limit
    }

    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        let salt = self.below(251) as usize;
        (0..len).map(|n| (n * 31 + n / 251 + salt) as u8).collect()
    }
}
