use append_proxy::{AppendService, Config, ProxyError};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{memory::InMemory, path::Path, *};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

/// PUTs are applied late, even after the client has given up. Some requests are slow or fail.
#[derive(Debug)]
struct Wild(Arc<InMemory>, AtomicU64);
impl std::fmt::Display for Wild {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("wild")
    }
}
fn mix(x: u64) -> u64 {
    let x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
impl Wild {
    fn random(&self) -> u64 {
        mix(self.1.fetch_add(0x9e3779b97f4a7c15, Ordering::Relaxed))
    }
}
#[async_trait::async_trait]
impl ObjectStore for Wild {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        let (s, l, r) = (self.0.clone(), l.clone(), self.random());
        let root = l.as_ref().ends_with("manifest.json");
        let before = if root && r % 6 == 0 {
            60 + r / 7 % 60
        } else {
            2 + r / 7 % 12
        };
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(before)).await;
            let result = s.put_opts(&l, p, o).await;
            tokio::time::sleep(Duration::from_millis(r / 1000 % 8)).await;
            if root && r / 77 % 10 == 0 {
                return Err(Error::Generic {
                    store: "wild",
                    source: "lost answer".into(),
                });
            }
            result
        })
        .await
        .unwrap()
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
        let r = self.random();
        tokio::time::sleep(Duration::from_millis(r % 8)).await;
        let result = self.0.get_opts(l, o).await;
        tokio::time::sleep(Duration::from_millis(r / 100 % 8)).await;
        result
    }
    async fn delete(&self, l: &Path) -> Result<()> {
        self.0.delete(l).await
    }
    fn list(&self, p: Option<&Path>) -> futures::stream::BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(p).await
    }
    async fn copy(&self, a: &Path, b: &Path) -> Result<()> {
        self.0.copy(a, b).await
    }
    async fn copy_if_not_exists(&self, a: &Path, b: &Path) -> Result<()> {
        self.0.copy_if_not_exists(a, b).await
    }
}

async fn round(seed: u64) -> [usize; 5] {
    let memory = Arc::new(InMemory::new());
    let config = Config {
        io_timeout: Duration::from_millis(40),
        append_timeout: Duration::from_millis(1500),
        max_attempts: 1 + (seed % 3) as usize,
        ..Config::default()
    };
    let services: Vec<_> = (0..2)
        .map(|i| {
            let store = Wild(memory.clone(), AtomicU64::new(mix(seed * 2 + i)));
            Arc::new(AppendService::new(Arc::new(store), config.clone()).unwrap())
        })
        .collect();
    let mut tasks = Vec::new();
    for i in 0..60u64 {
        let r = mix(seed.wrapping_mul(1000) + i);
        // Mostly one process; chained offsets in steps of 8, some without an offset, some aborted.
        let service = services[usize::from(r.is_multiple_of(60))].clone();
        let offset = (!(r / 10).is_multiple_of(40)).then_some(i * 8);
        let task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(i * 4 + r / 100 % 9)).await;
            let payload = Bytes::from(format!("<{i:06}>"));
            let id = format!("r{i}");
            let mut unsure = false;
            loop {
                let result = service.append("log", &id, payload.clone(), offset).await;
                match result {
                    Err(ProxyError::Unavailable) if !unsure => unsure = true,
                    result => return (unsure, result),
                }
            }
        });
        if (r / 1000).is_multiple_of(5) {
            let handle = task.abort_handle();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(i * 4 + 10 + r / 10000 % 100)).await;
                handle.abort();
            });
        }
        tasks.push((i, offset, task));
    }
    let mut results = Vec::new();
    for (i, offset, task) in tasks {
        results.push((i, offset, task.await));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let fresh = AppendService::new(memory, Config::default()).unwrap();
    let bytes = match fresh.read("log", None).await {
        Ok(read) => read.stream.try_collect::<Vec<_>>().await.unwrap().concat(),
        // If the first append is cut off, no other can follow.
        Err(ProxyError::NotFound) => Vec::new(),
        Err(error) => panic!("{error:?}"),
    };
    let mut at = HashMap::new();
    for (n, c) in bytes.chunks(8).enumerate() {
        let i: u64 = std::str::from_utf8(&c[1..7]).unwrap().parse().unwrap();
        assert!(at.insert(i, n as u64 * 8).is_none(), "stored twice");
    }
    let mut count = [0; 5];
    for (i, offset, result) in results {
        match result {
            Err(_) => count[3] += 1,
            Ok((_, Ok(reply))) => {
                count[0] += 1;
                assert_eq!(at.get(&i), Some(&reply.receipt.offset), "seed {seed} r{i}");
                assert!(offset.is_none_or(|o| o == reply.receipt.offset));
            }
            Ok((unsure, Err(ProxyError::Conflict(e)))) => {
                count[1] += 1;
                assert!(
                    !at.contains_key(&i),
                    "seed {seed} r{i} refused but stored, unsure {unsure}: {e}"
                );
            }
            Ok((_, Err(ProxyError::Unavailable))) => count[2] += 1,
            Ok((_, Err(e))) => panic!("{e:?}"),
        }
    }
    count[4] = at.len();
    count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refusals_hold_with_timeouts_and_aborts() {
    let rounds = futures::future::join_all((0..160).map(|seed| tokio::spawn(round(seed)))).await;
    let mut sum = [0; 5];
    let mut bad = 0;
    for r in rounds {
        match r {
            Ok(r) => (0..5).for_each(|i| sum[i] += r[i]),
            Err(_) => bad += 1,
        }
    }
    assert_eq!(bad, 0);
}

/// The second root is stored late, even after the client has given up. The others take 40 ms.
#[derive(Debug)]
struct Late(Arc<InMemory>, AtomicU64);
impl std::fmt::Display for Late {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("late")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Late {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        let (s, l) = (self.0.clone(), l.clone());
        let root = l.as_ref().ends_with("manifest.json");
        // The first root is stored in 40 ms, the second 100 ms after its timeout.
        let wait = match root {
            true => match self.1.fetch_add(1, Ordering::SeqCst) {
                0 => 40,
                1 => 160,
                _ => 40,
            },
            false => 5,
        };
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(wait)).await;
            s.put_opts(&l, p, o).await
        })
        .await
        .unwrap()
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.0.get_opts(l, o).await
    }
    async fn delete(&self, l: &Path) -> Result<()> {
        self.0.delete(l).await
    }
    fn list(&self, p: Option<&Path>) -> futures::stream::BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(p).await
    }
    async fn copy(&self, a: &Path, b: &Path) -> Result<()> {
        self.0.copy(a, b).await
    }
    async fn copy_if_not_exists(&self, a: &Path, b: &Path) -> Result<()> {
        self.0.copy_if_not_exists(a, b).await
    }
}

/// Every CAS is applied after its client has timed out; only the predecessor gives up.
#[tokio::test]
async fn a_late_put_after_a_timeout() {
    let memory = Arc::new(InMemory::new());
    let config = Config {
        io_timeout: Duration::from_millis(60),
        max_attempts: 1,
        ..Config::default()
    };
    let service = Arc::new(
        AppendService::new(Arc::new(Late(memory.clone(), AtomicU64::new(0))), config).unwrap(),
    );
    let run = |id: &'static str, at: u64| {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .append("log", id, Bytes::from_static(b"12345"), Some(at))
                .await
        })
    };
    let _x = run("x", 0);
    tokio::time::sleep(Duration::from_millis(15)).await;
    let (k, j) = (run("k", 5), run("j", 10));
    // The second root is sent at about 55 ms, times out at 115 and is stored at 215.
    // Its leader has no attempts left then, and leaves without having been cut off.
    let _ = k.await.unwrap();
    let result = j.await.unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let fresh = AppendService::new(memory, Config::default()).unwrap();
    let length = fresh.read("log", None).await.unwrap().full_length;
    assert!(!(result.is_err() && length == 15), "refused but stored");
}

/// The one that writes a root for others is cut off, and the write goes on.
#[tokio::test]
async fn a_late_put_after_an_abort() {
    let memory = Arc::new(InMemory::new());
    let service = Arc::new(
        AppendService::new(
            Arc::new(Late(memory.clone(), AtomicU64::new(0))),
            Config::default(),
        )
        .unwrap(),
    );
    let run = |id: &'static str, at: Option<u64>| {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .append("log", id, Bytes::from_static(b"12345"), at)
                .await
        })
    };
    let x = run("x", Some(0));
    tokio::time::sleep(Duration::from_millis(15)).await;
    // Both read a root without the first append, and wait for their turn.
    let k = run("k", None);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let j = run("j", Some(5));
    x.await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    // This one is storing both now.
    k.abort();
    let result = j.await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let fresh = AppendService::new(memory, Config::default()).unwrap();
    let length = fresh.read("log", None).await.unwrap().full_length;
    assert_eq!((result.unwrap().receipt.offset, length), (5, 10));
}

/// A chain that is in the queue as a whole is stored as a whole, and gaps end soon.
#[tokio::test]
async fn chains_end() {
    let config = throttle::ThrottleConfig {
        wait_get_per_call: Duration::from_millis(10),
        wait_put_per_call: Duration::from_millis(20),
        ..Default::default()
    };
    let store = Arc::new(throttle::ThrottledStore::new(InMemory::new(), config));
    let service = Arc::new(AppendService::new(store, Config::default()).unwrap());
    let append = |id: String, at: Option<u64>| {
        let service = service.clone();
        async move {
            service
                .append("log", &id, Bytes::from_static(b"ab"), at)
                .await
        }
    };
    let chain = (0..20u64).map(|i| append(format!("c{i}"), Some(i * 2)));
    let results = futures::future::join_all(chain).await;
    assert!(results.iter().all(|r| r.is_ok()));
    // Gaps: nobody ever writes the offsets between, while others keep appending.
    let gaps = (0..300u64).map(|i| append(format!("g{i}"), Some(100_001 + i * 2)));
    let others = (0..300u64).map(|i| append(format!("n{i}"), None));
    let all = async {
        tokio::join!(
            futures::future::join_all(gaps),
            futures::future::join_all(others)
        )
    };
    let (gaps, others) = tokio::time::timeout(Duration::from_secs(20), all)
        .await
        .unwrap();
    assert!(gaps
        .iter()
        .all(|r| matches!(r, Err(ProxyError::Conflict(_)))));
    assert!(others.iter().all(|r| r.is_ok()));
}
