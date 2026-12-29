use append_proxy::{AppendService, Config, ProxyError};
use bytes::Bytes;
use object_store::{
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
    ObjectStore,
};
use std::{sync::Arc, time::Duration};

/// The store applies a PUT after its delay even if the client has gone away.
#[derive(Debug)]
struct Detached(Arc<dyn ObjectStore>);
impl std::fmt::Display for Detached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("detached")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Detached {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let (s, l) = (self.0.clone(), location.clone());
        tokio::spawn(async move { s.put_opts(&l, payload, opts).await })
            .await
            .unwrap()
    }
    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(location, options).await
    }
    async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
        self.0.delete(location).await
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.0.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.0.copy(from, to).await
    }
    async fn copy_if_not_exists(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.0.copy_if_not_exists(from, to).await
    }
}

/// A leader that goes away during the CAS of a batch must not let a member of that batch
/// be refused while the CAS can still be stored.
#[tokio::test]
async fn a_refused_append_is_never_stored() {
    let mut bad = Vec::new();
    for cut in (60..180).step_by(5) {
        let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = ThrottleConfig {
            wait_get_per_call: Duration::from_millis(20),
            wait_put_per_call: Duration::from_millis(40),
            ..ThrottleConfig::default()
        };
        let slow = Arc::new(Detached(Arc::new(ThrottledStore::new(
            memory.clone(),
            config,
        ))));
        let service = Arc::new(AppendService::new(slow, Config::default()).unwrap());
        let run = |id: &'static str, text: &'static str, at: u64| {
            let service = service.clone();
            tokio::spawn(
                async move { service.append("log", id, Bytes::from(text), Some(at)).await },
            )
        };
        // While this is being committed, the other two get into the queue.
        let _x = run("x", "x", 0);
        tokio::time::sleep(Duration::from_millis(15)).await;
        let k = run("k", "012345678", 1);
        let j = run("j", "after", 10);
        tokio::time::sleep(Duration::from_millis(cut)).await;
        k.abort();
        let result = j.await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let fresh = AppendService::new(memory, Config::default()).unwrap();
        let length = fresh.read("log", None).await.map(|r| r.full_length).ok();
        if matches!(result, Err(ProxyError::Conflict(_))) && length == Some(15) {
            bad.push(cut);
        }
    }
    assert!(
        bad.is_empty(),
        "refused but stored when cut after {bad:?} ms"
    );
}
