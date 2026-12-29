//! A journal whose append service elects a new leader.
use append_journal::Journal;
use append_proxy::{router_with_retirement, AppendService, Config};
use axum::{
    extract::Request,
    http::StatusCode,
    middleware::{from_fn, Next},
    response::{IntoResponse, Response},
};
use object_store::memory::InMemory;
use s3_proxy_client::append::AppendClient;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::net::TcpListener;

fn client(listener: &TcpListener) -> AppendClient {
    let origin = format!("http://{}", listener.local_addr().unwrap());
    AppendClient::builder(origin.parse().unwrap())
        .allow_http(true)
        .build()
        .unwrap()
}

#[tokio::test]
async fn commits_outlast_an_election_after_a_voter_died() {
    let service =
        Arc::new(AppendService::new(Arc::new(InMemory::new()), Config::default()).unwrap());
    let elected = Instant::now() + Duration::from_secs(4);
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut clients = vec![client(&dead)];
    drop(dead);
    for _ in 0..2 {
        let app = router_with_retirement(service.clone(), None, 64, true).layer(from_fn(
            move |request: Request, next: Next| async move {
                if Instant::now() < elected {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                let response: Response = next.run(request).await;
                response
            },
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        clients.push(client(&listener));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    }
    let mut journal = Journal::new(clients, "test/v1", "journal").unwrap();
    journal.commit(b"acknowledged").await.unwrap();
    assert!(Instant::now() >= elected);
}
