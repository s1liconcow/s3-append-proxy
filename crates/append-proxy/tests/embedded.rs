use append_proxy::server::{Args, Embedded};
use bytes::Bytes;
use clap::Parser;
use s3_proxy_client::append::{AppendClient, Error};
use std::{
    net::TcpListener,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::task::JoinSet;

const TIMEOUT: Duration = Duration::from_secs(10);

fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

/// Start a service. Returns the client in this process and one that uses HTTP.
async fn start(address: &str, options: &[&str]) -> (AppendClient, AppendClient) {
    let token = "a secret";
    let command = ["append-proxy", "--listen", address, "--bearer-token", token];
    let args = Args::parse_from(command.iter().chain(options));
    let service = Embedded::open(args, TIMEOUT).await.unwrap();
    let local = service.client();
    tokio::spawn(service.serve());
    let http = AppendClient::builder(format!("http://{address}").parse().unwrap())
        .allow_http(true)
        .bearer_token(token)
        .timeout(TIMEOUT)
        .build()
        .unwrap();
    (local, http)
}

fn status<T: std::fmt::Debug>(result: Result<T, Error>) -> u16 {
    match result {
        Err(Error::Status(status)) => status.as_u16(),
        other => panic!("expected an error from the service, got {other:?}"),
    }
}

/// Both clients must see one state and get the same answers.
async fn compare(local: &AppendClient, http: &AppendClient) {
    for (index, (one, other)) in [(local, http), (http, local)].into_iter().enumerate() {
        let key = format!("log {index}/ü");
        assert_eq!(one.length(&key).await.unwrap(), None);
        assert_eq!(status(one.read_range(&key, 0..1).await), 404);
        let first = Bytes::from_static(b"hello ");
        let reply = one.append(&key, "1", first.clone(), Some(0)).await.unwrap();
        assert!(!reply.replayed && reply.receipt.total_length == 6);
        let again = other.append(&key, "1", first.clone(), Some(0)).await;
        let again = again.unwrap();
        assert!(again.replayed && again.receipt == reply.receipt);
        other
            .append(&key, "2", Bytes::from_static(b"world"), None)
            .await
            .unwrap();
        for client in [one, other] {
            assert_eq!(client.length(&key).await.unwrap(), Some(11));
            assert_eq!(client.read_range(&key, 0..11).await.unwrap(), "hello world");
            assert_eq!(client.read_range(&key, 4..8).await.unwrap(), "o wo");
            assert!(matches!(
                client.read_range(&key, 4..12).await,
                Err(Error::Response)
            ));
            assert_eq!(status(client.read_range(&key, 11..12).await), 416);
            let late = client.append(&key, "3", first.clone(), Some(6)).await;
            assert_eq!(status(late), 409);
            let changed = client.append(&key, "2", first.clone(), None).await;
            assert_eq!(status(changed), 409);
            let large = Bytes::from(vec![0; 70_000]);
            assert_eq!(status(client.append(&key, "4", large, None).await), 413);
        }
        // This has no direct method.
        let tag = one.validator(&key).await.unwrap();
        assert_eq!(other.validator(&key).await.unwrap(), tag);
    }
}

async fn compare_retired(one: &AppendClient, other: &AppendClient, key: &str) {
    one.append(key, "1", "x".into(), None).await.unwrap();
    let tag = other.validator(key).await.unwrap();
    one.retire(key, Some(&tag)).await.unwrap();
    for client in [one, other] {
        assert_eq!(status(client.length(key).await), 410);
        assert_eq!(status(client.read_range(key, 0..1).await), 410);
        let after = client.append(key, "2", "x".into(), None).await;
        assert_eq!(status(after), 410);
    }
}

const LIMITS: [&str; 3] = ["--allow-retire", "--max-append-bytes", "65536"];

#[tokio::test(flavor = "multi_thread")]
async fn the_client_in_the_process_and_http_agree() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path().to_str().unwrap();
    for storage in [&["--memory"][..], &["--ssd-dir", directory]] {
        let options = [storage, &LIMITS].concat();
        let (local, http) = start(&free_address(), &options).await;
        compare(&local, &http).await;
        compare_retired(&local, &http, "a").await;
        compare_retired(&http, &local, "b").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn busy_callers_over_http_do_not_turn_away_the_process() {
    let options = ["--memory", "--max-inflight", "1"];
    let (local, http) = start(&free_address(), &options).await;
    let mut others = JoinSet::new();
    for caller in 0..4 {
        let http = http.clone();
        others.spawn(async move {
            for id in 0..200 {
                let _ = http
                    .append(&format!("{caller}"), &id.to_string(), "x".into(), None)
                    .await;
            }
        });
    }
    for id in 0..200 {
        local
            .append("log", &id.to_string(), "x".into(), Some(id))
            .await
            .unwrap();
        assert_eq!(local.length("log").await.unwrap(), Some(id + 1));
    }
    others.join_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_that_waits_for_the_disk_shares_it_with_others() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path().to_str().unwrap();
    let options = ["--ssd-dir", directory, "--raft-shards", "1"];
    let (local, http) = start(&free_address(), &options).await;
    let write = |client: AppendClient, key: &'static str| async move {
        for id in 0..200 {
            let reply = client
                .append(key, &id.to_string(), "x".into(), Some(id))
                .await
                .unwrap();
            assert!(!reply.replayed);
        }
    };
    let runtime = tokio::runtime::Handle::current();
    let patient = local.clone();
    let patient = std::thread::spawn(move || {
        append_proxy::tier::wait_here();
        runtime.block_on(write(patient, "patient"));
    });
    tokio::join!(write(http.clone(), "http"), write(local, "local"));
    while !patient.is_finished() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    patient.join().unwrap();
    for key in ["patient", "http", "local"] {
        assert_eq!(http.length(key).await.unwrap(), Some(200));
    }
}

/// Append at the end until `count` appends got through or `stop` is set.
async fn follow(client: AppendClient, name: &str, count: usize, stop: &AtomicBool) -> usize {
    let mut end = client.length("log").await.unwrap().unwrap_or(0);
    for landed in 0..count {
        loop {
            if stop.load(Ordering::Relaxed) {
                return landed;
            }
            let id = format!("{name}-{landed}-{end}");
            match client.append("log", &id, "x".into(), Some(end)).await {
                Ok(reply) => break end = reply.receipt.total_length,
                Err(Error::Status(status)) if status.as_u16() == 409 => {
                    end = client.length("log").await.unwrap().unwrap();
                }
                Err(error) => panic!("{error}"),
            }
        }
    }
    count
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_over_http_gets_its_turn() {
    let (local, http) = start(&free_address(), &["--memory"]).await;
    let stop = Arc::new(AtomicBool::new(false));
    let seen = stop.clone();
    let busy = tokio::spawn(async move { follow(local, "local", usize::MAX, &seen).await });
    follow(http, "http", 50, &AtomicBool::new(false)).await;
    stop.store(true, Ordering::Relaxed);
    let local = busy.await.unwrap();
    println!("{local} appends in the process against 50 over HTTP");
    assert!(local < 3000, "{local} against 50");
}

/// Only one voter leads a shard, so the others must forward.
#[tokio::test(flavor = "multi_thread")]
async fn every_voter_serves_its_process() {
    let addresses = [free_address(), free_address(), free_address()];
    let origin = |(index, address)| format!("{}=http://{address}", index + 1);
    let peers = addresses.iter().enumerate().map(origin);
    let peers = peers.collect::<Vec<_>>().join(",");
    let directory = tempfile::tempdir().unwrap();
    let archive = format!("http://{}", free_address());
    let mut clients = Vec::new();
    for (index, address) in addresses.iter().enumerate() {
        let id = (index + 1).to_string();
        let path = directory.path().join(&id);
        let options = [
            &["--ssd-dir", path.to_str().unwrap(), "--node-id", &id][..],
            &["--raft-peers", &peers, "--raft-token", "between voters"],
            &["--raft-shards", "2"],
            // Voters must have an archive, but keep what it does not take.
            &["--bucket", "none", "--endpoint", &archive, "--allow-http"],
            &LIMITS,
        ];
        clients.push(start(address, &options.concat()).await);
    }
    // The first requests can come before each voter knows the leaders.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    for (local, _) in &clients {
        for key in ["a", "b", "c", "d", "e", "f"] {
            while let Err(error) = local.length(key).await {
                assert!(tokio::time::Instant::now() < deadline, "{error}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    compare(&clients[0].0, &clients[1].0).await;
    for (offset, id) in (0..30).map(|id| (id, id.to_string())) {
        let (local, _) = &clients[offset as usize % 3];
        for key in ["a", "b", "c", "d"] {
            local
                .append(key, &id, "x".into(), Some(offset))
                .await
                .unwrap();
        }
    }
}

#[test]
fn the_process_must_serve_objects_itself() {
    let run = tokio::runtime::Runtime::new().unwrap();
    for options in [
        &["--s3-api-upstream", "http://127.0.0.1:1"][..],
        &[
            "--ssd-dir",
            "/nowhere",
            "--raft-only",
            "--raft-peers",
            "1=http://127.0.0.1:1",
        ],
        &["--bucket", "nothing", "--collect-segments"],
    ] {
        let args = Args::parse_from(["append-proxy"].iter().chain(options));
        assert!(run.block_on(Embedded::open(args, TIMEOUT)).is_err());
    }
}
