use super::*;
use parking_lot::Mutex;
use std::sync::Arc;

/// Fails `errors` times (as out of file descriptors would), then hands out
/// connections numbered from 0, forever.
struct Flaky {
    errors: usize,
    next: u32,
}

impl Accept for Flaky {
    type Conn = u32;
    async fn accept(&mut self) -> std::io::Result<(u32, SocketAddr)> {
        if self.errors > 0 {
            self.errors -= 1;
            return Err(std::io::Error::from_raw_os_error(24)); // EMFILE
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        self.next += 1;
        Ok((self.next - 1, "127.0.0.1:1".parse().unwrap()))
    }
}

/// Errors in a row pause longer and longer (no busy loop) and never end
/// the loop: once accepts work again, connections are served.
#[tokio::test(start_paused = true)]
async fn failed_accepts_back_off_and_dont_stop_the_loop() {
    let served = Arc::new(Mutex::new(Vec::new()));
    let s = served.clone();
    let start = tokio::time::Instant::now();
    let task = tokio::spawn(accepting(
        Flaky { errors: 8, next: 0 },
        "test",
        move |c, _| {
            let s = s.clone();
            async move { s.lock().push((c, tokio::time::Instant::now())) }
        },
    ));
    while served.lock().len() < 3 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    task.abort();
    let served = served.lock();
    assert_eq!(
        served.iter().map(|(c, _)| *c).collect::<Vec<_>>()[..3],
        [0, 1, 2]
    );
    // 50+100+200+400+800 ms, then 1 s three times: 4.55 s before the first.
    let waited = served[0].1 - start;
    let want: Duration = (0..8)
        .map(|i| (MIN_PAUSE * 2u32.pow(i)).min(MAX_PAUSE))
        .sum();
    assert!(
        waited >= want,
        "waited {:?}, want at least {:?}",
        waited,
        want
    );
    assert!(
        waited < want + Duration::from_millis(100),
        "waited {:?}",
        waited
    );
}

/// A message repeated within the period is held back (and counted), then
/// said again with the count; different keys don't hold each other back.
#[test]
fn log_throttle_holds_repeats_back_and_counts_them() {
    let t = LogThrottle::new(Duration::from_millis(100));
    assert_eq!(t.allow("vol"), Some(0));
    assert_eq!(t.allow("vol"), None);
    assert_eq!(t.allow("vol"), None);
    assert_eq!(t.allow("other"), Some(0));
    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(t.allow("vol"), Some(2));
    assert_eq!(t.allow("vol"), None);
}

/// The first answer wins; a refusal stops the asking (the others would
/// refuse too); with no answer at all, each endpoint's reason.
#[tokio::test]
async fn try_each_asks_in_turn_until_one_answers() {
    let asked = Mutex::new(Vec::new());
    let ask = |ep: &'static str| {
        asked.lock().push(ep);
        async move {
            match ep {
                "down" => Answer::Unreachable("refused".to_string()),
                "no" => Answer::Refused("not allowed"),
                _ => Answer::Got(ep.len()),
            }
        }
    };
    assert_eq!(try_each(["down", "ok", "no"], ask).await.unwrap(), 2);
    assert_eq!(*asked.lock(), ["down", "ok"]);

    assert!(matches!(
        try_each(["down", "no", "ok"], ask).await,
        Err(Tried::Refused("not allowed"))
    ));
    let e = try_each(["down", "down"], ask).await.unwrap_err();
    assert_eq!(e.to_string(), "down: refused; down: refused");
    let none: [&str; 0] = [];
    assert_eq!(
        try_each(none, ask).await.unwrap_err().to_string(),
        "no cluster endpoints"
    );
}

/// A node answering every request with `status` and `body`, counting them.
#[cfg(feature = "http")]
async fn node(status: u16, body: &'static str) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let app = axum::Router::new().fallback(move || {
        let h = h.clone();
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            (axum::http::StatusCode::from_u16(status).unwrap(), body)
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    (url, hits)
}

/// H-32: one multi-node client for every caller. A 5xx or no answer goes
/// to the next node; a 4xx is the answer every node would give, so the
/// rest aren't asked; nor are they after a 2xx that can't be read (the
/// node did it: a POST isn't sent twice); extra accepted statuses are
/// answers.
#[cfg(feature = "http")]
#[tokio::test]
async fn h32_cluster_http_asks_the_next_node_only_when_another_might_answer() {
    use std::sync::atomic::Ordering::SeqCst;
    let closed = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", l.local_addr().unwrap())
    };
    let (sealed, sealed_hits) = node(503, "sealed").await;
    let (broken, _) = node(500, "oops").await;
    let (garbled, _) = node(200, "not json").await;
    let (good, good_hits) = node(200, "[1,2]").await;
    let (refusing, _) = node(403, "no").await;
    let get = |c: &reqwest::Client, ep: &str| c.get(format!("{}/x", ep));
    let http = |eps: Vec<&String>| ClusterHttp::new(reqwest::Client::new(), eps);

    let v: Vec<u32> = http(vec![&closed, &sealed, &broken, &good])
        .json(get)
        .await
        .unwrap();
    assert_eq!(v, vec![1, 2]);
    assert_eq!((sealed_hits.load(SeqCst), good_hits.load(SeqCst)), (1, 1));

    let e = http(vec![&garbled, &good])
        .json::<Vec<u32>>(get)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Tried::Refused(m) if m.contains("200") && m.contains("unreadable")),
        "{}",
        e
    );
    assert_eq!(good_hits.load(SeqCst), 1, "answered: the rest not asked");

    let e = http(vec![&refusing, &good]).ok(get).await.unwrap_err();
    assert!(
        matches!(&e, Tried::Refused(m) if m.contains("403") && m.contains("no")),
        "{}",
        e
    );
    assert_eq!(good_hits.load(SeqCst), 1, "refused: the rest not asked");

    let e = http(vec![&closed, &sealed]).ok(get).await.unwrap_err();
    let Tried::Nobody(why) = &e else {
        panic!("{}", e)
    };
    assert_eq!(why.len(), 2);
    assert!(why[1].contains("sealed"), "{:?}", why);
    assert!(matches!(http(vec![]).ok(get).await, Err(Tried::Nobody(w)) if w.is_empty()));

    let (missing, _) = node(404, "none").await;
    let got = http(vec![&missing])
        .ask(&[404], get, |r| async move { Ok(r.status().as_u16()) })
        .await
        .unwrap();
    assert_eq!(got, 404);
}
