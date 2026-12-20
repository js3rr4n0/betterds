//! End-to-end load test.
//!
//!   cargo run --release --bin loadtest -- [addr] [clients] [messages]
//!
//! Registers `clients` users, puts them all in one guild, has them all
//! connected at once, then sends `messages` messages and measures, for every
//! delivery to every client, the latency from send to receipt. Run the server
//! with BETTERDS_NO_RATELIMIT=1 so the sender isn't throttled.

use betterds::proto::{self, ClientFrame, ServerFrame};
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message as WsMsg;

async fn http(addr: &str, method: &str, path: &str, body: &str) -> anyhow::Result<String> {
    let mut s = TcpStream::connect(addr).await?;
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await?;
    let mut out = String::new();
    s.read_to_string(&mut out).await?;
    Ok(out
        .split_once("\r\n\r\n")
        .map(|x| x.1.to_string())
        .unwrap_or_default())
}

fn json_field(s: &str, key: &str) -> Option<u64> {
    let i = s.find(&format!("\"{key}\":"))? + key.len() + 3;
    s[i..]
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>;

async fn open(addr: &str, token: &str) -> anyhow::Result<(Ws, ServerFrame)> {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/gateway")).await?;
    ws.send(WsMsg::Binary(
        proto::encode(&ClientFrame::Identify {
            token: token.into(),
        })
        .into(),
    ))
    .await?;
    loop {
        if let Some(Ok(WsMsg::Binary(b))) = ws.next().await {
            let f: ServerFrame = proto::decode(&b)?;
            if matches!(f, ServerFrame::Ready { .. }) {
                return Ok((ws, f));
            }
        } else {
            anyhow::bail!("closed before ready");
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let addr = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "127.0.0.1:8080".into());
    let clients: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(1000);
    let messages: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(200);
    let run = now_us() % 1_000_000_000;

    let rss0 = json_field(&http(&addr, "GET", "/api/stats", "").await?, "rss_bytes").unwrap_or(0);
    println!("server RSS before: {:.1} MB", rss0 as f64 / 1e6);

    // 1. Register users (argon2 makes this the slow part).
    let t = Instant::now();
    let mut tokens = Vec::with_capacity(clients);
    for chunk in (0..clients).collect::<Vec<_>>().chunks(64) {
        let futs = chunk.iter().map(|i| {
            let addr = addr.clone();
            async move {
                let body = format!(r#"{{"name":"lt{run}_{i}","password":"password123"}}"#);
                let r = http(&addr, "POST", "/api/register", &body).await?;
                let tok = r
                    .split("\"token\":\"")
                    .nth(1)
                    .and_then(|s| s.split('"').next())
                    .ok_or_else(|| anyhow::anyhow!("register failed: {r}"))?;
                anyhow::Ok(tok.to_string())
            }
        });
        for r in futures_util::future::join_all(futs).await {
            tokens.push(r?);
        }
    }
    println!("registered {clients} users in {:.1?}", t.elapsed());
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let rss_reg =
        json_field(&http(&addr, "GET", "/api/stats", "").await?, "rss_bytes").unwrap_or(0);
    println!(
        "server RSS after registration: {:.1} MB",
        rss_reg as f64 / 1e6
    );

    // 2. User 0 creates a guild; everybody else joins it.
    let (mut owner, _) = open(&addr, &tokens[0]).await?;
    owner
        .send(WsMsg::Binary(
            proto::encode(&ClientFrame::CreateGuild {
                name: "load".into(),
            })
            .into(),
        ))
        .await?;
    let (invite, channel_id) = loop {
        if let Some(Ok(WsMsg::Binary(b))) = owner.next().await
            && let ServerFrame::GuildCreate { guild: g } = proto::decode(&b)?
        {
            break (g.invite, g.channels[0].id);
        }
    };

    // Connect everyone first (no guilds yet => tiny Ready) to measure the
    // pure per-connection cost, then join (which is O(N^2) member traffic).
    let t = Instant::now();
    let mut conns = Vec::with_capacity(clients);
    for chunk in tokens[1..].chunks(100) {
        let futs = chunk.iter().map(|tok| {
            let addr = addr.clone();
            async move { anyhow::Ok(open(&addr, tok).await?.0) }
        });
        for r in futures_util::future::join_all(futs).await {
            conns.push(r?);
        }
    }
    tokio::time::sleep(Duration::from_millis(1000)).await;
    let rss_conn =
        json_field(&http(&addr, "GET", "/api/stats", "").await?, "rss_bytes").unwrap_or(0);
    println!(
        "connected {} idle clients in {:.1?}; server RSS {:.1} MB  (~{:.1} KB per connection)",
        conns.len() + 1,
        t.elapsed(),
        rss_conn as f64 / 1e6,
        rss_conn.saturating_sub(rss_reg) as f64 / 1024.0 / clients as f64
    );

    let t = Instant::now();
    for ws in conns.iter_mut() {
        ws.send(WsMsg::Binary(
            proto::encode(&ClientFrame::JoinGuild {
                invite: invite.clone(),
            })
            .into(),
        ))
        .await?;
    }
    // Drain the join storm on every socket until it goes quiet.
    let mut quiet_rounds = 0;
    while quiet_rounds < 3 {
        let mut any = false;
        for ws in conns.iter_mut() {
            while let Ok(Some(_)) = tokio::time::timeout(Duration::from_micros(50), ws.next()).await
            {
                any = true;
            }
        }
        while let Ok(Some(_)) = tokio::time::timeout(Duration::from_micros(50), owner.next()).await
        {
        }
        quiet_rounds = if any { 0 } else { quiet_rounds + 1 };
    }
    let rss_join =
        json_field(&http(&addr, "GET", "/api/stats", "").await?, "rss_bytes").unwrap_or(0);
    println!(
        "join phase took {:.1?} (mostly this harness draining every socket); server RSS {:.1} MB",
        t.elapsed(),
        rss_join as f64 / 1e6
    );

    // 3. Receivers record latency of every MessageCreate.
    let expected = (messages * clients) as u64;
    let received = Arc::new(AtomicU64::new(0));
    let lat = Arc::new(parking_lot::Mutex::new(Vec::<u32>::with_capacity(
        expected as usize,
    )));
    let bytes_in = Arc::new(AtomicU64::new(0));
    conns.push(owner);
    let mut sender = None;
    for (i, ws) in conns.into_iter().enumerate() {
        let (sink, mut stream) = ws.split();
        if i == 0 {
            sender = Some(sink);
        } else {
            tokio::spawn(async move {
                let _keep_open = sink;
                std::future::pending::<()>().await
            });
        }
        let (received, lat, bytes_in) = (received.clone(), lat.clone(), bytes_in.clone());
        tokio::spawn(async move {
            let mut local = Vec::new();
            while let Some(Ok(m)) = stream.next().await {
                if let WsMsg::Binary(b) = m
                    && let Ok(ServerFrame::MessageCreate { message, .. }) = proto::decode(&b)
                {
                    bytes_in.fetch_add(b.len() as u64, Ordering::Relaxed);
                    if let Ok(sent) = message.content.parse::<u64>() {
                        local.push(now_us().saturating_sub(sent) as u32);
                    }
                    if local.len() >= 64 {
                        lat.lock().extend(local.drain(..));
                    }
                    received.fetch_add(1, Ordering::Relaxed);
                }
            }
            lat.lock().extend(local);
        });
    }
    let mut sender = sender.unwrap();

    // 4. Send.
    let t = Instant::now();
    for i in 0..messages {
        let f = ClientFrame::Send {
            channel_id,
            content: now_us().to_string(),
            attachments: vec![],
            nonce: i as u32,
        };
        sender.send(WsMsg::Binary(proto::encode(&f).into())).await?;
        if i % 50 == 49 {
            tokio::task::yield_now().await;
        }
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    while received.load(Ordering::Relaxed) < expected && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let elapsed = t.elapsed();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let got = received.load(Ordering::Relaxed);
    let mut l = std::mem::take(&mut *lat.lock());
    l.sort_unstable();
    let pct = |p: f64| {
        l.get(((l.len() as f64 * p) as usize).min(l.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0) as f64
            / 1000.0
    };
    println!("\n{messages} messages x {clients} recipients = {expected} deliveries");
    println!(
        "delivered {got} ({:.2}%) in {:.2?}  ->  {:.0} deliveries/s",
        got as f64 * 100.0 / expected as f64,
        elapsed,
        got as f64 / elapsed.as_secs_f64()
    );
    println!(
        "avg frame size: {:.1} bytes",
        bytes_in.load(Ordering::Relaxed) as f64 / got.max(1) as f64
    );
    println!(
        "latency ms: p50 {:.2}  p90 {:.2}  p99 {:.2}  max {:.2}",
        pct(0.5),
        pct(0.9),
        pct(0.99),
        pct(1.0)
    );

    let stats = http(&addr, "GET", "/api/stats", "").await?;
    let rss1 = json_field(&stats, "rss_bytes").unwrap_or(0);
    println!("server RSS after burst: {:.1} MB", rss1 as f64 / 1e6);
    std::process::exit(0);
}
