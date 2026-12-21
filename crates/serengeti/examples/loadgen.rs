//! Minimal, dependency-free MQTT 3.1.1 load generator used by the
//! comparative benchmarks in `benchmark/`.
//!
//! It speaks just enough of the wire protocol to create connections,
//! subscribe to a topic and stream pipelined QoS 0/1 PUBLISH packets. Keeping
//! the generator tiny and allocation-light makes sure the measured numbers
//! describe the broker rather than the client library.
//!
//! Examples:
//!   cargo run --release -p serengeti --example loadgen -- throughput --port 5100 \
//!       --publishers 4 --subscribers 10 --messages 200000 --payload 64
//!   cargo run --release -p serengeti --example loadgen -- connections --port 5100 --count 5000
//!   cargo run --release -p serengeti --example loadgen -- idle --port 5100 --count 2000 \
//!       --pid $(pidof serengeti) --hold-seconds 3

use std::collections::HashMap;
use std::env;
use std::io::{BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
struct Args {
    values: HashMap<String, String>,
}

impl Args {
    fn parse() -> Self {
        let mut values = HashMap::new();
        let mut iter = env::args().skip(2);
        while let Some(key) = iter.next() {
            if let Some(key) = key.strip_prefix("--") {
                let value = iter.next().unwrap_or_default();
                values.insert(key.to_string(), value);
            }
        }
        Self { values }
    }

    fn get<T: std::str::FromStr>(&self, key: &str, default: T) -> T {
        self.values
            .get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    fn string(&self, key: &str, default: &str) -> String {
        self.values
            .get(key)
            .cloned()
            .unwrap_or_else(|| default.to_string())
    }
}

fn encode_remaining_length(out: &mut Vec<u8>, mut len: usize) {
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
}

fn encode_string(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn connect_packet_with_keepalive(client_id: &str, keepalive_secs: u16) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + client_id.len());
    encode_string(&mut body, "MQTT");
    body.push(0x04); // protocol level 4 (MQTT 3.1.1)
    body.push(0x02); // clean session
    body.extend_from_slice(&keepalive_secs.to_be_bytes());
    encode_string(&mut body, client_id);

    let mut packet = Vec::with_capacity(body.len() + 5);
    packet.push(0x10);
    encode_remaining_length(&mut packet, body.len());
    packet.extend_from_slice(&body);
    packet
}

fn subscribe_packet(packet_id: u16, topic: &str, qos: u8) -> Vec<u8> {
    let mut body = Vec::with_capacity(5 + topic.len());
    body.extend_from_slice(&packet_id.to_be_bytes());
    encode_string(&mut body, topic);
    body.push(qos);

    let mut packet = Vec::with_capacity(body.len() + 5);
    packet.push(0x82);
    encode_remaining_length(&mut packet, body.len());
    packet.extend_from_slice(&body);
    packet
}

fn publish_packet(topic: &str, payload: &[u8], qos: u8, packet_id: u16, retain: bool) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + topic.len() + payload.len());
    encode_string(&mut body, topic);
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.extend_from_slice(payload);

    let mut packet = Vec::with_capacity(body.len() + 5);
    packet.push(0x30 | (qos << 1) | if retain { 0x01 } else { 0 });
    encode_remaining_length(&mut packet, body.len());
    packet.extend_from_slice(&body);
    packet
}

fn open_connection(addr: &str) -> std::io::Result<TcpStream> {
    let sock = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "bad address"))?;
    let stream = TcpStream::connect_timeout(&sock, Duration::from_secs(10))?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(60)))?;
    stream.set_write_timeout(Some(Duration::from_secs(60)))?;
    Ok(stream)
}

fn handshake(stream: &mut TcpStream, client_id: &str) -> std::io::Result<()> {
    handshake_with_keepalive(stream, client_id, 60)
}

fn handshake_with_keepalive(
    stream: &mut TcpStream,
    client_id: &str,
    keepalive_secs: u16,
) -> std::io::Result<()> {
    stream.write_all(&connect_packet_with_keepalive(client_id, keepalive_secs))?;
    let mut connack = [0u8; 4];
    stream.read_exact(&mut connack)?;
    if connack[0] != 0x20 || connack[3] != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            format!("CONNACK failed: {:02x?}", connack),
        ));
    }
    Ok(())
}

/// Read one MQTT fixed header, returning `(packet_type, remaining_length)`.
fn read_header(reader: &mut impl Read) -> std::io::Result<(u8, usize)> {
    let mut first = [0u8; 1];
    reader.read_exact(&mut first)?;

    let mut len = 0usize;
    let mut multiplier = 1usize;
    let mut byte = [0u8; 1];
    for _ in 0..4 {
        reader.read_exact(&mut byte)?;
        len += ((byte[0] & 0x7f) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    Ok(((first[0] >> 4) & 0x0f, len))
}

/// Read one MQTT packet, returning `(packet_type, body)`.
fn read_packet(reader: &mut impl Read) -> std::io::Result<(u8, Vec<u8>)> {
    let (packet_type, len) = read_header(reader)?;
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body)?;
    Ok((packet_type, body))
}

/// Skip the body of a packet without allocating, reusing `scratch`.
fn discard_body(reader: &mut impl Read, mut len: usize, scratch: &mut [u8]) -> std::io::Result<()> {
    while len > 0 {
        let chunk = len.min(scratch.len());
        reader.read_exact(&mut scratch[..chunk])?;
        len -= chunk;
    }
    Ok(())
}

fn subscribe(stream: &mut TcpStream, topic: &str) -> std::io::Result<()> {
    stream.write_all(&subscribe_packet(1, topic, 0))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let (packet_type, body) = read_packet(&mut reader)?;
        if packet_type == 9 {
            if body.len() < 3 || body[2] == 0x80 {
                return Err(std::io::Error::other("SUBACK rejected"));
            }
            return Ok(());
        }
    }
}

/// Exit the process with a failure status instead of panicking, so callers
/// (e.g. `benchmark/compare.sh`) can reject the measurement cleanly.
fn exit_on_error<T>(result: std::io::Result<T>, context: &str) -> T {
    match result {
        Ok(value) => value,
        Err(e) => {
            eprintln!("{context}: {e}");
            std::process::exit(1);
        }
    }
}

fn rss_kib(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest
                .trim()
                .trim_end_matches(" kB")
                .trim()
                .parse::<u64>()
                .ok();
        }
    }
    None
}

fn run_retained(args: &Args) {
    let host = args.string("host", "127.0.0.1");
    let port: u16 = args.get("port", 5100);
    let count: usize = args.get("count", 10_000);
    let payload_len: usize = args.get("payload", 64);
    let topic_prefix = args.string("topic-prefix", "bench/retained");
    let settle_seconds: u64 = args.get("settle-seconds", 2);
    let addr = format!("{host}:{port}");

    let client_id = format!("retained-{}", std::process::id());
    let mut stream = exit_on_error(open_connection(&addr), "connect retained publisher");
    exit_on_error(
        handshake(&mut stream, &client_id),
        "retained publisher handshake",
    );

    let payload = vec![b'r'; payload_len];
    let began = Instant::now();
    let mut batch: Vec<u8> = Vec::with_capacity(64 * (64 + payload_len));
    for i in 0..count {
        let topic = format!("{topic_prefix}/{i}");
        batch.extend_from_slice(&publish_packet(&topic, &payload, 0, 0, true));
        if batch.len() >= 64 * 1024 || i + 1 == count {
            exit_on_error(stream.write_all(&batch), "retained publish batch");
            batch.clear();
        }
    }
    exit_on_error(stream.flush(), "flush retained publisher");
    let publish_elapsed = began.elapsed();

    // Retained storage happens while the broker handles the PUBLISH packets.
    // Give it a moment so the external RSS sample sees the settled state.
    thread::sleep(Duration::from_secs(settle_seconds));
    println!(
        "RESULT retained={} payload={} publish_seconds={:.6} publish_msg_per_sec={:.0}",
        count,
        payload_len,
        publish_elapsed.as_secs_f64(),
        count as f64 / publish_elapsed.as_secs_f64().max(1e-9)
    );
}

/// Delete every retained message under the retained-test prefix by
/// publishing an empty retained payload to each topic (MQTT 3.1.1: a
/// zero-byte retained PUBLISH removes the retained message). The
/// benchmark runs this before its retained baseline sample so a previous
/// run's workload cannot pollute the delta.
fn run_clear_retained(args: &Args) {
    let host = args.string("host", "127.0.0.1");
    let port: u16 = args.get("port", 5100);
    let count: usize = args.get("count", 10_000);
    let topic_prefix = args.string("topic-prefix", "bench/retained");
    let settle_seconds: u64 = args.get("settle-seconds", 1);
    let addr = format!("{host}:{port}");

    let client_id = format!("clear-retained-{}", std::process::id());
    let mut stream = exit_on_error(open_connection(&addr), "connect retained-clear publisher");
    exit_on_error(
        handshake(&mut stream, &client_id),
        "retained-clear publisher handshake",
    );

    let mut batch: Vec<u8> = Vec::with_capacity(64 * 64);
    for i in 0..count {
        let topic = format!("{topic_prefix}/{i}");
        batch.extend_from_slice(&publish_packet(&topic, &[], 0, 0, true));
        if batch.len() >= 64 * 1024 || i + 1 == count {
            exit_on_error(stream.write_all(&batch), "retained-clear publish batch");
            batch.clear();
        }
    }
    exit_on_error(stream.flush(), "flush retained-clear publisher");
    // QoS 0 has no PUBACK; give the broker a moment to apply the deletes.
    thread::sleep(Duration::from_secs(settle_seconds));
    confirm_retained_cleared(&addr, &topic_prefix);
    println!("RESULT cleared={count}");
}

/// Confirm the deletes actually landed before the caller samples its
/// baseline: subscribe to `<prefix>/#` and require a cycle with no
/// retained delivery. A retained PUBLISH arriving means deletes are
/// still pending, so retry for a bounded period instead of assuming a
/// fixed sleep was enough. Exits non-zero if they never land.
fn confirm_retained_cleared(addr: &str, topic_prefix: &str) {
    let filter = format!("{topic_prefix}/#");
    for attempt in 0..20 {
        let client_id = format!("clear-verify-{}-{attempt}", std::process::id());
        let mut stream = exit_on_error(open_connection(addr), "connect retained verifier");
        exit_on_error(
            handshake(&mut stream, &client_id),
            "retained verifier handshake",
        );
        exit_on_error(
            stream.write_all(&subscribe_packet(1, &filter, 0)),
            "retained verifier subscribe",
        );
        exit_on_error(
            stream.set_read_timeout(Some(Duration::from_millis(400))),
            "retained verifier read timeout",
        );
        let mut reader = BufReader::with_capacity(1 << 16, stream);
        let mut retained_seen = 0usize;
        loop {
            match read_packet(&mut reader) {
                Ok((3, _)) => retained_seen += 1,
                Ok(_) => {}
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    break;
                }
                Err(e) => {
                    eprintln!("retained verifier read failed: {e}");
                    std::process::exit(1);
                }
            }
        }
        if retained_seen == 0 {
            return;
        }
        thread::sleep(Duration::from_millis(250));
    }
    eprintln!("retained messages under {topic_prefix}/# still present after clear");
    std::process::exit(1);
}

fn run_raw_idle(args: &Args) {
    let host = args.string("host", "127.0.0.1");
    let port: u16 = args.get("port", 5100);
    let count: usize = args.get("count", 1000);
    let pid: Option<u32> = args.values.get("pid").and_then(|p| p.parse().ok());
    let hold: u64 = args.get("hold-seconds", 3);
    let addr = format!("{host}:{port}");

    let baseline = pid.and_then(rss_kib);
    let mut streams = Vec::with_capacity(count);
    for _ in 0..count {
        streams.push(exit_on_error(
            open_connection(&addr),
            "connect raw idle client",
        ));
    }
    thread::sleep(Duration::from_secs(hold));
    let after = pid.and_then(rss_kib);
    let per_conn = match (baseline, after) {
        (Some(before), Some(after)) => (after.saturating_sub(before)) as f64 / count as f64,
        _ => f64::NAN,
    };
    println!(
        "RESULT raw_connections={} rss_baseline_kib={} rss_after_kib={} rss_per_connection_kib={:.2}",
        count,
        baseline
            .map(|v| v.to_string())
            .unwrap_or_else(|| "n/a".into()),
        after.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
        per_conn
    );
    drop(streams);
}

fn main() {
    let command = env::args()
        .nth(1)
        .unwrap_or_else(|| "throughput".to_string());
    let args = Args::parse();

    match command.as_str() {
        "throughput" | "fanout" => run_throughput(&args),
        "connections" => run_connections(&args),
        "idle" => run_idle(&args),
        "raw-idle" => run_raw_idle(&args),
        "retained" => run_retained(&args),
        "clear-retained" => run_clear_retained(&args),
        other => {
            eprintln!("unknown command: {other}");
            std::process::exit(2);
        }
    }
}

fn run_throughput(args: &Args) {
    let host = args.string("host", "127.0.0.1");
    let port: u16 = args.get("port", 5100);
    let publishers: usize = args.get("publishers", 1);
    let subscribers: usize = args.get("subscribers", 0);
    let total_messages: usize = args.get("messages", 100_000);
    let payload_len: usize = args.get("payload", 64);
    let qos: u8 = args.get("qos", 0);
    let topic = args.string("topic", "bench/topic");
    let addr = format!("{host}:{port}");

    if qos != 0 {
        eprintln!("only qos 0 is supported by this generator");
        std::process::exit(2);
    }

    let per_publisher = total_messages.div_ceil(publishers);
    let total_messages = per_publisher * publishers;
    let subscribers_ready = Arc::new(Barrier::new(subscribers + 1));
    let start = Arc::new(Barrier::new(publishers + subscribers + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let delivered = Arc::new(AtomicU64::new(0));
    let subscribed = Arc::new(AtomicU64::new(0));
    let startup_failed = Arc::new(AtomicBool::new(false));

    let payload = Arc::new(vec![b'x'; payload_len]);
    let mut handles = Vec::new();

    for i in 0..subscribers {
        let addr = addr.clone();
        let topic = topic.clone();
        let ready = Arc::clone(&subscribers_ready);
        let start = Arc::clone(&start);
        let stop = Arc::clone(&stop);
        let delivered = Arc::clone(&delivered);
        let subscribed = Arc::clone(&subscribed);
        let startup_failed = Arc::clone(&startup_failed);
        handles.push(thread::spawn(move || {
            let client_id = format!("sub-{}-{i}", std::process::id());
            let stream = match (|| {
                let mut stream = open_connection(&addr)?;
                handshake(&mut stream, &client_id)?;
                subscribe(&mut stream, &topic)?;
                Ok::<TcpStream, std::io::Error>(stream)
            })() {
                Ok(stream) => stream,
                Err(e) => {
                    // Report the failure and arrive at both barriers so no
                    // thread (or the coordinator) waits forever.
                    eprintln!("subscriber {i} startup failed: {e}");
                    startup_failed.store(true, Ordering::SeqCst);
                    subscribed.fetch_add(1, Ordering::SeqCst);
                    ready.wait();
                    start.wait();
                    return (Duration::ZERO, 0usize);
                }
            };
            subscribed.fetch_add(1, Ordering::SeqCst);
            ready.wait();
            start.wait();
            if startup_failed.load(Ordering::SeqCst) {
                return (Duration::ZERO, 0usize);
            }

            let mut reader = BufReader::with_capacity(1 << 16, stream);
            let mut scratch = [0u8; 4096];
            while !stop.load(Ordering::Relaxed) {
                match read_header(&mut reader) {
                    Ok((3, len)) => {
                        // Only count complete deliveries: a broker that
                        // closes mid-body must not inflate the rate.
                        if discard_body(&mut reader, len, &mut scratch).is_err() {
                            break;
                        }
                        delivered.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok((_, len)) => {
                        if discard_body(&mut reader, len, &mut scratch).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            (Duration::ZERO, 0usize)
        }));
    }

    while subscribed.load(Ordering::Relaxed) < subscribers as u64 {
        thread::sleep(Duration::from_millis(2));
    }
    subscribers_ready.wait();

    for i in 0..publishers {
        let addr = addr.clone();
        let topic = topic.clone();
        let payload = Arc::clone(&payload);
        let start = Arc::clone(&start);
        let startup_failed = Arc::clone(&startup_failed);
        handles.push(thread::spawn(move || {
            let client_id = format!("pub-{}-{i}", std::process::id());
            let mut stream = match (|| {
                let mut stream = open_connection(&addr)?;
                handshake(&mut stream, &client_id)?;
                Ok::<TcpStream, std::io::Error>(stream)
            })() {
                Ok(stream) => stream,
                Err(e) => {
                    eprintln!("publisher {i} startup failed: {e}");
                    startup_failed.store(true, Ordering::SeqCst);
                    // Arrive at the start barrier so the coordinator and
                    // the other workers are released, then bail out.
                    start.wait();
                    return (Duration::ZERO, 0usize);
                }
            };

            // Pre-build one message and repeat it; a real client would rebuild
            // the payload per message, which only makes the generator slower.
            let message = publish_packet(&topic, &payload, qos, 1, false);
            let mut batch = Vec::with_capacity(message.len() * 64);
            for _ in 0..64 {
                batch.extend_from_slice(&message);
            }
            let full_batches = per_publisher / 64;
            let remainder = per_publisher % 64;

            start.wait();
            if startup_failed.load(Ordering::SeqCst) {
                return (Duration::ZERO, 0usize);
            }
            let began = Instant::now();
            for _ in 0..full_batches {
                stream.write_all(&batch).expect("publish batch");
            }
            for _ in 0..remainder {
                stream.write_all(&message).expect("publish");
            }
            stream.flush().ok();
            (began.elapsed(), per_publisher)
        }));
    }

    start.wait();
    if startup_failed.load(Ordering::SeqCst) {
        eprintln!("loadgen startup failed; aborting throughput run");
        std::process::exit(1);
    }
    let began = Instant::now();

    let mut publish_elapsed = Duration::ZERO;
    let mut published = 0usize;
    let mut subscriber_handles = Vec::new();
    for (index, handle) in handles.into_iter().enumerate() {
        if index < subscribers {
            subscriber_handles.push(handle);
        } else {
            let (elapsed, count) = handle.join().expect("publisher panicked");
            publish_elapsed = publish_elapsed.max(elapsed);
            published += count;
        }
    }

    // Wait until every subscriber has seen every message, so the delivery
    // rate includes broker fan-out and socket write cost.
    let expected_deliveries = (total_messages * subscribers) as u64;
    let delivery_deadline = Instant::now() + Duration::from_secs(30);
    while delivered.load(Ordering::Relaxed) < expected_deliveries
        && Instant::now() < delivery_deadline
    {
        thread::sleep(Duration::from_millis(1));
    }
    let delivery_elapsed = began.elapsed();
    stop.store(true, Ordering::Relaxed);
    // Subscribers may be parked in a read; the process exit below closes
    // their sockets, so there is no need to join them here.
    drop(subscriber_handles);

    let publish_rate = published as f64 / publish_elapsed.as_secs_f64().max(1e-9);
    let delivery_rate =
        delivered.load(Ordering::Relaxed) as f64 / delivery_elapsed.as_secs_f64().max(1e-9);

    println!(
        "RESULT publishers={} subscribers={} qos={} payload={} published={} delivered={} publish_seconds={:.6} publish_msg_per_sec={:.0} delivery_msg_per_sec={:.0}",
        publishers,
        subscribers,
        qos,
        payload_len,
        published,
        delivered.load(Ordering::Relaxed),
        publish_elapsed.as_secs_f64(),
        publish_rate,
        delivery_rate
    );
}

fn run_connections(args: &Args) {
    let host = args.string("host", "127.0.0.1");
    let port: u16 = args.get("port", 5100);
    let count: usize = args.get("count", 1_000);
    let threads: usize = args.get("threads", 32);
    let addr = format!("{host}:{port}");

    let start = Arc::new(Barrier::new(threads + 1));
    let opened = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();

    for t in 0..threads {
        let addr = addr.clone();
        let start = Arc::clone(&start);
        let opened = Arc::clone(&opened);
        handles.push(thread::spawn(move || {
            start.wait();
            for i in (t..count).step_by(threads) {
                let client_id = format!("conn-{}-{i}", std::process::id());
                if let Ok(mut stream) = open_connection(&addr)
                    && handshake(&mut stream, &client_id).is_ok()
                {
                    opened.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    start.wait();
    let began = Instant::now();
    for handle in handles {
        handle.join().expect("connection worker panicked");
    }
    let elapsed = began.elapsed();
    let opened = opened.load(Ordering::Relaxed);
    println!(
        "RESULT connections={} opened={} seconds={:.6} conn_per_sec={:.0}",
        count,
        opened,
        elapsed.as_secs_f64(),
        opened as f64 / elapsed.as_secs_f64().max(1e-9)
    );
}

fn run_idle(args: &Args) {
    let host = args.string("host", "127.0.0.1");
    let port: u16 = args.get("port", 5100);
    let count: usize = args.get("count", 1_000);
    let subscribe_topic = args.values.get("subscribe").cloned();
    let pid: Option<u32> = args.values.get("pid").and_then(|p| p.parse().ok());
    let hold: u64 = args.get("hold-seconds", 3);
    let addr = format!("{host}:{port}");

    let baseline = pid.and_then(rss_kib);
    let mut streams = Vec::with_capacity(count);
    for i in 0..count {
        let client_id = format!("idle-{}-{i}", std::process::id());
        let mut stream = exit_on_error(open_connection(&addr), "connect idle client");
        // Keepalive 0 disables MQTT keepalive expiry: the clients send no
        // further packets, so a finite keepalive would let the broker drop
        // them part-way through a long hold and corrupt the RSS sample.
        exit_on_error(
            handshake_with_keepalive(&mut stream, &client_id, 0),
            "idle handshake",
        );
        if let Some(topic) = &subscribe_topic {
            exit_on_error(subscribe(&mut stream, topic), "idle subscribe");
        }
        streams.push(stream);
    }

    // Signal that every requested client is connected, so an external
    // sampler (benchmark/compare.sh) can take its RSS sample while the
    // full population is held open, however long setup took.
    if let Some(ready_file) = args.values.get("ready-file") {
        exit_on_error(
            std::fs::write(ready_file, "ready\n"),
            "write idle ready file",
        );
    }

    // Let the broker settle before sampling.
    thread::sleep(Duration::from_secs(hold));
    let after = pid.and_then(rss_kib);
    let per_conn_kib = match (baseline, after) {
        (Some(before), Some(after)) => Some((after.saturating_sub(before)) as f64 / count as f64),
        _ => None,
    };

    println!(
        "RESULT connections={} subscribed={} rss_baseline_kib={} rss_after_kib={} rss_per_connection_kib={:.2}",
        count,
        subscribe_topic.is_some(),
        baseline
            .map(|v| v.to_string())
            .unwrap_or_else(|| "n/a".into()),
        after.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
        per_conn_kib.unwrap_or(f64::NAN)
    );

    drop(streams);
}
