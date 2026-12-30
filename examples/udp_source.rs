//! A pipeline fed by a UDP socket: receive -> power -> report.
//!
//!     cargo run --release --example udp_source                         # sends to itself for 3 s
//!     cargo run --release --example udp_source -- listen 0.0.0.0:9000  # wait for a sender
//!     cargo run --release --example udp_source -- send 127.0.0.1:9000  # be that sender
//!
//! Each datagram is a little-endian u64 sequence number followed by f32 samples. The C++ library
//! has the same example with the same format, so the two can talk to each other.
//!
//! What matters when a pipeline reads from a socket:
//! - The source blocks in `recv`, with a timeout, so that stopping and editing keep working while
//!   no data arrives.
//! - Many datagrams go into one block. Datagrams are small, and per-block costs add up.
//! - UDP drops data when nobody reads the socket. The source therefore does nothing but receive,
//!   and a queue behind it absorbs hiccups of the slower stages.

use std::io::ErrorKind;
use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use datastream_rs::{map, Block, Flow, Output, Pipeline, Queue, Result, Source, Stage};
use socket2::{Domain, Socket, Type};

const SAMPLES: usize = 256;
const DATAGRAM: usize = 8 + SAMPLES * 4;
/// Datagrams per block.
const BATCH: usize = 32;
/// A block that is not full by then is sent anyway. Also how long stops and edits may have to wait.
const TIMEOUT: Duration = Duration::from_millis(50);

/// The samples of up to `BATCH` datagrams.
struct Samples {
    samples: Vec<f32>,
    /// Datagrams that have not arrived so far, judging by the sequence numbers.
    lost: u64,
}

struct UdpSource {
    socket: UdpSocket,
    /// The sequence number that should come next.
    next: Option<u64>,
    lost: u64,
}

impl UdpSource {
    fn bind(address: SocketAddr) -> Result<Self> {
        let socket = Socket::new(Domain::for_address(address), Type::DGRAM, None)?;
        // Room for bursts. The system may grant less (sysctl net.core.rmem_max on Linux).
        socket.set_recv_buffer_size(8 << 20)?;
        socket.bind(&address.into())?;
        socket.set_read_timeout(Some(TIMEOUT))?;
        Ok(Self {
            socket: socket.into(),
            next: None,
            lost: 0,
        })
    }

    /// Looks for gaps in the sequence numbers.
    fn count(&mut self, seq: u64) {
        let next = self.next.unwrap_or(seq);
        if seq >= next {
            self.lost += seq - next;
            self.next = Some(seq + 1);
        } else if next - seq < 1000 {
            self.lost = self.lost.saturating_sub(1); // Late, so it was not lost after all.
        } else {
            self.next = Some(seq + 1); // The sender has started again.
        }
    }
}

impl Source for UdpSource {
    type Out = Samples;

    fn produce(&mut self, out: &mut Output<Samples>) -> Result<Flow> {
        let mut block = Samples {
            samples: Vec::with_capacity(BATCH * SAMPLES),
            lost: 0,
        };
        let mut datagram = [0; DATAGRAM + 1]; // One more, to notice longer ones.
        let start = Instant::now();
        while block.samples.len() < BATCH * SAMPLES && start.elapsed() < TIMEOUT {
            let size = match self.socket.recv(&mut datagram) {
                Ok(size) => size,
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            };
            let (seq, samples) = datagram[..DATAGRAM].split_at(8);
            if size != DATAGRAM {
                continue; // Not one of ours.
            }
            self.count(u64::from_le_bytes(seq.try_into()?));
            let samples = samples.chunks_exact(4);
            let samples = samples.map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]));
            block.samples.extend(samples);
        }
        if !block.samples.is_empty() {
            block.lost = self.lost;
            out.push(block);
        }
        Ok(Flow::Continue)
    }
}

struct Power {
    samples: usize,
    lost: u64,
    mean_square: f64,
}

/// Prints a line per second and keeps the totals.
struct Report {
    since: Instant,
    samples: usize,
    total_samples: usize,
    lost: u64,
}

impl Stage for Report {
    type In = Power;
    type Out = ();

    fn process(&mut self, block: Block<Power>, _: &mut Output<()>) -> Result {
        self.samples += block.samples;
        self.total_samples += block.samples;
        self.lost = block.lost;
        let elapsed = self.since.elapsed().as_secs_f64();
        if elapsed >= 1.0 {
            println!(
                "{:7.2} Msamples/s  {:6.2} Gbit/s  power {:.3}  lost {}",
                self.samples as f64 / elapsed / 1e6,
                self.samples as f64 * 32.0 / elapsed / 1e9,
                block.mean_square,
                self.lost,
            );
            self.samples = 0;
            self.since = Instant::now();
        }
        Ok(())
    }
}

/// Sends a sine wave until `end`, `rate` datagrams per second.
fn send(to: SocketAddr, rate: f64, end: Instant) -> Result<u64> {
    let socket = UdpSocket::bind(if to.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" })?;
    socket.connect(to)?;
    let start = Instant::now();
    let mut datagram = [0; DATAGRAM];
    for (i, sample) in datagram[8..].chunks_exact_mut(4).enumerate() {
        let phase = i as f32 / SAMPLES as f32 * std::f32::consts::TAU;
        sample.copy_from_slice(&phase.sin().to_le_bytes());
    }
    for seq in 0u64.. {
        let due = start + Duration::from_secs_f64(seq as f64 / rate);
        let now = Instant::now();
        if now >= end {
            return Ok(seq);
        }
        if due > now {
            std::thread::sleep(due - now);
        }
        datagram[..8].copy_from_slice(&seq.to_le_bytes());
        match socket.send(&datagram) {
            // `ConnectionRefused` reports that nobody listened to an earlier datagram.
            Err(e) if e.kind() != ErrorKind::ConnectionRefused => return Err(e.into()),
            _ => {}
        }
    }
    unreachable!("u64 sequence numbers do not run out")
}

fn parse(address: &str) -> Result<SocketAddr> {
    let invalid = |_| format!("'{address}' is not an address like 127.0.0.1:9000").into();
    address.parse().map_err(invalid)
}

fn main() -> Result {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let forever = Instant::now() + Duration::from_secs(365 * 24 * 3600);
    let (address, demo) = match args[..] {
        [] => ("127.0.0.1:0".parse()?, true),
        ["listen", address] => (parse(address)?, false),
        ["send", address] => return send(parse(address)?, 50_000.0, forever).map(drop),
        _ => return Err("usage: udp_source [listen <address> | send <address>]".into()),
    };

    let source = UdpSource::bind(address)?;
    let address = source.socket.local_addr()?;
    println!("listening on {address}");

    let pipeline = Pipeline::new();
    let udp = pipeline.source("udp", source);
    let power = pipeline.stage(
        "power",
        map(|block: Block<Samples>| {
            let sum: f64 = block.samples.iter().map(|&x| f64::from(x * x)).sum();
            Power {
                samples: block.samples.len(),
                lost: block.lost,
                mean_square: sum / block.samples.len() as f64,
            }
        }),
    );
    let report = pipeline.inline_stage(
        "report",
        Report {
            since: Instant::now(),
            samples: 0,
            total_samples: 0,
            lost: 0,
        },
    );
    pipeline.connect_with(&udp, &power, Queue::blocking(256))?;
    pipeline.connect(&power, &report)?;
    pipeline.start();

    if demo {
        let end = Instant::now() + Duration::from_secs(3);
        let sent = send(address, 50_000.0, end)?;
        std::thread::sleep(Duration::from_millis(200)); // let the last datagrams arrive
        pipeline.stop();
        pipeline.wait()?;
        let (samples, lost) = pipeline.with(&report, |r| (r.total_samples, r.lost))?;
        println!(
            "sent {sent} datagrams, received {}, lost {lost}",
            samples / SAMPLES
        );
        if samples == 0 {
            return Err("nothing arrived".into());
        }
    } else {
        println!("press Enter to stop");
        std::io::stdin().read_line(&mut String::new())?;
        pipeline.stop();
        pipeline.wait()?;
    }
    Ok(())
}
