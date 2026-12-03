use std::env;
use std::fs;
use std::io;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use fusedb::VDisk;

const MIB: u64 = 1024 * 1024;
const USAGE: &str = "usage: vdisk_bench <small|large> [records] [segment_mib] [batch_records]";
const LATENCY_BUCKET_US: u128 = 10;
const LATENCY_BUCKETS: usize = 100_001;

struct Config {
    records: u64,
    blob_bytes: usize,
    segment_bytes: u64,
    batch_records: usize,
}

impl Config {
    fn parse(args: &[String]) -> io::Result<Self> {
        let (blob_bytes, default_records, default_segment_mib) = match args {
            [profile, ..] if profile == "small" => (4096, 4096, 4),
            [profile, ..] if profile == "large" => (1024 * 1024, 64, 8),
            _ => return Err(invalid(USAGE)),
        };
        if args.len() > 4 {
            return Err(invalid(USAGE));
        }
        let positive = |index, default| match args.get(index).map(String::as_str) {
            None => Ok(default),
            Some(value) => value
                .parse::<u64>()
                .ok()
                .filter(|&number| number > 0)
                .ok_or_else(|| invalid("numeric arguments must be positive integers")),
        };
        let records = positive(1, default_records)?;
        let segment_bytes = positive(2, default_segment_mib)?
            .checked_mul(MIB)
            .ok_or_else(|| invalid("segment_mib is too large"))?;
        if segment_bytes <= blob_bytes as u64 {
            return Err(invalid("segment must fit a blob and its record header"));
        }
        let batch_records = positive(3, 1)?.min(records);
        if batch_records > 128 * MIB / blob_bytes as u64 {
            return Err(invalid("batch payload must fit in 128 MiB"));
        }
        Ok(Self {
            records,
            blob_bytes,
            segment_bytes,
            batch_records: batch_records as usize,
        })
    }

    fn open(&self, dir: &Path) -> io::Result<VDisk> {
        VDisk::open_with_segment_size(dir, self.segment_bytes)
    }
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.as_slice() == ["--help"] {
        println!("{USAGE}");
        return Ok(());
    }
    // Each phase runs in a fresh process so VmHWM is per phase.
    if let [flag, phase, dir, config @ ..] = args.as_slice()
        && flag == "--phase"
    {
        let config = Config::parse(config)?;
        let dir = Path::new(dir);
        return match phase.as_str() {
            "write" => write(dir, &config),
            "reopen" => reopen(dir, &config, false),
            "rebuild" => reopen(dir, &config, true),
            _ => Err(invalid("unknown phase")),
        };
    }
    let config = Config::parse(&args)?;
    let temp_root = env::temp_dir().canonicalize()?;
    let dir = tempfile::Builder::new()
        .prefix("fusedb-bench-")
        .tempdir_in(&temp_root)?;
    fs::File::open(
        dir.path()
            .parent()
            .ok_or_else(|| invalid("missing parent directory"))?,
    )?
    .sync_all()?;
    println!(
        "records={} blob_bytes={} segment_mib={} batch_records={} temporary_directory={}",
        config.records,
        config.blob_bytes,
        config.segment_bytes / MIB,
        config.batch_records,
        dir.path().display()
    );
    for phase in ["write", "reopen", "rebuild"] {
        if phase == "rebuild" {
            fs::remove_file(dir.path().join("blobs.redb"))?;
        }
        let status = Command::new(env::current_exe()?)
            .args(["--phase", phase])
            .arg(dir.path())
            .args(&args)
            .status()?;
        if !status.success() {
            return Err(io::Error::other(format!("{phase} failed: {status}")));
        }
    }
    Ok(())
}

fn payload(bytes: usize) -> Vec<u8> {
    let mut state = 0x3ad2_0d15_f475_769b_u64;
    (0..bytes)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn write(dir: &Path, config: &Config) -> io::Result<()> {
    let mut disk = config.open(dir)?;
    let seed = payload(config.blob_bytes);
    let mut buffers = vec![seed; config.batch_records];
    let mut ordinary = Latency::new();
    let mut rotating = Latency::new();
    let start = Instant::now();
    let mut offset = 0;
    while offset < config.records {
        let count = (config.records - offset).min(config.batch_records as u64) as usize;
        for (i, bytes) in buffers[..count].iter_mut().enumerate() {
            bytes[..8].copy_from_slice(&(offset + i as u64).to_le_bytes());
        }
        let before = disk.active_segment_id();
        let elapsed = if config.batch_records == 1 {
            let started = Instant::now();
            disk.put(offset, &buffers[0])?;
            started.elapsed()
        } else {
            let batch: Vec<_> = buffers[..count]
                .iter()
                .enumerate()
                .map(|(i, bytes)| (offset + i as u64, bytes.as_slice()))
                .collect();
            let started = Instant::now();
            disk.put_batch(&batch)?;
            started.elapsed()
        };
        if disk.active_segment_id() == before {
            ordinary.record(elapsed);
        } else {
            rotating.record(elapsed);
        }
        offset += count as u64;
    }
    let elapsed = start.elapsed();
    println!(
        "write: {:.3} ms {:.1} puts/s {:.1} MiB/s peak_rss={}",
        elapsed.as_secs_f64() * 1000.0,
        config.records as f64 / elapsed.as_secs_f64(),
        mib_per_sec(config.records as f64 * config.blob_bytes as f64, elapsed),
        peak_rss()
    );
    if config.batch_records == 1 {
        ordinary.print("ordinary_put");
        rotating.print("rotating_put");
    } else {
        ordinary.print("ordinary_batch");
        rotating.print("rotating_batch");
    }
    Ok(())
}

fn reopen(dir: &Path, config: &Config, rebuild: bool) -> io::Result<()> {
    let started = Instant::now();
    let disk = config.open(dir)?;
    let elapsed = started.elapsed();
    let rss = peak_rss();
    if rebuild {
        let mut scanned = 0;
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|name| name.starts_with("segment-") && name.ends_with(".dat"))
            {
                scanned += entry.metadata()?.len();
            }
        }
        println!(
            "rebuild: {:.3} ms scanned_bytes={scanned} {:.1} MiB/s peak_rss={rss}",
            elapsed.as_secs_f64() * 1000.0,
            mib_per_sec(scanned as f64, elapsed)
        );
    } else {
        println!(
            "reopen: {:.3} ms peak_rss={rss}",
            elapsed.as_secs_f64() * 1000.0
        );
    }

    let mut bytes = payload(config.blob_bytes);
    for id in [0, config.records / 2, config.records - 1] {
        bytes[..8].copy_from_slice(&id.to_le_bytes());
        if disk.get(id)?.as_deref() != Some(bytes.as_slice()) {
            return Err(io::Error::other(format!(
                "incorrect payload after open for ID {id}"
            )));
        }
    }
    if disk.get(config.records)?.is_some() {
        return Err(io::Error::other("unexpected blob after open"));
    }
    Ok(())
}

struct Latency {
    buckets: Vec<u64>,
    count: u64,
    max: Duration,
}

impl Latency {
    fn new() -> Self {
        Self {
            buckets: vec![0; LATENCY_BUCKETS],
            count: 0,
            max: Duration::ZERO,
        }
    }

    fn record(&mut self, elapsed: Duration) {
        let bucket = (elapsed.as_micros() / LATENCY_BUCKET_US).min((LATENCY_BUCKETS - 1) as u128);
        self.buckets[bucket as usize] += 1;
        self.count += 1;
        self.max = self.max.max(elapsed);
    }

    fn percentile(&self, rank: u64) -> String {
        let mut seen = 0;
        for (bucket, count) in self.buckets.iter().enumerate() {
            seen += count;
            if seen >= rank {
                return if bucket == LATENCY_BUCKETS - 1 {
                    ">=1000 ms".into()
                } else {
                    format!(
                        "<={:.2} ms",
                        (bucket + 1) as f64 * LATENCY_BUCKET_US as f64 / 1000.0
                    )
                };
            }
        }
        unreachable!("rank must be within the observation count")
    }

    fn print(&self, label: &str) {
        if self.count == 0 {
            println!("{label}: n=0");
            return;
        }
        let p50 = self.percentile(self.count.div_ceil(2));
        let p99 = self.percentile(self.count - self.count / 100);
        let max = self.max.as_secs_f64() * 1000.0;
        println!(
            "{label}: n={} p50{p50} p99{p99} max={max:.3} ms",
            self.count
        );
    }
}

fn peak_rss() -> String {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find_map(|line| line.strip_prefix("VmHWM:").map(|s| s.trim().to_owned()))
        })
        .unwrap_or_else(|| "unavailable".into())
}

fn mib_per_sec(bytes: f64, elapsed: Duration) -> f64 {
    bytes / MIB as f64 / elapsed.as_secs_f64()
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
