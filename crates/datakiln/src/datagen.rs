//! Deterministic synthetic data for tests and benchmarks.

use anyhow::{Context, Result};
use std::io::{BufWriter, Write};
use std::path::Path;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, p: f64) -> bool {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64 <= p
    }
}

const COUNTRIES: &[&str] = &["TN", "MA", "DZ", "FR", "SN", "CI", "EG", "DE"];
const STATUSES: &[&str] = &["paid", "paid", "paid", "pending", "refunded"];
const CHANNELS: &[&str] = &["web", "store", "phone", "partner"];

/// Orders: `order_id,customer_id,order_date,amount,country,status,channel`. Dates are
/// `dd/MM/yyyy` text and amounts are text, as in many legacy exports. About `bad_ratio` of
/// the rows carry an invalid date or amount; about 1% repeat an earlier order id (an update).
/// Ids run from `first_id`, so several files with disjoint ranges form one data set.
pub fn orders(out: &Path, rows: u64, bad_ratio: f64, seed: u64, first_id: u64) -> Result<()> {
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let file = std::fs::File::create(out).with_context(|| format!("create {}", out.display()))?;
    let mut w = BufWriter::with_capacity(1 << 20, file);
    let mut rng = Rng(seed.max(1));
    writeln!(w, "order_id,customer_id,order_date,amount,country,status,channel")?;
    for i in 1..=rows {
        let id = first_id - 1 + if i > 100 && rng.chance(0.01) { 1 + rng.below(i - 1) } else { i };
        let customer = 1 + rng.below(1_000_000);
        let (d, m, y) = (1 + rng.below(28), 1 + rng.below(12), 2022 + rng.below(4));
        let cents = rng.below(500_000) + 100;
        let country = COUNTRIES[rng.below(COUNTRIES.len() as u64) as usize];
        let status = STATUSES[rng.below(STATUSES.len() as u64) as usize];
        let channel = CHANNELS[rng.below(CHANNELS.len() as u64) as usize];
        if rng.chance(bad_ratio) {
            if rng.below(2) == 0 {
                writeln!(
                    w,
                    "{id},{customer},31/02/{y},{}.{:02},{country},{status},{channel}",
                    cents / 100,
                    cents % 100
                )?;
            } else {
                writeln!(w, "{id},{customer},{d:02}/{m:02}/{y},N/A,{country},{status},{channel}")?;
            }
        } else {
            writeln!(
                w,
                "{id},{customer},{d:02}/{m:02}/{y},{}.{:02},{country},{status},{channel}",
                cents / 100,
                cents % 100
            )?;
        }
    }
    w.flush()?;
    Ok(())
}
