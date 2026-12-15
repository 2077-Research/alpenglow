// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Read a committee once and derive all stake-dependent protocol parameters.
use super::*;

pub(super) struct Committee {
    pub quorum: u64,
    pub fast_quorum: u64,
    pub stakes: Vec<u64>,
    pub bandwidth: Vec<u64>,
    pub delay: Vec<Time>,
    pub geography: Vec<Time>,
    pub bitmap_bytes: Time,
}

fn routes(path: &Path) -> Result<Vec<Time>> {
    let raw = fs::read(path)?;
    let (routes, tail) = raw.as_chunks::<4>();
    if !tail.is_empty() {
        return Err("truncated route matrix".into());
    }
    Ok(routes
        .iter()
        .map(|&bytes| Time::from(u32::from_le_bytes(bytes)) * 1000)
        .collect())
}

pub(super) fn load(n: usize, weights: &Path, matrix: &Path) -> Result<Committee> {
    let stakes: Vec<u64> = fs::read_to_string(weights)?
        .split_whitespace()
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?;
    let total = stakes
        .iter()
        .try_fold(0_u64, |sum, &weight| sum.checked_add(weight))
        .ok_or("total stake exceeds u64")?;
    let delay = routes(matrix)?;
    let geography = routes(&matrix.with_file_name("client.bin"))?;
    if stakes.len() != n
        || stakes.contains(&0)
        || total >= u64::MAX / 5
        || delay.len() != n * n
        || geography.len() != n
    {
        return Err("roster, route or stake mismatch".into());
    }
    let bandwidth = stakes
        .iter()
        .map(|&w| {
            let rate = (10_000_000_000u128 * n as u128 * w as u128 + u128::from(total) / 2)
                / u128::from(total);
            (rate as u64).max(1_000_000_000)
        })
        .collect();
    Ok(Committee {
        quorum: (3 * total).div_ceil(5),
        fast_quorum: (4 * total).div_ceil(5),
        stakes,
        bandwidth,
        delay,
        geography,
        bitmap_bytes: 8 * n.div_ceil(64) as Time,
    })
}
