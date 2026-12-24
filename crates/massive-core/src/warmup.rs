//! How much history an indicator needs before a date for its values on that
//! date to be right.
//!
//! Measured, not tabulated: the indicator runs on a synthetic series and on
//! shorter and shorter tails of it, to find the shortest tail that gives the
//! same final values. Recursive averages (RSI, EMA, ATR, ...) need far more
//! than their period; running totals (OBV, A/D, ...) never settle, because
//! they depend on where the series starts.

use massive_ta::builder::{self, Call};

/// Values accurate to rounding (`bars`).
pub const EXACT: f64 = 1e-9;
/// Good enough to compare with a threshold (`screen`).
pub const SCREEN: f64 = 1e-3;

const TAILS: [usize; 19] = [
    16, 24, 32, 48, 64, 96, 128, 192, 256, 384, 512, 768, 1024, 1536, 2048, 3072, 4096, 6144, 8192,
];

/// Bars after which `call` no longer depends on earlier ones, to within
/// `tolerance` (relative), with a margin. `None`: it needs the whole history.
pub fn settled_bars(call: &Call, tolerance: f64) -> Option<usize> {
    let def = call.def();
    let longest = def
        .params
        .iter()
        .enumerate()
        .filter(|(_, (n, _))| builder::is_period_param(n))
        .map(|(k, (_, d))| call.param_value(k).unwrap_or(*d))
        .fold(1.0f64, f64::max);
    if longest > 2000.0 {
        return None;
    }
    let n = 4096.max(longest as usize * 24);
    // a price path with trend, cycles and noise
    let mut seed = 42u64;
    let mut noise = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) as f64 / (1u64 << 31) as f64 - 0.5
    };
    let mut c = vec![0.0; n];
    let (mut o, mut h, mut l, mut v) = (c.clone(), c.clone(), c.clone(), c.clone());
    for i in 0..n {
        let t = i as f64;
        c[i] = 100.0 + t * 0.005 + (t * 0.037).sin() * 8.0 + (t * 0.37).sin() * 2.0 + noise() * 2.0;
        o[i] = c[i] + noise() * 2.0;
        h[i] = c[i].max(o[i]) + noise().abs() * 2.0;
        l[i] = c[i].min(o[i]) - noise().abs() * 2.0;
        v[i] = 1e6 * (1.0 + noise());
    }
    let params: Vec<f64> =
        (0..def.params.len()).map(|k| call.param_value(k).unwrap_or(f64::NAN)).collect();
    let run = |from: usize, to: usize| {
        let inputs: Vec<&[f64]> = def
            .inputs
            .iter()
            .map(|k| match *k {
                "open" | "b" => &o[from..to],
                "high" => &h[from..to],
                "low" => &l[from..to],
                "volume" => &v[from..to],
                _ => &c[from..to],
            })
            .collect();
        def.run(&inputs, &params)
    };
    // compare at several bars, so one coincidence (or one regime of a
    // stateful indicator such as PSAR) doesn't decide
    let ends: Vec<usize> = (0..8).map(|k| n - k * 113).collect();
    let full: Vec<Vec<f64>> = ends
        .iter()
        .map(|e| run(0, *e).iter().map(|out| out.last().copied().unwrap_or(f64::NAN)).collect())
        .collect();
    let same = |a: f64, b: f64| {
        (a.is_nan() && b.is_nan()) || (a - b).abs() <= tolerance * a.abs().max(1.0)
    };
    TAILS
        .iter()
        .filter(|t| **t < n / 2)
        .find(|t| {
            ends.iter().zip(&full).all(|(e, want)| {
                run(e - **t, *e)
                    .iter()
                    .zip(want)
                    .all(|(out, w)| same(out.last().copied().unwrap_or(f64::NAN), *w))
            })
        })
        .map(|t| t + t / 4)
}

/// Calendar days that hold `bars` bars of `table`; `None` if its bar size
/// isn't known. Minute tables: at least 60 bars per trading day.
pub fn calendar_days(table: &str, bars: usize) -> Option<u64> {
    let sessions = if table.contains("minute") {
        bars.div_ceil(60)
    } else if table.contains("day") || table.contains("session") {
        bars
    } else {
        return None;
    };
    // about 1.5 calendar days per trading day, plus holidays
    Some((sessions as f64 * 1.5) as u64 + 10)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measures_how_long_indicators_take_to_settle() {
        let bars = |s: &str| settled_bars(&builder::parse(s).unwrap(), EXACT);
        // a moving window needs just its period
        assert!((20..=40).contains(&bars("sma(close, 20)").unwrap()));
        // Wilder smoothing: (13/14)^n reaches 1e-9 after about 280 bars
        assert!((280..=700).contains(&bars("rsi(close, 14)").unwrap()));
        assert!(bars("ema(close, 200)").unwrap() > 2000);
        // running totals need everything
        for s in ["obv(close, volume)", "ad(high, low, close, volume)", "ema(close, 5000)"] {
            assert_eq!(bars(s), None, "{s}");
        }
        assert!(settled_bars(&builder::parse("rsi(close, 14)").unwrap(), SCREEN).unwrap() < 200);
    }

    /// Every indicator: a tail of the measured length gives the full-history
    /// value on data other than the probe's.
    #[test]
    fn the_measured_history_is_enough_for_every_indicator() {
        let n = 12_000;
        let mut seed = 7u64;
        let mut noise = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as f64 / (1u64 << 31) as f64 - 0.5
        };
        let mut c = vec![50.0; n];
        for i in 1..n {
            c[i] = (c[i - 1] * (1.0 + noise() * 0.03)).max(1.0); // random walk
        }
        let o: Vec<f64> = c.iter().map(|x| x * (1.0 + noise() * 0.01)).collect();
        let h: Vec<f64> = c.iter().zip(&o).map(|(a, b)| a.max(*b) * 1.004).collect();
        let l: Vec<f64> = c.iter().zip(&o).map(|(a, b)| a.min(*b) * 0.996).collect();
        let v: Vec<f64> = (0..n).map(|_| 1e6 * (1.0 + noise())).collect();
        let (mut bad, mut bounded) = (vec![], 0);
        for def in massive_ta::registry() {
            let args: Vec<&str> = def
                .inputs
                .iter()
                .map(|k| match *k {
                    "open" | "high" | "low" | "close" | "volume" => *k,
                    "b" => "open",
                    _ => "close",
                })
                .collect();
            let text = format!("{}({})", def.name, args.join(", "));
            let Some(bars) = settled_bars(&builder::parse(&text).unwrap(), EXACT) else { continue };
            bounded += 1;
            let run = |from: usize| {
                let inputs: Vec<&[f64]> = args
                    .iter()
                    .map(|k| match *k {
                        "open" => &o[from..],
                        "high" => &h[from..],
                        "low" => &l[from..],
                        "volume" => &v[from..],
                        _ => &c[from..],
                    })
                    .collect();
                def.run(&inputs, &[])
            };
            for (a, b) in run(0).iter().zip(run(n - bars)) {
                let (a, b) = (a[n - 1], b[b.len() - 1]);
                if !((a.is_nan() && b.is_nan()) || (a - b).abs() <= 1e-6 * a.abs().max(1.0)) {
                    bad.push(format!("{text}: {bars} bars give {b}, full history {a}"));
                }
            }
        }
        assert!(bad.is_empty(), "{}", bad.join("\n"));
        assert!(bounded > 200, "only {bounded} indicators are bounded");
    }
}
