//! Forgiving input shared by the CLI and the MCP tools: dates and tickers as
//! people and agents write them.

use chrono::{Days, Months, NaiveDate};

pub const DATE_FORMS: &str = "YYYY-MM-DD, today, yesterday, or an age like 30d, 6m, 1y";

/// Parse a date (see [`DATE_FORMS`]) relative to `today`.
pub fn date(s: &str, today: NaiveDate) -> Result<NaiveDate, String> {
    let t = s.trim().to_ascii_lowercase();
    let bad = || format!("use {DATE_FORMS}");
    match t.as_str() {
        "today" | "now" | "latest" => return Ok(today),
        "yesterday" => return today.pred_opt().ok_or_else(bad),
        _ => {}
    }
    // also the date of a timestamp: 2025-01-31T00:00:00Z
    let day = t.split(['t', ' ']).next().unwrap_or(&t);
    for f in ["%Y-%m-%d", "%Y/%m/%d", "%Y%m%d"] {
        if let Ok(d) = NaiveDate::parse_from_str(day, f) {
            return Ok(d);
        }
    }
    let age = t.trim_start_matches('-').trim_end_matches("ago").trim();
    let split = age.find(|c: char| !c.is_ascii_digit()).ok_or_else(bad)?;
    let n: u32 = age[..split].parse().map_err(|_| bad())?;
    let back = match age[split..].trim() {
        "d" | "day" | "days" => today.checked_sub_days(Days::new(n.into())),
        "w" | "week" | "weeks" => today.checked_sub_days(Days::new(u64::from(n) * 7)),
        "m" | "mo" | "month" | "months" => today.checked_sub_months(Months::new(n)),
        "y" | "year" | "years" => {
            n.checked_mul(12).and_then(|m| today.checked_sub_months(Months::new(m)))
        }
        _ => None,
    };
    back.ok_or_else(bad)
}

/// Quote currencies, to split an undashed pair (`BTCUSD`).
const QUOTES: &[&str] = &["USDT", "USDC", "USD", "EUR", "GBP", "JPY", "BTC", "ETH", "AUD", "CAD"];

/// The names one ticker may have in `table`, most likely first: the asset
/// prefix is added, pairs get a dash (`BTCUSD` or `btc/usd` -> `X:BTC-USD`;
/// live data written by older versions has none), and lower case is matched
/// both upper-cased and as given, because some real tickers have lower-case
/// letters (`BACpL`).
pub fn candidates(table: &str, ticker: &str) -> Vec<String> {
    let t = ticker.trim().trim_start_matches('$');
    if t.is_empty() {
        return vec![];
    }
    let prefix = [("crypto", "X:"), ("forex", "C:"), ("indices", "I:"), ("options", "O:")]
        .into_iter()
        .find(|(k, _)| table.contains(k))
        .map(|(_, p)| p);
    if let Some(p @ ("X:" | "C:")) = prefix {
        let up = t.to_ascii_uppercase();
        let pair = up.strip_prefix(p).unwrap_or(&up).replace(['/', '_'], "-");
        let bare = pair.replace('-', "");
        let split = pair.find('-').or_else(|| {
            let cut = |q: &&&str| bare.len() > q.len() && bare.ends_with(**q);
            let three = (p == "C:" && bare.len() == 6).then_some(3);
            three.or_else(|| QUOTES.iter().find(cut).map(|q| bare.len() - q.len()))
        });
        return match split {
            Some(i) => vec![format!("{p}{}-{}", &bare[..i], &bare[i..]), format!("{p}{bare}")],
            None => vec![format!("{p}{bare}")],
        };
    }
    let full = match prefix {
        Some(p) if !t.contains(':') => format!("{p}{t}"),
        _ => t.to_string(),
    };
    let upper = full.to_ascii_uppercase();
    if upper == full {
        vec![full]
    } else {
        vec![upper, full]
    }
}

/// Split lists such as `AAPL,MSFT` into single tickers.
pub fn split_tickers(given: &[String]) -> Vec<&str> {
    let parts = given.iter().flat_map(|s| s.split([',', ';', ' ', '\n', '\t']));
    parts.filter(|t| !t.is_empty()).collect()
}

/// All [`candidates`] of the given tickers, for an `IN (...)` filter.
pub fn tickers(table: &str, given: &[String]) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    for t in split_tickers(given).into_iter().flat_map(|t| candidates(table, t)) {
        if !out.contains(&t) {
            out.push(t);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_as_people_write_them() {
        let d = |y, m, d| NaiveDate::from_ymd_opt(y, m, d).unwrap();
        let today = d(2026, 12, 24);
        for (s, want) in [
            ("2025-01-31", d(2025, 1, 31)),
            (" 2025/01/31 ", d(2025, 1, 31)),
            ("20250131", d(2025, 1, 31)),
            ("2025-01-31T09:30:00Z", d(2025, 1, 31)),
            ("today", today),
            ("Yesterday", d(2026, 12, 23)),
            ("30d", d(2026, 11, 24)),
            ("-2w", d(2026, 12, 10)),
            ("6 months ago", d(2026, 6, 24)),
            ("1y", d(2025, 12, 24)),
        ] {
            assert_eq!(date(s, today), Ok(want), "{s}");
        }
        for s in ["", "soon", "12", "2025-13-01", "5x", "99999999999d", "4294967295y", "é"] {
            assert!(date(s, today).is_err(), "{s}");
        }
    }

    #[test]
    fn tickers_match_how_the_table_stores_them() {
        let t = |table: &str, s: &[&str]| {
            tickers(table, &s.iter().map(|s| s.to_string()).collect::<Vec<_>>())
        };
        assert_eq!(t("stocks_day", &["AAPL, msft", "$TSLA"]), ["AAPL", "MSFT", "msft", "TSLA"]);
        assert_eq!(t("stocks_day", &["BACpL"]), ["BACPL", "BACpL"]);
        assert_eq!(
            t("crypto_day", &["BTC-USD", "X:ETHUSD"]),
            ["X:BTC-USD", "X:BTCUSD", "X:ETH-USD", "X:ETHUSD"]
        );
        assert_eq!(t("crypto_day", &["btcusdt"]), ["X:BTC-USDT", "X:BTCUSDT"]);
        assert_eq!(t("crypto_day", &["X:"]), ["X:"]);
        for s in ["EUR/USD", "eurusd", "C:EUR-USD", "EUR_USD"] {
            assert_eq!(t("forex_minute", &[s]), ["C:EUR-USD", "C:EURUSD"], "{s}");
        }
        assert_eq!(t("us_indices_values", &["SPX"]), ["I:SPX"]);
        assert!(t("stocks_day", &[" ", ","]).is_empty());
    }
}
