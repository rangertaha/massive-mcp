//! Train models on query results and apply them.

use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Float64Type, TimeUnit, TimestampNanosecondType};
use massive_ml::model::{train, Data, Kind};
pub use massive_ml::model::{Metrics, Spec};
pub use massive_ml::{Model, Store};
use serde::Serialize;

use crate::{Engine, QueryResult};

/// Most rows a model is trained on.
pub const MAX_ROWS: usize = 500_000;
/// Refuse a training run beyond this many steps (minutes of work).
const MAX_WORK: f64 = 1e11;

#[derive(Debug, Clone)]
pub struct TrainRequest {
    pub name: String,
    /// linear, logistic, boost, neural or kmeans.
    pub kind: String,
    /// One SELECT; needs a `date` or timestamp column when `test_share` > 0.
    pub sql: String,
    /// Column to predict (not for kmeans).
    pub target: Option<String>,
    /// Default: every numeric column except the target.
    pub features: Vec<String>,
    /// None: a classifier if the target has only 0 and 1.
    pub classify: Option<bool>,
    /// Share of the period, at its end, kept for testing.
    pub test_share: f64,
    /// Days between training and test rows that are left out. Use at least
    /// the number of days the target looks ahead.
    pub gap_days: usize,
    pub spec: Spec,
    pub replace: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Trained {
    pub file: String,
    /// Rows left out because a value was missing.
    pub rows_incomplete: usize,
    pub notes: Vec<String>,
    #[serde(skip)]
    pub model: std::sync::Arc<Model>,
}

/// Quote a column name for SQL.
fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn is_number(t: &DataType) -> bool {
    t.is_numeric() || *t == DataType::Boolean
}

/// One column as numbers; NULL is NaN.
fn numbers(r: &QueryResult, name: &str) -> Result<Vec<f64>> {
    let i = column(r, name)?;
    let t = r.schema.field(i).data_type();
    ensure!(is_number(t), "column `{name}` is not a number");
    let mut out = Vec::with_capacity(r.rows);
    for b in &r.batches {
        let a = cast(b.column(i), &DataType::Float64)?;
        out.extend(a.as_primitive::<Float64Type>().iter().map(|v| v.unwrap_or(f64::NAN)));
    }
    Ok(out)
}

fn column(r: &QueryResult, name: &str) -> Result<usize> {
    r.schema.index_of(name).map_err(|_| {
        let all: Vec<&str> = r.schema.fields().iter().map(|f| f.name().as_str()).collect();
        anyhow::anyhow!("no column `{name}` in the query; it has {}", all.join(", "))
    })
}

/// Time of every row, in nanoseconds; None without a time column.
fn times(r: &QueryResult) -> Result<Option<Vec<Option<i64>>>> {
    let is_time =
        |t: &DataType| matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..));
    let fields = r.schema.fields();
    let named = |n: &str| fields.iter().position(|f| f.name() == n && is_time(f.data_type()));
    let Some(i) = named("date").or_else(|| fields.iter().position(|f| is_time(f.data_type())))
    else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(r.rows);
    for b in &r.batches {
        let a = cast(b.column(i), &DataType::Timestamp(TimeUnit::Nanosecond, None))?;
        out.extend(a.as_primitive::<TimestampNanosecondType>().iter());
    }
    Ok(Some(out))
}

const DAY: i64 = 86_400_000_000_000;

fn day(t: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(t).format("%Y-%m-%d").to_string()
}

impl Engine {
    /// Models saved next to the lake's local data.
    pub fn models(&self) -> Store {
        self.models.clone()
    }

    /// Train a model on the result of a query and save it. Test rows are the
    /// last days, never a random sample: a model must not learn from the
    /// future.
    pub async fn train(&self, q: &TrainRequest) -> Result<Trained> {
        let kind = Kind::parse(&q.kind)?;
        massive_ml::model::check_name(&q.name)?;
        let store = self.models();
        if store.exists(&q.name) && !q.replace {
            bail!("model `{}` exists; choose another name or replace it", q.name);
        }
        ensure!((0.0..=0.9).contains(&q.test_share), "the test share must be 0 to 0.9");
        let target = match (&q.target, kind) {
            (Some(_), Kind::Kmeans) => bail!("kmeans has no target"),
            (None, k) if k != Kind::Kmeans => {
                bail!("`{}` needs a target: the column to predict", k.name())
            }
            (t, _) => t.clone(),
        };
        let r = self.query(&q.sql, MAX_ROWS).await?;
        ensure!(!r.truncated, "more than {MAX_ROWS} rows; use fewer days or tickers");
        ensure!(r.rows > 0, "the query returned no rows");
        let features = if q.features.is_empty() {
            let f = r.schema.fields().iter().filter(|f| is_number(f.data_type()));
            f.map(|f| f.name().clone()).filter(|n| Some(n) != target.as_ref()).collect()
        } else {
            q.features.clone()
        };
        ensure!(!features.is_empty(), "the query has no numeric feature columns");
        if let Some(t) = &target {
            ensure!(!features.contains(t), "the target `{t}` can't be a feature too");
        }
        let mut notes = vec![];
        let cols: Vec<Vec<f64>> = features.iter().map(|f| numbers(&r, f)).collect::<Result<_>>()?;
        let y = target.as_ref().map(|t| numbers(&r, t)).transpose()?;
        let time = times(&r)?;
        if time.is_none() && q.test_share > 0.0 {
            bail!(
                "the query needs a `date` column to test on the last days (or a test share of 0)"
            );
        }
        let mut rows: Vec<usize> = (0..r.rows)
            .filter(|i| {
                cols.iter().all(|c| c[*i].is_finite())
                    && y.as_ref().is_none_or(|y| y[*i].is_finite())
                    && time.as_ref().is_none_or(|t| t[*i].is_some())
            })
            .collect();
        let rows_incomplete = r.rows - rows.len();
        ensure!(!rows.is_empty(), "every row has a missing value");
        let mut period = None;
        let mut n = rows.len();
        if let Some(t) = &time {
            let at = |i: usize| t[i].expect("checked");
            rows.sort_by_key(|i| at(*i));
            let mut days: Vec<i64> = rows.iter().map(|i| at(*i).div_euclid(DAY)).collect();
            days.dedup();
            let (first, last) = (at(rows[0]), at(rows[rows.len() - 1]));
            period = Some(format!("{} to {}", day(first), day(last)));
            if q.test_share > 0.0 {
                let test = ((days.len() as f64 * q.test_share).round() as usize).max(1);
                let keep = days.len().saturating_sub(test + q.gap_days);
                ensure!(keep > 0, "only {} day(s): too few to train and test", days.len());
                let (end, start) = (days[keep - 1], days[days.len() - test]);
                rows.retain(|i| !(end + 1..start).contains(&at(*i).div_euclid(DAY)));
                n = rows.partition_point(|i| at(*i).div_euclid(DAY) <= end);
                notes.push(format!(
                    "trained to {}, tested from {}",
                    day(end * DAY),
                    day(start * DAY)
                ));
            }
        }
        if rows_incomplete > 0 {
            notes.push(format!("{rows_incomplete} row(s) with missing values left out"));
        }
        let (k, s) = (features.len() as f64, &q.spec);
        let work = n as f64
            * match kind {
                Kind::Boost => k * s.depth as f64 * s.trees as f64,
                Kind::Neural => {
                    let mut size = vec![k];
                    size.extend(s.hidden.iter().map(|h| *h as f64));
                    size.push(1.0);
                    s.epochs as f64 * size.windows(2).map(|w| w[0] * w[1]).sum::<f64>() * 5.0
                }
                Kind::Kmeans => k * s.clusters as f64 * 300.0,
                _ => k * k * 20.0,
            };
        ensure!(work <= MAX_WORK, "too much work; use fewer rows, epochs, trees or neurons");
        let data = Data {
            x: rows.iter().map(|i| cols.iter().map(|c| c[*i]).collect()).collect(),
            y: y.map_or(vec![], |y| rows.iter().map(|i| y[*i]).collect()),
            features,
            target,
            train: n,
        };
        let (name, classify, spec) = (q.name.clone(), q.classify, q.spec.clone());
        let mut m = tokio::task::spawn_blocking(move || train(&name, kind, classify, &data, &spec))
            .await
            .context("training stopped")??;
        m.sql = q.sql.trim().trim_end_matches(';').to_string();
        m.period = period;
        let (metric, better) = if m.classifier { ("auc", 0.5) } else { ("r2", 0.0) };
        if m.test.get(metric).is_some_and(|v| *v <= better) {
            notes.push("no better than guessing on the test days".into());
        }
        let file = store.save(&m, q.replace)?.display().to_string();
        Ok(Trained { file, rows_incomplete, notes, model: m.into() })
    }

    /// SQL that adds a `prediction` column to a query.
    pub fn predict_sql(&self, name: &str, sql: &str) -> Result<String> {
        let m = self.models().load(name)?;
        let f: Vec<String> = m.features.iter().map(|f| ident(f)).collect();
        Ok(format!(
            "SELECT *, predict('{}', [{}]) AS prediction FROM ({}\n) AS q",
            m.name,
            f.join(", "),
            sql.trim().trim_end_matches(';')
        ))
    }
}

/// How many SQL functions there are besides indicators and the built-in ones.
pub fn function_count() -> usize {
    massive_ml::sql::catalog().len()
}

/// Functions whose name, group or description has one of the words, best
/// matches first; the whole list without words.
pub fn find_functions(search: &str) -> String {
    let words: Vec<String> = search
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 1)
        .map(String::from)
        .collect();
    if words.is_empty() {
        return functions_markdown();
    }
    let mut found: Vec<(usize, String)> = massive_ml::sql::catalog()
        .into_iter()
        .filter_map(|(group, sig, doc)| {
            let text = format!("{group} {sig} {doc}").to_lowercase();
            let n = words.iter().filter(|w| text.contains(*w)).count();
            (n > 0).then(|| (n, format!("- `{sig}` ({group}): {doc}\n")))
        })
        .collect();
    if found.is_empty() {
        let mut groups: Vec<&str> = massive_ml::sql::catalog().iter().map(|f| f.0).collect();
        groups.dedup();
        return format!("No function about `{search}`. Groups: {}.", groups.join(", "));
    }
    found.sort_by_key(|f| std::cmp::Reverse(f.0));
    let lines: String = found.into_iter().map(|f| f.1).collect();
    format!("{lines}\nx[] is a vector such as [1, 2]; a[][] is a list of rows. name=value is optional.\n")
}

/// The extra SQL functions as a Markdown list, by group.
pub fn functions_markdown() -> String {
    let mut out = String::from(
        "# SQL functions for statistics, time series, matrices, 3D, text and machine learning\n\n\
         A vector is a list, `[1, 2, 3]`; a matrix is a list of rows, `[[1, 2], [3, 4]]`. \
         `array_agg([x, y] ORDER BY date)` makes a matrix of query rows. \
         A result that doesn't exist is NULL. `name=value` arguments are optional.\n",
    );
    let mut group = "";
    for (g, signature, doc) in massive_ml::sql::catalog() {
        if g != group {
            group = g;
            out.push_str(&format!("\n## {group}\n"));
        }
        out.push_str(&format!("- `{signature}`: {doc}\n"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lake::Lake;

    async fn engine(dir: &std::path::Path) -> Engine {
        let lake = Lake::new(dir);
        Engine::open(lake, 0, std::time::Duration::from_secs(60)).await.unwrap()
    }

    fn request(sql: &str) -> TrainRequest {
        TrainRequest {
            name: "m".into(),
            kind: "linear".into(),
            sql: sql.into(),
            target: Some("y".into()),
            features: vec![],
            classify: None,
            test_share: 0.2,
            gap_days: 5,
            spec: Spec { lambda: 0.0, ..Spec::default() },
            replace: false,
        }
    }

    const ROWS: &str =
        "SELECT DATE '2026-01-01' + CAST(i AS INT) AS date, CAST(i AS DOUBLE) AS x, \
         CASE WHEN i = 7 THEN NULL ELSE 2.0 * i + 1 END AS y FROM generate_series(0, 99) AS t(i)";

    #[tokio::test]
    async fn trains_on_the_past_and_predicts_in_sql() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path()).await;
        let t = e.train(&request(ROWS)).await.unwrap();
        // 100 days: 20 to test, 5 between, one incomplete
        assert_eq!((t.model.rows_train, t.model.rows_test), (74, 20));
        assert_eq!(t.rows_incomplete, 1);
        assert_eq!(t.model.features, ["x"]);
        assert!(t.model.test["r2"] > 0.999, "{:?}", t.model.test);
        assert!(t.notes[0].contains("trained to 2026-03-16, tested from 2026-03-22"), "{t:?}");
        let sql = e.predict_sql("m", "SELECT 10.0 AS x;").unwrap();
        let r = e.query(&sql, 10).await.unwrap();
        assert!((numbers(&r, "prediction").unwrap()[0] - 21.0).abs() < 1e-6);
        assert!(e.train(&request(ROWS)).await.unwrap_err().to_string().contains("exists"));
    }

    /// Regenerate with `UPDATE_DOCS=1 cargo test -p massive-core function_catalog`.
    /// A clash would silently change the numbers of existing queries.
    #[test]
    fn no_function_hides_an_indicator_or_builtin() {
        use datafusion::execution::FunctionRegistry;
        let ctx = datafusion::prelude::SessionContext::new();
        massive_ta::register_all(&ctx);
        let taken: std::collections::HashSet<String> =
            ctx.udfs().into_iter().chain(ctx.udafs()).chain(ctx.udwfs()).collect();
        assert!(taken.contains("kurtosis") && taken.contains("abs"));
        let clashes: Vec<String> = massive_ml::sql::catalog()
            .iter()
            .map(|f| f.1.split('(').next().unwrap().to_string())
            .filter(|n| taken.contains(n))
            .collect();
        assert!(clashes.is_empty(), "{clashes:?}");
    }

    #[test]
    fn function_catalog_page_is_current() {
        let page = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/book/src/reference/function-catalog.md"
        );
        let now = functions_markdown();
        if std::env::var_os("UPDATE_DOCS").is_some() {
            std::fs::write(page, &now).unwrap();
        }
        let have = std::fs::read_to_string(page).unwrap().replace("\r\n", "\n");
        assert!(
            have == now,
            "out of date: UPDATE_DOCS=1 cargo test -p massive-core function_catalog"
        );
    }

    #[tokio::test]
    async fn mistakes_are_explained() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path()).await;
        let mut cases = vec![];
        let mut add = |f: &dyn Fn(&mut TrainRequest), want: &'static str| {
            let mut r = request(ROWS);
            f(&mut r);
            cases.push((r, want));
        };
        add(&|r| r.target = None, "needs a target");
        add(&|r| r.target = Some("z".into()), "no column `z` in the query; it has date, x, y");
        add(&|r| r.features = vec!["y".into()], "can't be a feature");
        add(&|r| r.sql = "SELECT 1.0 AS x, 2.0 AS y".into(), "needs a `date` column");
        add(&|r| r.gap_days = 90, "too few to train and test");
        add(&|r| r.kind = "svm".into(), "unknown model kind");
        add(&|r| r.name = "../x".into(), "invalid model name");
        for (r, want) in cases {
            let m = format!("{:#}", e.train(&r).await.unwrap_err());
            assert!(m.contains(want), "{want}: {m}");
        }
        assert!(functions_markdown().contains("`eigenvector(a[][], n=1)`"));
        let f = find_functions("t test means");
        assert!(f.lines().next().unwrap().contains("test") && !f.contains("eigen"), "{f}");
        assert!(find_functions("zzz").contains("Groups: descriptive statistics"));
    }
}
