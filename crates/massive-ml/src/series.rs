//! Descriptive statistics, and time-series functions known from InfluxDB.
//!
//! Aggregates (`skewness(x)`, `integral(x, time)`) read a whole group. Window
//! functions (`derivative(x, time) OVER (PARTITION BY ticker ORDER BY time)`)
//! give a value per row. Missing values, NaN and infinity count as missing.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Fields, Float64Type, Int64Type, TimeUnit, TimestampNanosecondType,
};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::function::{
    AccumulatorArgs, PartitionEvaluatorArgs, StateFieldsArgs, WindowUDFFieldArgs,
};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, PartitionEvaluator, Signature, Volatility,
    WindowUDF, WindowUDFImpl,
};
use datafusion::prelude::SessionContext;

use crate::nn::mean;

const NS: f64 = 1e9;

fn time_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, None)
}

fn is_time(t: &DataType) -> bool {
    matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) || t.is_null()
}

fn is_number(t: &DataType) -> bool {
    t.is_numeric() || t.is_null() || *t == DataType::Boolean
}

fn read_values(a: &ArrayRef) -> Vec<Option<f64>> {
    a.as_primitive::<Float64Type>().iter().map(|v| v.filter(|v| v.is_finite())).collect()
}

fn read_times(a: &ArrayRef) -> Vec<Option<i64>> {
    a.as_primitive::<TimestampNanosecondType>().iter().collect()
}

// ---- aggregates ----

/// What an aggregate has seen.
#[derive(Debug, Default)]
pub struct Sample {
    x: Vec<f64>,
    /// Same length as `x` for functions with a time, else empty.
    t: Vec<i64>,
    missing: u64,
    /// The numeric parameter, or its default.
    p: f64,
}

#[derive(Debug, Clone, PartialEq)]
enum Out {
    Num(f64),
    /// (value, time)
    Point(f64, i64),
    Row(Vec<f64>),
}

/// An aggregate function.
#[derive(Clone, Copy)]
pub struct Aggregate {
    pub name: &'static str,
    pub group: &'static str,
    time: bool,
    /// Name and default of an optional parameter.
    param: Option<(&'static str, f64)>,
    pub doc: &'static str,
    run: fn(&Sample) -> Option<Out>,
}

/// Fields of `describe`.
const DESCRIBE: &[&str] = &[
    "count", "missing", "distinct", "zeros", "mean", "stddev", "min", "p01", "p25", "median",
    "p75", "p99", "max", "skewness", "kurtosis", "outliers",
];

fn point_type() -> DataType {
    DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Float64, true),
        Field::new("time", time_type(), true),
    ]))
}

fn describe_type() -> DataType {
    let f = DESCRIBE.iter().map(|n| Field::new(*n, DataType::Float64, true));
    DataType::Struct(f.collect::<Vec<_>>().into())
}

impl Aggregate {
    pub fn signature(&self) -> String {
        let time = if self.time { ", time" } else { "" };
        let param = self.param.map_or(String::new(), |(n, d)| format!(", {n}={d}"));
        format!("{}(x{time}{param})", self.name)
    }
    fn returns(&self) -> DataType {
        match self.name {
            "describe" => describe_type(),
            n if n.starts_with("selector_") => point_type(),
            _ => DataType::Float64,
        }
    }
}

fn sorted(x: &[f64]) -> Vec<f64> {
    let mut v = x.to_vec();
    v.sort_by(f64::total_cmp);
    v
}

/// Linear interpolation between neighbours, as in NumPy.
fn quantile(sorted: &[f64], q: f64) -> f64 {
    let i = q * (sorted.len() - 1) as f64;
    let (lo, hi) = (sorted[i.floor() as usize], sorted[i.ceil() as usize]);
    lo + (hi - lo) * (i - i.floor())
}

/// Central moment.
fn moment(x: &[f64], k: i32) -> f64 {
    let m = mean(x);
    x.iter().map(|v| (v - m).powi(k)).sum::<f64>() / x.len() as f64
}

/// All values are the same, up to rounding.
fn constant(x: &[f64]) -> bool {
    let (lo, hi) = bounds(x);
    hi - lo <= 1e-12 * lo.abs().max(hi.abs())
}

fn bounds(x: &[f64]) -> (f64, f64) {
    x.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |m, v| (m.0.min(*v), m.1.max(*v)))
}

/// Sample skewness (as pandas and Excel); None without variance.
fn skewness(x: &[f64]) -> Option<f64> {
    let n = x.len() as f64;
    (x.len() > 2 && !constant(x))
        .then(|| moment(x, 3) / moment(x, 2).powf(1.5) * (n * (n - 1.0)).sqrt() / (n - 2.0))
}

/// Sample excess kurtosis (as pandas and Excel): 0 for a normal distribution.
fn kurtosis(x: &[f64]) -> Option<f64> {
    let n = x.len() as f64;
    (x.len() > 3 && !constant(x)).then(|| {
        let g = moment(x, 4) / moment(x, 2).powi(2) - 3.0;
        (n - 1.0) / ((n - 2.0) * (n - 3.0)) * ((n + 1.0) * g + 6.0)
    })
}

fn stddev(x: &[f64]) -> Option<f64> {
    (x.len() > 1).then(|| (moment(x, 2) * x.len() as f64 / (x.len() - 1) as f64).sqrt())
}

/// Values more than `k` interquartile ranges outside the quartiles.
fn outliers(sorted: &[f64], k: f64) -> f64 {
    let (a, b) = (quantile(sorted, 0.25), quantile(sorted, 0.75));
    let (lo, hi) = (a - k * (b - a), b + k * (b - a));
    sorted.iter().filter(|v| **v < lo || **v > hi).count() as f64
}

/// Sorted values with a share `p` cut off at each end.
fn trimmed(s: &Sample) -> Option<(Vec<f64>, usize)> {
    let v = sorted(&s.x);
    let k = (v.len() as f64 * s.p).floor() as usize;
    (!v.is_empty() && (0.0..0.5).contains(&s.p)).then_some((v, k))
}

/// (time, value) in the order of time.
fn in_time(s: &Sample) -> Vec<(i64, f64)> {
    let mut v: Vec<(i64, f64)> = s.t.iter().copied().zip(s.x.iter().copied()).collect();
    v.sort_by_key(|p| p.0);
    v
}

/// Area under the line through the points, in value x seconds.
fn area(s: &Sample) -> Option<(f64, f64)> {
    let v = in_time(s);
    let (first, last) = (v.first()?.0, v.last()?.0);
    let sum: f64 =
        v.windows(2).map(|w| (w[0].1 + w[1].1) / 2.0 * ((w[1].0 - w[0].0) as f64 / NS)).sum();
    Some((sum, (last - first) as f64 / NS))
}

fn num(x: f64) -> Option<Out> {
    x.is_finite().then_some(Out::Num(x))
}

fn some(s: &Sample) -> Option<&[f64]> {
    (!s.x.is_empty()).then_some(&s.x[..])
}

/// First of the points for which no other is better.
fn select(s: &Sample, better: fn((i64, f64), (i64, f64)) -> bool) -> Option<Out> {
    let v = in_time(s);
    let mut best = *v.first()?;
    v.iter().for_each(|p| {
        if better(*p, best) {
            best = *p;
        }
    });
    Some(Out::Point(best.1, best.0))
}

const D: &str = "descriptive statistics";
const T: &str = "time series (aggregate)";

macro_rules! agg {
    ($g:expr, $n:literal, $t:literal, $p:expr, $d:literal, $r:expr) => {
        Aggregate { name: $n, group: $g, time: $t, param: $p, doc: $d, run: $r }
    };
}

pub const AGGREGATES: &[Aggregate] = &[
    agg!(D, "describe", false, None, "All in one: count, missing, distinct, zeros, mean, stddev, min, p01, p25, median, p75, p99, max, skewness, kurtosis, outliers. One value: describe(x)['median']", |s| {
        let v = sorted(&s.x);
        let n = v.len() as f64;
        let mut r = vec![n, s.missing as f64];
        if v.is_empty() {
            r.extend([0.0, 0.0]);
            r.resize(DESCRIBE.len(), f64::NAN);
            return Some(Out::Row(r));
        }
        let distinct = 1 + v.windows(2).filter(|w| w[0] != w[1]).count();
        let zeros = v.iter().filter(|x| **x == 0.0).count();
        let q = |p| quantile(&v, p);
        r.extend([distinct as f64, zeros as f64, mean(&v), stddev(&v).unwrap_or(f64::NAN)]);
        r.extend([v[0], q(0.01), q(0.25), q(0.5), q(0.75), q(0.99), v[v.len() - 1]]);
        r.extend([skewness(&v).unwrap_or(f64::NAN), kurtosis(&v).unwrap_or(f64::NAN)]);
        r.push(outliers(&v, 1.5));
        Some(Out::Row(r))
    }),
    agg!(D, "skewness", false, None, "Asymmetry: above 0 = long tail of high values", |s| num(skewness(&s.x)?)),
    agg!(D, "excess_kurtosis", false, None, "Excess kurtosis: above 0 = more extreme values than a normal distribution", |s| num(kurtosis(&s.x)?)),
    agg!(D, "jarque_bera", false, None, "Test of a normal distribution: above 6 is unlikely to be normal", |s| {
        let x = some(s)?;
        if constant(x) { return None; }
        let (g, k) = (moment(x, 3) / moment(x, 2).powf(1.5), moment(x, 4) / moment(x, 2).powi(2) - 3.0);
        num(x.len() as f64 / 6.0 * (g * g + k * k / 4.0))
    }),
    agg!(D, "iqr", false, None, "Range of the middle half", |s| { let v = sorted(some(s)?); num(quantile(&v, 0.75) - quantile(&v, 0.25)) }),
    agg!(D, "median_abs_dev", false, None, "Median distance from the median", |s| {
        let m = quantile(&sorted(some(s)?), 0.5);
        num(quantile(&sorted(&s.x.iter().map(|v| (v - m).abs()).collect::<Vec<_>>()), 0.5))
    }),
    agg!(D, "coef_variation", false, None, "Standard deviation / mean", |s| num(stddev(&s.x)? / mean(&s.x).abs())),
    agg!(D, "std_error", false, None, "Standard error of the mean", |s| num(stddev(&s.x)? / (s.x.len() as f64).sqrt())),
    agg!(D, "trimmed_mean", false, Some(("share", 0.1)), "Mean without the lowest and highest share", |s| { let (v, k) = trimmed(s)?; num(mean(&v[k..v.len() - k])) }),
    agg!(D, "winsorized_mean", false, Some(("share", 0.1)), "Mean with the lowest and highest share pulled in", |s| {
        let (v, k) = trimmed(s)?;
        let (lo, hi) = (v[k], v[v.len() - 1 - k]);
        num(mean(&v.iter().map(|x| x.clamp(lo, hi)).collect::<Vec<_>>()))
    }),
    agg!(D, "geometric_mean", false, None, "n-th root of the product; NULL unless all are positive", |s| {
        let x = some(s)?;
        if x.iter().any(|v| *v <= 0.0) { return None; }
        num((x.iter().map(|v| v.ln()).sum::<f64>() / x.len() as f64).exp())
    }),
    agg!(D, "harmonic_mean", false, None, "n / sum(1/x); NULL unless all are positive", |s| {
        let x = some(s)?;
        if x.iter().any(|v| *v <= 0.0) { return None; }
        num(x.len() as f64 / x.iter().map(|v| 1.0 / v).sum::<f64>())
    }),
    agg!(D, "gini", false, None, "Concentration: 0 = all equal, near 1 = one has everything", |s| {
        let v = sorted(some(s)?);
        let (n, t) = (v.len() as f64, v.iter().sum::<f64>());
        if v[0] < 0.0 { return None; }
        num(v.iter().enumerate().map(|(i, x)| (2.0 * (i as f64 + 1.0) - n - 1.0) * x).sum::<f64>() / (n * t))
    }),
    agg!(D, "histogram_entropy", false, Some(("bins", 20.0)), "Entropy of a histogram, 0 (one bin) to 1 (even)", |s| {
        let x = some(s)?;
        let b = s.p.floor();
        if !(2.0..=10_000.0).contains(&b) { return None; }
        if constant(x) { return num(0.0); }
        let (lo, hi) = bounds(x);
        let mut c = vec![0.0; b as usize];
        x.iter().for_each(|v| c[((v - lo) / (hi - lo) * b).min(b - 1.0) as usize] += 1.0);
        let n = x.len() as f64;
        num(-c.iter().filter(|c| **c > 0.0).map(|c| c / n * (c / n).ln()).sum::<f64>() / b.ln())
    }),
    agg!(D, "outlier_count", false, Some(("k", 1.5)), "Values more than k interquartile ranges outside the quartiles", |s| num(outliers(&sorted(some(s)?), s.p))),
    agg!(D, "zero_share", false, None, "Share of values that are 0", |s| { let x = some(s)?; num(x.iter().filter(|v| **v == 0.0).count() as f64 / x.len() as f64) }),
    agg!(D, "missing_share", false, None, "Share of rows that are NULL or NaN", |s| num(s.missing as f64 / (s.missing as f64 + s.x.len() as f64))),
    agg!(D, "is_constant", false, None, "1 if there is no variance, else 0", |s| num(f64::from(constant(some(s)?)))),
    agg!(D, "mode", false, None, "Most frequent value; the smallest if there are several", |s| {
        let v = sorted(some(s)?);
        let mut best = (0, v[0]);
        let mut i = 0;
        while i < v.len() {
            let n = v[i..].partition_point(|x| *x <= v[i]);
            if n > best.0 { best = (n, v[i]); }
            i += n;
        }
        num(best.1)
    }),
    agg!(D, "spread", false, None, "Largest - smallest", |s| { let (lo, hi) = bounds(some(s)?); num(hi - lo) }),
    agg!(T, "integral", true, Some(("unit", 1.0)), "Area under the line, per unit seconds", |s| num(area(s)?.0 / s.p)),
    agg!(T, "time_weighted_avg", true, None, "Average weighted by how long each value lasts", |s| {
        let (a, d) = area(s)?;
        num(if d > 0.0 { a / d } else { mean(&s.x) })
    }),
    agg!(T, "selector_first", true, None, "Earliest point: ['value'] and ['time']", |s| select(s, |a, b| a.0 < b.0)),
    agg!(T, "selector_last", true, None, "Latest point: ['value'] and ['time']", |s| select(s, |a, b| a.0 >= b.0)),
    agg!(T, "selector_min", true, None, "Lowest point: ['value'] and ['time']", |s| select(s, |a, b| a.1 < b.1)),
    agg!(T, "selector_max", true, None, "Highest point: ['value'] and ['time']", |s| select(s, |a, b| a.1 > b.1)),
];

macro_rules! by_name {
    ($t:ty) => {
        impl std::fmt::Debug for $t {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.f.name)
            }
        }
        impl PartialEq for $t {
            fn eq(&self, o: &Self) -> bool {
                self.f.name == o.f.name
            }
        }
        impl Eq for $t {}
        impl Hash for $t {
            fn hash<H: Hasher>(&self, h: &mut H) {
                self.f.name.hash(h);
            }
        }
    };
}

struct AggUdf {
    f: Aggregate,
    signature: Signature,
}
by_name!(AggUdf);

fn list(t: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(t, true)))
}

impl AggregateUDFImpl for AggUdf {
    fn name(&self) -> &str {
        self.f.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.f.returns())
    }
    fn coerce_types(&self, given: &[DataType]) -> Result<Vec<DataType>> {
        let min = 1 + usize::from(self.f.time);
        let max = min + usize::from(self.f.param.is_some());
        let ok = (min..=max).contains(&given.len())
            && given.iter().enumerate().all(|(i, t)| {
                if self.f.time && i == 1 {
                    is_time(t)
                } else {
                    is_number(t)
                }
            });
        if !ok {
            return plan_err!("wrong arguments; use {}", self.f.signature());
        }
        let kind = |i| if self.f.time && i == 1 { time_type() } else { DataType::Float64 };
        Ok((0..given.len()).map(kind).collect())
    }
    fn accumulator(&self, a: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let p = self.f.param.map_or(0.0, |p| p.1);
        let distinct = a.is_distinct;
        if distinct {
            return plan_err!("{} has no DISTINCT", self.f.name);
        }
        Ok(Box::new(Collect { f: self.f, s: Sample { p, ..Sample::default() } }))
    }
    fn state_fields(&self, _: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let f = |n: &str, t| Arc::new(Field::new(n, t, true));
        Ok(vec![
            f("x", list(DataType::Float64)),
            f("t", list(DataType::Int64)),
            f("missing", DataType::Int64),
            f("p", DataType::Float64),
        ])
    }
}

struct Collect {
    f: Aggregate,
    s: Sample,
}

impl std::fmt::Debug for Collect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} of {}", self.f.name, self.s.x.len())
    }
}

impl Accumulator for Collect {
    fn update_batch(&mut self, a: &[ArrayRef]) -> Result<()> {
        let x = read_values(&a[0]);
        let n = 1 + usize::from(self.f.time);
        if let (Some(p), Some((name, _))) = (a.get(n), self.f.param) {
            if let Some(v) = read_values(p).first() {
                let Some(v) = v else {
                    return exec_err!("{}: `{name}` must be a number", self.f.name);
                };
                self.s.p = *v;
            }
        }
        if self.f.time {
            for (x, t) in x.into_iter().zip(read_times(&a[1])) {
                match (x, t) {
                    (Some(x), Some(t)) => {
                        self.s.x.push(x);
                        self.s.t.push(t);
                    }
                    _ => self.s.missing += 1,
                }
            }
        } else {
            let all = x.len();
            let before = self.s.x.len();
            self.s.x.extend(x.into_iter().flatten());
            self.s.missing += (all - (self.s.x.len() - before)) as u64;
        }
        Ok(())
    }
    fn merge_batch(&mut self, st: &[ArrayRef]) -> Result<()> {
        let (x, t) = (st[0].as_list::<i32>(), st[1].as_list::<i32>());
        let miss = st[2].as_primitive::<Int64Type>();
        let p = st[3].as_primitive::<Float64Type>();
        for i in 0..x.len() {
            if x.is_null(i) {
                continue;
            }
            let v = x.value(i);
            // the parameter of a part without rows is only the default
            if !v.is_empty() || self.s.x.is_empty() {
                self.s.p = p.value(i);
            }
            self.s.x.extend(v.as_primitive::<Float64Type>().values());
            self.s.t.extend(t.value(i).as_primitive::<Int64Type>().values());
            self.s.missing += miss.value(i) as u64;
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let x: Vec<ScalarValue> =
            std::mem::take(&mut self.s.x).into_iter().map(ScalarValue::from).collect();
        let t: Vec<ScalarValue> =
            std::mem::take(&mut self.s.t).into_iter().map(ScalarValue::from).collect();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&x, &DataType::Float64)),
            ScalarValue::List(ScalarValue::new_list_nullable(&t, &DataType::Int64)),
            ScalarValue::from(self.s.missing as i64),
            ScalarValue::from(self.s.p),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let ret = self.f.returns();
        let field = |v: f64| ScalarValue::Float64(v.is_finite().then_some(v));
        let row = |v: Vec<ScalarValue>| -> Result<ScalarValue> {
            let DataType::Struct(f) = &ret else { return exec_err!("not a struct") };
            let v = v.iter().map(|s| s.to_array()).collect::<Result<Vec<_>>>()?;
            let a = datafusion::arrow::array::StructArray::new(f.clone(), v, None);
            Ok(ScalarValue::Struct(Arc::new(a)))
        };
        match (self.f.run)(&self.s) {
            None => ScalarValue::try_from(&ret),
            Some(Out::Num(x)) => Ok(field(x)),
            Some(Out::Point(x, t)) => {
                row(vec![field(x), ScalarValue::TimestampNanosecond(Some(t), None)])
            }
            Some(Out::Row(v)) => row(v.into_iter().map(field).collect()),
        }
    }
    fn size(&self) -> usize {
        size_of_val(self) + (self.s.x.capacity() + self.s.t.capacity()) * 8
    }
}

// ---- window functions ----

/// One partition, in window order.
struct Series {
    x: Vec<Option<f64>>,
    /// Seconds are `t / 1e9`; empty for functions without a time.
    t: Vec<Option<i64>>,
    p: f64,
}

impl Series {
    /// Seconds from row `i` to row `j`.
    fn seconds(&self, i: usize, j: usize) -> Option<f64> {
        Some((self.t[j]? - self.t[i]?) as f64 / NS)
    }

    /// For every row with a value: `f(previous row with a value, row)`.
    fn steps(&self, f: impl Fn(usize, usize) -> Option<f64>) -> Vec<Option<f64>> {
        let mut last = None;
        (0..self.x.len())
            .map(|i| {
                self.x[i]?;
                let r = last.and_then(|l| f(l, i));
                last = Some(i);
                r
            })
            .collect()
    }

    fn change(&self, i: usize, j: usize) -> f64 {
        self.x[j].unwrap_or(f64::NAN) - self.x[i].unwrap_or(f64::NAN)
    }

    /// Running total of `f`, over rows with a value.
    fn running(&self, f: impl Fn(Option<f64>, f64) -> f64) -> Vec<Option<f64>> {
        let (mut last, mut sum) = (None, 0.0);
        let one = |x: &Option<f64>| {
            let x = (*x)?;
            sum += f(last, x);
            last = Some(x);
            Some(sum)
        };
        self.x.iter().map(one).collect()
    }
}

/// A window function.
#[derive(Clone, Copy)]
pub struct Window {
    pub name: &'static str,
    /// First argument: false for `elapsed(time)`.
    value: bool,
    time: bool,
    param: Option<(&'static str, f64)>,
    pub doc: &'static str,
    run: fn(&Series) -> Vec<Option<f64>>,
}

pub const WINDOW_GROUP: &str = "time series (window)";

impl Window {
    pub fn signature(&self) -> String {
        let mut a = vec![];
        a.extend(self.value.then(|| "x".to_string()));
        a.extend(self.time.then(|| "time".to_string()));
        a.extend(self.param.map(|(n, d)| format!("{n}={d}")));
        format!("{}({})", self.name, a.join(", "))
    }
    fn kinds(&self) -> Vec<DataType> {
        let mut k = vec![];
        k.extend(self.value.then_some(DataType::Float64));
        k.extend(self.time.then(time_type));
        k.extend(self.param.map(|_| DataType::Float64));
        k
    }
}

fn rate(s: &Series, i: usize, j: usize) -> Option<f64> {
    let d = s.seconds(i, j)?;
    (d > 0.0).then(|| s.change(i, j) / d * s.p)
}

macro_rules! win {
    ($n:literal, $v:literal, $t:literal, $p:expr, $d:literal, $r:expr) => {
        Window { name: $n, value: $v, time: $t, param: $p, doc: $d, run: $r }
    };
}

pub const WINDOWS: &[Window] = &[
    win!(
        "derivative",
        true,
        true,
        Some(("unit", 1.0)),
        "Change per unit seconds (86400 = per day)",
        |s| s.steps(|i, j| rate(s, i, j))
    ),
    win!(
        "non_negative_derivative",
        true,
        true,
        Some(("unit", 1.0)),
        "derivative, NULL where the value falls",
        |s| s.steps(|i, j| rate(s, i, j).filter(|r| *r >= 0.0))
    ),
    win!("difference", true, false, None, "Change from the previous value", |s| s
        .steps(|i, j| Some(s.change(i, j)))),
    win!(
        "non_negative_difference",
        true,
        false,
        None,
        "difference, NULL where the value falls",
        |s| s.steps(|i, j| Some(s.change(i, j)).filter(|d| *d >= 0.0))
    ),
    win!(
        "elapsed",
        false,
        true,
        Some(("unit", 1.0)),
        "Time since the previous row, in units of unit seconds",
        |s| { (0..s.t.len()).map(|i| Some(s.seconds(i.checked_sub(1)?, i)? / s.p)).collect() }
    ),
    win!("cumulative_sum", true, false, None, "Running total", |s| s.running(|_, x| x)),
    win!("increase", true, false, None, "Running total of a counter that may restart at 0", |s| {
        s.running(|last, x| match last {
            None => 0.0,
            Some(l) if x < l => x,
            Some(l) => x - l,
        })
    }),
    win!("moving_average", true, false, Some(("n", 5.0)), "Mean of the last n values", |s| {
        let n = s.p.max(1.0) as usize;
        let mut w = std::collections::VecDeque::new();
        let one = |x: &Option<f64>| {
            w.push_back((*x)?);
            if w.len() > n {
                w.pop_front();
            }
            (w.len() == n).then(|| w.iter().sum::<f64>() / n as f64)
        };
        s.x.iter().map(one).collect()
    }),
    win!(
        "state_count",
        true,
        false,
        None,
        "Rows in a row for which a condition holds, else -1: state_count(close > open)",
        |s| {
            let mut n = 0.0;
            s.x.iter()
                .map(|x| {
                    if x.is_some_and(|x| x != 0.0) {
                        n += 1.0;
                        Some(n)
                    } else {
                        n = 0.0;
                        Some(-1.0)
                    }
                })
                .collect()
        }
    ),
    win!(
        "state_duration",
        true,
        true,
        Some(("unit", 1.0)),
        "How long a condition has held, in units of unit seconds, else -1",
        |s| {
            let mut start = None;
            (0..s.x.len())
                .map(|i| {
                    if s.x[i].is_none_or(|x| x == 0.0) {
                        start = None;
                        return Some(-1.0);
                    }
                    Some(s.seconds(*start.get_or_insert(i), i)? / s.p)
                })
                .collect()
        }
    ),
    win!("locf", true, false, None, "Fill NULL with the last value before it", |s| {
        let mut last = None;
        s.x.iter()
            .map(|x| {
                last = x.or(last);
                last
            })
            .collect()
    }),
    win!("interpolate", true, true, None, "Fill NULL on the line between its neighbours", |s| {
        let known: Vec<usize> = (0..s.x.len()).filter(|i| s.x[*i].is_some()).collect();
        (0..s.x.len())
            .map(|i| {
                if s.x[i].is_some() {
                    return s.x[i];
                }
                let k = known.partition_point(|j| *j < i);
                let (a, b) = (known[k.checked_sub(1)?], *known.get(k)?);
                let all = s.seconds(a, b).filter(|d| *d > 0.0)?;
                Some(s.x[a]? + s.change(a, b) * s.seconds(a, i)? / all)
            })
            .collect()
    }),
];

struct WinUdf {
    f: Window,
    signature: Signature,
}
by_name!(WinUdf);

impl WindowUDFImpl for WinUdf {
    fn name(&self) -> &str {
        self.f.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, given: &[DataType]) -> Result<Vec<DataType>> {
        let k = self.f.kinds();
        let min = k.len() - usize::from(self.f.param.is_some());
        let fits = |(t, k): (&DataType, &DataType)| {
            if *k == DataType::Float64 {
                is_number(t)
            } else {
                is_time(t)
            }
        };
        if !(min..=k.len()).contains(&given.len()) || !given.iter().zip(&k).all(fits) {
            return plan_err!("wrong arguments; use {}", self.f.signature());
        }
        Ok(k[..given.len()].to_vec())
    }
    fn partition_evaluator(
        &self,
        _: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(WinEval(self.f)))
    }
    fn field(&self, a: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(a.name(), DataType::Float64, true)))
    }
}

struct WinEval(Window);

impl std::fmt::Debug for WinEval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.name)
    }
}

impl PartitionEvaluator for WinEval {
    fn evaluate_all(&mut self, a: &[ArrayRef], _rows: usize) -> Result<ArrayRef> {
        let f = &self.0;
        let mut a = a.iter();
        let x = if f.value { a.next().map(read_values) } else { None }.unwrap_or_default();
        let t = if f.time { a.next().map(read_times) } else { None }.unwrap_or_default();
        let mut p = f.param.map_or(0.0, |p| p.1);
        if let (Some(v), Some((name, _))) = (a.next(), f.param) {
            match read_values(v).first() {
                Some(Some(v)) if *v > 0.0 => p = *v,
                None => {}
                _ => return exec_err!("{}: `{name}` must be more than 0", f.name),
            }
        }
        let out = (f.run)(&Series { x, t, p });
        Ok(Arc::new(Float64Array::from(out)))
    }
}

/// Holt-Winters smoothing: the next `n` values. `season` below 2 = none. The
/// smoothing parameters are the ones that fit best.
pub fn holt_winters(x: &[f64], n: usize, season: usize) -> Option<Vec<f64>> {
    let m = if season < 2 { 1 } else { season };
    if x.len() < (2 * m).max(3) || x.iter().any(|v| !v.is_finite()) {
        return None;
    }
    let start = mean(&x[..m]);
    let slope = (mean(&x[m..2 * m]) - start) / m as f64;
    // squared error and forecast for one set of parameters
    let run = |a: f64, b: f64, g: f64| {
        let (mut l, mut t) = (start, slope);
        let mut s: Vec<f64> = x[..m].iter().map(|v| v - start).collect();
        if m == 1 {
            s[0] = 0.0;
        }
        let mut e = 0.0;
        for (i, v) in x.iter().enumerate().skip(m) {
            let k = i % m;
            e += (v - (l + t + s[k])).powi(2);
            let old = l;
            l = a * (v - s[k]) + (1.0 - a) * (l + t);
            t = b * (l - old) + (1.0 - b) * t;
            if m > 1 {
                s[k] = g * (v - l) + (1.0 - g) * s[k];
            }
        }
        let next = (1..=n).map(|h| l + h as f64 * t + s[(x.len() + h - 1) % m]).collect();
        (e, next)
    };
    let grid = [0.05, 0.1, 0.2, 0.35, 0.5, 0.7, 0.9, 1.0];
    let seasonal = if m > 1 { &grid[..] } else { &grid[..1] };
    let mut best: (f64, Vec<f64>) = (f64::INFINITY, vec![]);
    for a in grid {
        for b in grid {
            for g in seasonal {
                let r = run(a, b, *g);
                if r.0 < best.0 {
                    best = r;
                }
            }
        }
    }
    (!best.1.is_empty()).then_some(best.1)
}

pub fn register_all(ctx: &SessionContext) {
    let any = || Signature::user_defined(Volatility::Immutable);
    for f in AGGREGATES {
        ctx.register_udaf(AggregateUDF::from(AggUdf { f: *f, signature: any() }));
    }
    for f in WINDOWS {
        ctx.register_udwf(WindowUDF::from(WinUdf { f: *f, signature: any() }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    /// First column of the result, as text.
    async fn run(sql: &str) -> std::result::Result<Vec<String>, String> {
        let ctx = SessionContext::new();
        register_all(&ctx);
        let r = async { ctx.sql(sql).await?.collect().await }.await;
        let r = r.map_err(|e| e.to_string())?;
        let opt = FormatOptions::default().with_null("-");
        let mut out = vec![];
        for b in &r {
            let f = ArrayFormatter::try_new(b.column(0), &opt).unwrap();
            out.extend((0..b.num_rows()).map(|i| f.value(i).to_string()));
        }
        Ok(out)
    }

    #[tokio::test]
    async fn names_are_free() {
        let s = SessionContext::new().state();
        for n in AGGREGATES.iter().map(|f| f.name).chain(WINDOWS.iter().map(|f| f.name)) {
            let taken = s.scalar_functions().contains_key(n)
                || s.aggregate_functions().contains_key(n)
                || s.window_functions().contains_key(n);
            assert!(!taken, "{n} is built in");
        }
    }

    #[tokio::test]
    async fn statistics_match_pandas() {
        // reference values from pandas and SciPy
        let from = "FROM (VALUES (2.0),(4.0),(4.0),(5.0),(7.0),(9.0),(50.0),(NULL)) t(x)";
        for (f, want) in [
            ("skewness(x)", 2.549_906_577),
            ("excess_kurtosis(x)", 6.607_214_898),
            ("iqr(x)", 4.0),
            ("median_abs_dev(x)", 2.0),
            ("mode(x)", 4.0),
            ("spread(x)", 48.0),
            ("outlier_count(x)", 1.0),
            ("trimmed_mean(x, 0.2)", 5.8),
            ("winsorized_mean(x, 0.2)", 6.0),
            ("geometric_mean(x)", 6.525_787_591),
            ("harmonic_mean(x)", 4.749_084_644),
            ("missing_share(x)", 0.125),
            ("is_constant(x)", 0.0),
            ("describe(x)['median']", 5.0),
            ("describe(x)['missing']", 1.0),
            ("describe(x)['distinct']", 6.0),
        ] {
            let r = run(&format!("SELECT {f} {from}")).await.unwrap();
            let got: f64 = r[0].parse().unwrap();
            assert!((got - want).abs() < 1e-6, "{f}: {got}, not {want}");
        }
        // a column without variance, and one without values
        for (sql, want) in [
            ("SELECT skewness(x) FROM (VALUES (3.1),(3.1),(3.1)) t(x)", "-"),
            ("SELECT is_constant(x) FROM (VALUES (3.1),(3.1),(3.1)) t(x)", "1.0"),
            ("SELECT describe(x)['count'] FROM (VALUES (CAST(NULL AS DOUBLE))) t(x)", "0.0"),
            ("SELECT gini(x) FROM (VALUES (1),(1),(1)) t(x)", "0.0"),
        ] {
            assert_eq!(run(sql).await.unwrap(), [want], "{sql}");
        }
        assert!(run("SELECT median_abs_dev('a')")
            .await
            .unwrap_err()
            .contains("use median_abs_dev(x)"));
    }

    #[tokio::test]
    async fn many_groups_and_batches_merge() {
        let q = "SELECT count(*) FROM (SELECT g, trimmed_mean(x, 0.0) t, avg(x) a FROM \
                 (SELECT i % 97 AS g, i * 0.5 AS x FROM generate_series(1, 50000) s(i)) GROUP BY g) \
                 WHERE abs(t - a) > 1e-9";
        assert_eq!(run(q).await.unwrap(), ["0"]);
    }

    #[tokio::test]
    async fn time_series_functions() {
        // seconds 0, 10, 20, 30; the third value is missing
        let from = "FROM (VALUES (TIMESTAMP '2026-01-01T00:00:00', 1.0), \
             (TIMESTAMP '2026-01-01T00:00:10', 3.0), (TIMESTAMP '2026-01-01T00:00:20', NULL), \
             (TIMESTAMP '2026-01-01T00:00:30', 2.0)) v(t, x)";
        for (f, want) in [
            ("difference(x)", "- 2.0 - -1.0"),
            ("non_negative_difference(x)", "- 2.0 - -"),
            ("derivative(x, t)", "- 0.2 - -0.05"),
            ("derivative(x, t, 10)", "- 2.0 - -0.5"),
            ("elapsed(t)", "- 10.0 10.0 10.0"),
            ("cumulative_sum(x)", "1.0 4.0 - 6.0"),
            ("increase(x)", "0.0 2.0 - 4.0"),
            ("moving_average(x, 2)", "- 2.0 - 2.5"),
            ("locf(x)", "1.0 3.0 3.0 2.0"),
            ("interpolate(x, t)", "1.0 3.0 2.5 2.0"),
            ("state_count(x > 1)", "-1.0 1.0 -1.0 1.0"),
            ("state_duration(x IS NOT NULL, t)", "0.0 10.0 -1.0 0.0"),
        ] {
            let r = run(&format!("SELECT {f} OVER (ORDER BY t) {from} ORDER BY t")).await.unwrap();
            assert_eq!(r.join(" "), want, "{f}");
        }
        for (f, want) in [
            ("integral(x, t)", "70.0"),
            ("integral(x, t, 10)", "7.0"),
            ("selector_max(x, t)['value']", "3.0"),
            ("selector_max(x, t)['time']", "2026-01-01T00:00:10"),
            ("selector_last(x, t)['value']", "2.0"),
            ("selector_first(x, t)['value']", "1.0"),
        ] {
            assert_eq!(run(&format!("SELECT {f} {from}")).await.unwrap(), [want], "{f}");
        }
        let e = run(&format!("SELECT derivative(x) OVER (ORDER BY t) {from}")).await.unwrap_err();
        assert!(e.contains("use derivative(x, time, unit=1)"), "{e}");
    }

    #[test]
    fn holt_winters_continues_a_pattern() {
        let line: Vec<f64> = (0..20).map(|i| 5.0 + 2.0 * i as f64).collect();
        let f = holt_winters(&line, 3, 0).unwrap();
        assert!(f.iter().zip([45.0, 47.0, 49.0]).all(|(a, b)| (a - b).abs() < 1e-6), "{f:?}");
        let wave = |i: usize| i as f64 + [10.0, 0.0, -10.0, 0.0][i % 4];
        let x: Vec<f64> = (0..40).map(wave).collect();
        let f = holt_winters(&x, 4, 4).unwrap();
        assert!(f.iter().enumerate().all(|(h, v)| (v - wave(40 + h)).abs() < 1.0), "{f:?}");
        assert!(holt_winters(&[1.0, 2.0], 1, 0).is_none());
    }
}
