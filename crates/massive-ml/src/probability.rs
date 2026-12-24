//! Distributions, statistical tests and option pricing.

use std::vec::Vec; // the type; `Kind::Vec` is the value

use statrs::distribution::{
    Beta, Binomial, ChiSquared, Continuous, ContinuousCDF, Discrete, DiscreteCDF, Exp,
    FisherSnedecor, Gamma, LogNormal, Normal, Poisson, StudentsT,
};
use statrs::function::{beta, erf, gamma};

use crate::linalg::{complete, dot, f};
use crate::nn::mean;
use crate::sql::{Function, Kind::*, Val, Vector};

const P: &str = "probability";
const T: &str = "statistical test";
const O: &str = "option pricing";

fn num(x: f64) -> Option<Val> {
    Some(Val::Num(x))
}

/// Quantile for a probability inside 0..1.
fn quantile(d: impl ContinuousCDF<f64, f64>, p: f64) -> Option<Val> {
    (p > 0.0 && p < 1.0).then(|| Val::Num(d.inverse_cdf(p)))
}

fn finite(v: &Val) -> Vector {
    v.vec().iter().copied().filter(|x| x.is_finite()).collect()
}

/// Pairs without missing values.
fn pairs(a: &[Val]) -> Option<(Vector, Vector)> {
    let (x, y) = (a[0].vec(), a[1].vec());
    let ok = x.iter().zip(y).filter(|(a, b)| a.is_finite() && b.is_finite());
    let (x2, y2): (Vector, Vector) = ok.map(|(a, b)| (*a, *b)).unzip();
    (x.len() == y.len() && x2.len() > 2).then_some((x2, y2))
}

fn var(x: &[f64]) -> f64 {
    let m = mean(x);
    x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (x.len() - 1) as f64
}

fn corr(x: &[f64], y: &[f64]) -> f64 {
    let (a, b) = (mean(x), mean(y));
    let c: f64 = x.iter().zip(y).map(|(x, y)| (x - a) * (y - b)).sum();
    c / ((x.len() - 1) as f64 * (var(x) * var(y)).sqrt())
}

/// [statistic, p-value]
fn result(s: f64, p: f64) -> Option<Val> {
    (s.is_finite() && p.is_finite()).then(|| Val::Vec(vec![s, p.clamp(0.0, 1.0)]))
}

fn two_sided_t(t: f64, df: f64) -> Option<Val> {
    result(t, 2.0 * StudentsT::new(0.0, 1.0, df).ok()?.sf(t.abs()))
}

fn two_sided_z(z: f64) -> f64 {
    2.0 * Normal::standard().sf(z.abs())
}

/// Ranks from 1; ties share their mean rank.
fn ranks(x: &[f64]) -> Vector {
    let mut i: Vec<usize> = (0..x.len()).collect();
    i.sort_by(|a, b| x[*a].total_cmp(&x[*b]));
    let mut r = vec![0.0; x.len()];
    let mut k = 0;
    while k < i.len() {
        let mut j = k;
        while j < i.len() && x[i[j]] == x[i[k]] {
            j += 1;
        }
        i[k..j].iter().for_each(|m| r[*m] = (k + 1 + j) as f64 / 2.0);
        k = j;
    }
    r
}

/// Autocorrelation at lags 1..=n.
fn acf(x: &[f64], n: usize) -> Option<Vector> {
    let m = mean(x);
    let d: Vector = x.iter().map(|v| v - m).collect();
    let v = dot(&d, &d);
    (x.len() > n + 1 && v > 0.0)
        .then(|| (1..=n).map(|k| dot(&d[k..], &d[..d.len() - k]) / v).collect())
}

struct Bs {
    s: f64,
    k: f64,
    t: f64,
    r: f64,
    v: f64,
    call: bool,
}

impl Bs {
    fn new(a: &[Val]) -> Option<Self> {
        let n = |i: usize| a[i].num();
        let b = Self { s: n(0), k: n(1), t: n(2), r: n(3), v: n(4), call: kind(&a[5])? };
        (b.s > 0.0 && b.k > 0.0 && b.t > 0.0 && b.v > 0.0).then_some(b)
    }
    fn d(&self) -> (f64, f64) {
        let w = self.v * self.t.sqrt();
        let d = ((self.s / self.k).ln() + (self.r + self.v * self.v / 2.0) * self.t) / w;
        (d, d - w)
    }
    fn price(&self) -> f64 {
        let (d1, d2) = self.d();
        let n = |x: f64| Normal::standard().cdf(x);
        let k = self.k * (-self.r * self.t).exp();
        match self.call {
            true => self.s * n(d1) - k * n(d2),
            false => k * n(-d2) - self.s * n(-d1),
        }
    }
    /// delta, gamma, vega per 1%, theta per day, rho per 1%
    fn greeks(&self) -> Vector {
        let (d1, d2) = self.d();
        let nd = Normal::standard();
        let (sign, q) = if self.call { (1.0, self.t.sqrt()) } else { (-1.0, self.t.sqrt()) };
        let k = self.k * (-self.r * self.t).exp();
        vec![
            sign * nd.cdf(sign * d1),
            nd.pdf(d1) / (self.s * self.v * q),
            self.s * nd.pdf(d1) * q / 100.0,
            (-self.s * nd.pdf(d1) * self.v / (2.0 * q) - sign * self.r * k * nd.cdf(sign * d2))
                / 365.0,
            sign * k * self.t * nd.cdf(sign * d2) / 100.0,
        ]
    }
}

fn kind(v: &Val) -> Option<bool> {
    match v.text().trim().to_ascii_lowercase().as_str() {
        "c" | "call" => Some(true),
        "p" | "put" => Some(false),
        _ => None,
    }
}

pub const FUNCTIONS: &[Function] = &[
    f!(P, "normal_pdf", ["x": Num, "mean": Num, "sd": Num], [0.0, 1.0], Num, "Density of the normal distribution", |a| num(Normal::new(a[1].num(), a[2].num()).ok()?.pdf(a[0].num()))),
    f!(P, "normal_cdf", ["x": Num, "mean": Num, "sd": Num], [0.0, 1.0], Num, "Probability of a value up to x", |a| num(Normal::new(a[1].num(), a[2].num()).ok()?.cdf(a[0].num()))),
    f!(P, "normal_quantile", ["p": Num, "mean": Num, "sd": Num], [0.0, 1.0], Num, "Value below which a share p lies: normal_quantile(0.975) = 1.96", |a| quantile(Normal::new(a[1].num(), a[2].num()).ok()?, a[0].num())),
    f!(P, "lognormal_pdf", ["x": Num, "mu": Num, "sigma": Num], [], Num, "Density; mu and sigma are of ln(x)", |a| num(LogNormal::new(a[1].num(), a[2].num()).ok()?.pdf(a[0].num()))),
    f!(P, "lognormal_cdf", ["x": Num, "mu": Num, "sigma": Num], [], Num, "Probability of a value up to x", |a| num(LogNormal::new(a[1].num(), a[2].num()).ok()?.cdf(a[0].num()))),
    f!(P, "t_pdf", ["x": Num, "df": Num], [], Num, "Density of Student's t", |a| num(StudentsT::new(0.0, 1.0, a[1].num()).ok()?.pdf(a[0].num()))),
    f!(P, "t_cdf", ["x": Num, "df": Num], [], Num, "Probability of a value up to x", |a| num(StudentsT::new(0.0, 1.0, a[1].num()).ok()?.cdf(a[0].num()))),
    f!(P, "t_quantile", ["p": Num, "df": Num], [], Num, "Quantile of Student's t", |a| quantile(StudentsT::new(0.0, 1.0, a[1].num()).ok()?, a[0].num())),
    f!(P, "chi2_cdf", ["x": Num, "df": Num], [], Num, "Chi-squared: probability of a value up to x", |a| num(ChiSquared::new(a[1].num()).ok()?.cdf(a[0].num()))),
    f!(P, "chi2_quantile", ["p": Num, "df": Num], [], Num, "Quantile of chi-squared", |a| quantile(ChiSquared::new(a[1].num()).ok()?, a[0].num())),
    f!(P, "f_cdf", ["x": Num, "df1": Num, "df2": Num], [], Num, "F distribution: probability of a value up to x", |a| num(FisherSnedecor::new(a[1].num(), a[2].num()).ok()?.cdf(a[0].num()))),
    f!(P, "exponential_pdf", ["x": Num, "rate": Num], [], Num, "Density of the exponential distribution", |a| num(Exp::new(a[1].num()).ok()?.pdf(a[0].num()))),
    f!(P, "exponential_cdf", ["x": Num, "rate": Num], [], Num, "Probability of a value up to x", |a| num(Exp::new(a[1].num()).ok()?.cdf(a[0].num()))),
    f!(P, "gamma_cdf", ["x": Num, "shape": Num, "rate": Num], [], Num, "Gamma distribution: probability of a value up to x", |a| num(Gamma::new(a[1].num(), a[2].num()).ok()?.cdf(a[0].num()))),
    f!(P, "beta_cdf", ["x": Num, "a": Num, "b": Num], [], Num, "Beta distribution: probability of a value up to x", |a| num(Beta::new(a[1].num(), a[2].num()).ok()?.cdf(a[0].num()))),
    f!(P, "binomial_pmf", ["k": Num, "n": Num, "p": Num], [], Num, "Chance of exactly k successes in n tries", |a| {
        let (k, n) = (a[0].num(), a[1].num());
        if k.fract() != 0.0 || k < 0.0 || !(0.0..1e15).contains(&n) { return num(0.0); }
        num(Binomial::new(a[2].num(), n as u64).ok()?.pmf(k as u64))
    }),
    f!(P, "binomial_cdf", ["k": Num, "n": Num, "p": Num], [], Num, "Chance of at most k successes in n tries", |a| {
        let (k, n) = (a[0].num(), a[1].num());
        if k < 0.0 || !(0.0..1e15).contains(&n) { return num(0.0); }
        num(Binomial::new(a[2].num(), n as u64).ok()?.cdf(k as u64))
    }),
    f!(P, "poisson_pmf", ["k": Num, "rate": Num], [], Num, "Chance of exactly k events", |a| if a[0].num().fract() != 0.0 || a[0].num() < 0.0 { num(0.0) } else { num(Poisson::new(a[1].num()).ok()?.pmf(a[0].num() as u64)) }),
    f!(P, "poisson_cdf", ["k": Num, "rate": Num], [], Num, "Chance of at most k events", |a| if a[0].num() < 0.0 { num(0.0) } else { num(Poisson::new(a[1].num()).ok()?.cdf(a[0].num() as u64)) }),
    f!(P, "combinations", ["n": Num, "k": Num], [], Num, "Ways to choose k of n", |a| {
        let (n, k) = (a[0].num(), a[1].num());
        if n < 0.0 || n.fract() != 0.0 || k.fract() != 0.0 { return None; }
        if k < 0.0 || k > n { return num(0.0); }
        let k = k.min(n - k);
        if k > 100_000.0 { return None; }
        num((1..=k as u64).fold(1.0, |c, i| (c * (n - k + i as f64) / i as f64).round()))
    }),
    f!(P, "permutations", ["n": Num, "k": Num], [], Num, "Ways to arrange k of n", |a| {
        let (n, k) = (a[0].num(), a[1].num());
        if n < 0.0 || k > 100_000.0 || n.fract() != 0.0 || k.fract() != 0.0 { return None; }
        if k < 0.0 || k > n { return num(0.0); }
        num((0..k as u64).map(|i| n - i as f64).product())
    }),
    f!(P, "gamma_function", ["x": Num], [], Num, "Gamma function; (n-1)! for whole n", |a| num(gamma::gamma(a[0].num()))),
    f!(P, "ln_gamma", ["x": Num], [], Num, "Logarithm of the gamma function", |a| (a[0].num() > 0.0).then(|| Val::Num(gamma::ln_gamma(a[0].num())))),
    f!(P, "beta_function", ["a": Num, "b": Num], [], Num, "Beta function", |a| (a[0].num() > 0.0 && a[1].num() > 0.0).then(|| Val::Num(beta::beta(a[0].num(), a[1].num())))),
    f!(P, "erf", ["x": Num], [], Num, "Error function", |a| num(erf::erf(a[0].num()))),
    f!(P, "bayes", ["prior": Num, "true_positive": Num, "false_positive": Num], [], Num, "Probability after a positive result", |a| {
        let (p, t, f) = (a[0].num(), a[1].num(), a[2].num());
        if ![p, t, f].iter().all(|v| (0.0..=1.0).contains(v)) { return None; }
        num(p * t / (p * t + (1.0 - p) * f))
    }),
    f!(T, "mean_interval", ["x": Vec, "confidence": Num], [0.95], Vec, "Confidence interval of the mean: [low, high]", |a| {
        let (x, c) = (finite(&a[0]), a[1].num());
        if x.len() < 2 || !(c > 0.0 && c < 1.0) { return None; }
        let q = StudentsT::new(0.0, 1.0, x.len() as f64 - 1.0).ok()?.inverse_cdf(0.5 + c / 2.0);
        let (m, e) = (mean(&x), q * (var(&x) / x.len() as f64).sqrt());
        Some(Val::Vec(vec![m - e, m + e]))
    }),
    f!(T, "t_test", ["x": Vec, "mean": Num], [0.0], Vec, "Is the mean different? [t, p-value]", |a| {
        let x = finite(&a[0]);
        if x.len() < 2 { return None; }
        two_sided_t((mean(&x) - a[1].num()) / (var(&x) / x.len() as f64).sqrt(), x.len() as f64 - 1.0)
    }),
    f!(T, "t_test_2", ["x": Vec, "y": Vec], [], Vec, "Do two samples have different means? Welch's [t, p-value]", |a| {
        let (x, y) = (finite(&a[0]), finite(&a[1]));
        if x.len() < 2 || y.len() < 2 { return None; }
        let (p, q) = (var(&x) / x.len() as f64, var(&y) / y.len() as f64);
        let df = (p + q).powi(2) / (p * p / (x.len() - 1) as f64 + q * q / (y.len() - 1) as f64);
        two_sided_t((mean(&x) - mean(&y)) / (p + q).sqrt(), df)
    }),
    f!(T, "corr_test", ["x": Vec, "y": Vec], [], Vec, "Pearson correlation: [r, p-value]", |a| {
        let (x, y) = pairs(a)?;
        let (r, df) = (corr(&x, &y), x.len() as f64 - 2.0);
        let t = r * (df / (1.0 - r * r).max(1e-300)).sqrt();
        result(r, 2.0 * StudentsT::new(0.0, 1.0, df).ok()?.sf(t.abs()))
    }),
    f!(T, "spearman", ["x": Vec, "y": Vec], [], Num, "Rank correlation, -1 to 1", |a| { let (x, y) = pairs(a)?; num(corr(&ranks(&x), &ranks(&y))) }),
    f!(T, "kendall", ["x": Vec, "y": Vec], [], Num, "Kendall's tau-b, -1 to 1 (at most 20000 pairs)", |a| {
        let (x, y) = pairs(a)?;
        if x.len() > 20_000 { return None; }
        let (mut s, mut tx, mut ty) = (0.0, 0.0, 0.0);
        for i in 0..x.len() {
            for j in 0..i {
                let sign = |a: f64, b: f64| f64::from(a > b) - f64::from(a < b);
                let (p, q) = (sign(x[i], x[j]), sign(y[i], y[j]));
                s += p * q;
                tx += p * p;
                ty += q * q;
            }
        }
        num(s / f64::sqrt(tx * ty))
    }),
    f!(T, "chi2_test", ["observed": Vec, "expected": Vec], [], Vec, "Do counts fit what is expected? [chi-squared, p-value]", |a| {
        let (o, e) = (a[0].vec(), a[1].vec());
        if o.len() != e.len() || o.len() < 2 || e.iter().any(|e| *e <= 0.0) { return None; }
        let s = o.iter().zip(e).map(|(o, e)| (o - e).powi(2) / e).sum::<f64>();
        result(s, ChiSquared::new(o.len() as f64 - 1.0).ok()?.sf(s))
    }),
    f!(T, "independence_test", ["table": Mat], [], Vec, "Are rows and columns of a table of counts independent? [chi-squared, p-value]", |a| {
        let m = complete(a[0].mat());
        if m.len() < 2 || m[0].len() < 2 { return None; }
        let r: Vector = m.iter().map(|r| r.iter().sum()).collect();
        let c: Vector = (0..m[0].len()).map(|j| m.iter().map(|r| r[j]).sum()).collect();
        let t: f64 = r.iter().sum();
        let s = m.iter().zip(&r).flat_map(|(row, r)| row.iter().zip(&c).map(move |(o, c)| (o - r * c / t).powi(2) / (r * c / t))).sum::<f64>();
        result(s, ChiSquared::new(((r.len() - 1) * (c.len() - 1)) as f64).ok()?.sf(s))
    }),
    f!(T, "anova", ["groups": Mat], [], Vec, "Do groups (one per row) have different means? [F, p-value]", |a| {
        let g: Vec<Vector> = a[0].mat().iter().map(|r| r.iter().copied().filter(|x| x.is_finite()).collect()).collect();
        if g.len() < 2 || g.iter().any(|g| g.is_empty()) { return None; }
        let n: usize = g.iter().map(|g| g.len()).sum();
        let all = g.iter().flatten().sum::<f64>() / n as f64;
        let between: f64 = g.iter().map(|g| g.len() as f64 * (mean(g) - all).powi(2)).sum();
        let within: f64 = g.iter().map(|g| { let m = mean(g); g.iter().map(|x| (x - m).powi(2)).sum::<f64>() }).sum();
        let (p, q) = (g.len() as f64 - 1.0, n as f64 - g.len() as f64);
        if q <= 0.0 { return None; }
        let s = (between / p) / (within / q);
        result(s, FisherSnedecor::new(p, q).ok()?.sf(s))
    }),
    f!(T, "mann_whitney", ["x": Vec, "y": Vec], [], Vec, "Does one sample tend to be larger? Any distribution: [U, p-value]", |a| {
        let (x, y) = (finite(&a[0]), finite(&a[1]));
        if x.len() < 2 || y.len() < 2 { return None; }
        let all: Vector = x.iter().chain(&y).copied().collect();
        let r = ranks(&all);
        let (n, m, t) = (x.len() as f64, y.len() as f64, all.len() as f64);
        let u = r[..x.len()].iter().sum::<f64>() - n * (n + 1.0) / 2.0;
        // ties make the ranks vary less
        let v = r.iter().map(|r| (r - (t + 1.0) / 2.0).powi(2)).sum::<f64>() / t;
        let sd = (n * m * v / (t - 1.0)).sqrt();
        let d = u - n * m / 2.0;
        result(u, two_sided_z((d.abs() - 0.5).max(0.0) / sd))
    }),
    f!(T, "ks_test", ["x": Vec, "y": Vec], [], Vec, "Do two samples have the same distribution? Kolmogorov-Smirnov [D, p-value]", |a| {
        let sort = |v: &Val| { let mut v = finite(v); v.sort_by(f64::total_cmp); v };
        let (x, y) = (sort(&a[0]), sort(&a[1]));
        if x.is_empty() || y.is_empty() { return None; }
        let (n, m) = (x.len() as f64, y.len() as f64);
        let d = x.iter().chain(&y).map(|v| (x.partition_point(|a| a <= v) as f64 / n - y.partition_point(|a| a <= v) as f64 / m).abs()).fold(0.0, f64::max);
        let e = (n * m / (n + m)).sqrt();
        let l = (e + 0.12 + 0.11 / e) * d;
        if l < 0.2 { return result(d, 1.0); }
        result(d, 2.0 * (1..=100).map(|k| (-1f64).powi(k - 1) * (-2.0 * (k * k) as f64 * l * l).exp()).sum::<f64>())
    }),
    f!(T, "autocorrelation", ["x": Vec, "lags": Num], [10.0], Vec, "Correlation with itself 1, 2, ... steps earlier", |a| { let n = a[1].num(); if !(1.0..=10_000.0).contains(&n) { return None; } acf(&finite(&a[0]), n as usize).map(Val::Vec) }),
    f!(T, "ljung_box", ["x": Vec, "lags": Num], [10.0], Vec, "Is there any autocorrelation? [Q, p-value]", |a| {
        let (x, k) = (finite(&a[0]), a[1].num());
        if !(1.0..=10_000.0).contains(&k) { return None; }
        let n = x.len() as f64;
        let q = n * (n + 2.0) * acf(&x, k as usize)?.iter().enumerate().map(|(i, r)| r * r / (n - i as f64 - 1.0)).sum::<f64>();
        result(q, ChiSquared::new(k.floor()).ok()?.sf(q))
    }),
    f!(T, "dickey_fuller", ["x": Vec], [], Num, "Unit root (no lags, with constant): below -2.86 = stationary at 5%", |a| {
        let x = finite(&a[0]);
        if x.len() < 10 { return None; }
        let (l, d): (Vector, Vector) = x.windows(2).map(|w| (w[0], w[1] - w[0])).unzip();
        let (ml, md) = (mean(&l), mean(&d));
        let sxx: f64 = l.iter().map(|v| (v - ml).powi(2)).sum();
        let b = l.iter().zip(&d).map(|(l, d)| (l - ml) * (d - md)).sum::<f64>() / sxx;
        let rss: f64 = l.iter().zip(&d).map(|(l, d)| (d - md - b * (l - ml)).powi(2)).sum();
        num(b / (rss / (l.len() as f64 - 2.0) / sxx).sqrt())
    }),
    f!(O, "bs_price", ["spot": Num, "strike": Num, "years": Num, "rate": Num, "volatility": Num, "type": Text], [], Num, "Black-Scholes price of a European option; type 'call' or 'put'", |a| num(Bs::new(a)?.price())),
    f!(O, "bs_greeks", ["spot": Num, "strike": Num, "years": Num, "rate": Num, "volatility": Num, "type": Text], [], Vec, "[delta, gamma, vega per 1%, theta per day, rho per 1%]", |a| Some(Val::Vec(Bs::new(a)?.greeks()))),
    f!(O, "implied_volatility", ["price": Num, "spot": Num, "strike": Num, "years": Num, "rate": Num, "type": Text], [], Num, "Volatility that gives the price; NULL if none does", |a| {
        let n = |i: usize| a[i].num();
        let mut b = Bs { s: n(1), k: n(2), t: n(3), r: n(4), v: 0.0, call: kind(&a[5])? };
        if !(b.s > 0.0 && b.k > 0.0 && b.t > 0.0 && n(0) > 0.0) { return None; }
        let mut at = |v: f64| { b.v = v; b.price() - n(0) };
        let (mut lo, mut hi) = (1e-4, 10.0);
        if !(at(lo) < 0.0 && at(hi) > 0.0) { return None; }
        for _ in 0..60 {
            let m = (lo + hi) / 2.0;
            if at(m) < 0.0 { lo = m } else { hi = m }
        }
        num((lo + hi) / 2.0)
    }),
];

#[cfg(test)]
mod tests {
    use super::*;

    fn n(x: f64) -> Val {
        Val::Num(x)
    }
    fn v(x: &[f64]) -> Val {
        Val::Vec(x.to_vec())
    }
    fn run(name: &str, a: &[Val]) -> Vector {
        let f = FUNCTIONS.iter().find(|f| f.name == name).unwrap();
        let mut a = a.to_vec();
        let given = f.defaults.len() - (f.args.len() - a.len());
        a.extend(f.defaults[given..].iter().map(|d| Val::Num(*d)));
        match (f.run)(&a) {
            Some(Val::Num(x)) => vec![x],
            Some(Val::Vec(x)) => x,
            _ => vec![],
        }
    }
    fn is(name: &str, a: &[Val], want: &[f64]) {
        let got = run(name, a);
        let ok = got.iter().zip(want).all(|(a, b)| (a - b).abs() < 1e-6 * b.abs().max(1.0));
        assert!(got.len() == want.len() && ok, "{name}{a:?}: {got:?}, not {want:?}");
    }

    include!("probability_reference.rs");

    #[test]
    fn matches_scipy() {
        for (name, args, want) in reference() {
            is(name, &args, &want);
        }
    }

    #[test]
    fn identities() {
        for p in [0.001, 0.3, 0.5, 0.99] {
            is("normal_cdf", &[n(run("normal_quantile", &[n(p)])[0])], &[p]);
            is("t_cdf", &[n(run("t_quantile", &[n(p), n(7.0)])[0]), n(7.0)], &[p]);
            is("chi2_cdf", &[n(run("chi2_quantile", &[n(p), n(3.0)])[0]), n(3.0)], &[p]);
        }
        is("normal_quantile", &[n(1.0)], &[]);
        let sum: f64 =
            (0..=10).map(|k| run("binomial_pmf", &[n(k as f64), n(10.0), n(0.3)])[0]).sum();
        assert!((sum - 1.0).abs() < 1e-12);
        is("combinations", &[n(52.0), n(5.0)], &[2_598_960.0]);
        is("permutations", &[n(5.0), n(2.0)], &[20.0]);
        is("bayes", &[n(0.01), n(0.99), n(0.05)], &[1.0 / 6.0]);
        // put-call parity, and the volatility comes back
        let o = |k: f64, t: &str| [n(100.0), n(k), n(0.5), n(0.03), n(0.25), Val::Text(t.into())];
        let (c, p) = (run("bs_price", &o(110.0, "call"))[0], run("bs_price", &o(110.0, "put"))[0]);
        assert!((c - p - (100.0 - 110.0 * (-0.015f64).exp())).abs() < 1e-9);
        let a = [n(c), n(100.0), n(110.0), n(0.5), n(0.03), Val::Text("C".into())];
        is("implied_volatility", &a, &[0.25]);
        // delta is the slope of the price
        let at = |s: f64| {
            let mut a = o(110.0, "put");
            a[0] = n(s);
            run("bs_price", &a)[0]
        };
        let delta = (at(100.01) - at(99.99)) / 0.02;
        assert!((run("bs_greeks", &o(110.0, "put"))[0] - delta).abs() < 1e-6);
    }
}
