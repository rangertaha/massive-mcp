//! Building blocks of machine learning: activations, scaling, losses, metrics
//! and clustering.

use crate::linalg::{complete, f};
use std::vec::Vec; // the type; `Kind::Vec` is the value

use crate::sql::{Function, Kind::*, Matrix, Val, Vector};

const A: &str = "neural network";
const M: &str = "metric";
const L: &str = "machine learning";

pub fn mean(x: &[f64]) -> f64 {
    x.iter().sum::<f64>() / x.len() as f64
}

pub fn sigmoid(x: f64) -> f64 {
    1.0 / (1.0 + (-x).exp())
}

pub fn softmax(x: &[f64]) -> Vector {
    let m = x.iter().copied().fold(f64::MIN, f64::max);
    let e: Vector = x.iter().map(|v| (v - m).exp()).collect();
    let s: f64 = e.iter().sum();
    e.iter().map(|v| v / s).collect()
}

/// Area under the ROC curve: the chance that a positive ranks above a
/// negative (ties count half).
pub fn auc(y: &[f64], score: &[f64]) -> Option<f64> {
    let mut v: Vec<(f64, bool)> = score.iter().copied().zip(y.iter().map(|y| *y > 0.5)).collect();
    v.sort_by(|a, b| a.0.total_cmp(&b.0));
    let pos = v.iter().filter(|x| x.1).count() as f64;
    let neg = v.len() as f64 - pos;
    let (mut i, mut ranks) = (0, 0.0);
    while i < v.len() {
        let mut j = i;
        while j < v.len() && v[j].0 == v[i].0 {
            j += 1;
        }
        let rank = (i + 1 + j) as f64 / 2.0;
        ranks += rank * v[i..j].iter().filter(|x| x.1).count() as f64;
        i = j;
    }
    (pos > 0.0 && neg > 0.0).then(|| (ranks - pos * (pos + 1.0) / 2.0) / (pos * neg))
}

pub fn log_loss(y: &[f64], p: &[f64]) -> f64 {
    let l = |(y, p): (&f64, &f64)| {
        let p = p.clamp(1e-15, 1.0 - 1e-15);
        -(y * p.ln() + (1.0 - y) * (1.0 - p).ln())
    };
    y.iter().zip(p).map(l).sum::<f64>() / y.len() as f64
}

pub fn mse(y: &[f64], p: &[f64]) -> f64 {
    y.iter().zip(p).map(|(a, b)| (a - b).powi(2)).sum::<f64>() / y.len() as f64
}

pub fn r2(y: &[f64], p: &[f64]) -> f64 {
    let m = mean(y);
    1.0 - mse(y, p) / (y.iter().map(|v| (v - m).powi(2)).sum::<f64>() / y.len() as f64)
}

/// True positives, false positives, true negatives, false negatives.
pub fn confusion(y: &[f64], p: &[f64]) -> [f64; 4] {
    let mut c = [0.0; 4];
    for (y, p) in y.iter().zip(p) {
        c[match (*y > 0.5, *p > 0.5) {
            (true, true) => 0,
            (false, true) => 1,
            (false, false) => 2,
            (true, false) => 3,
        }] += 1.0;
    }
    c
}

/// Index of the nearest centre.
pub fn nearest(x: &[f64], centres: &[Vector]) -> Option<usize> {
    let d = |c: &Vector| c.iter().zip(x).map(|(a, b)| (a - b).powi(2)).sum::<f64>();
    (0..centres.len()).min_by(|a, b| d(&centres[*a]).total_cmp(&d(&centres[*b])))
}

/// Lloyd's algorithm from a farthest-point start; deterministic.
pub fn kmeans(m: &[Vector], k: usize, iterations: usize) -> Option<Matrix> {
    if k == 0 || m.len() < k {
        return None;
    }
    let d = |a: &Vector, b: &Vector| a.iter().zip(b).map(|(a, b)| (a - b).powi(2)).sum::<f64>();
    let mut c = vec![crate::linalg::col_means(m)];
    let mut far: Vector = m.iter().map(|r| d(r, &c[0])).collect();
    c.clear();
    while c.len() < k {
        let i = (0..m.len()).max_by(|a, b| far[*a].total_cmp(&far[*b]))?;
        c.push(m[i].clone());
        for (f, r) in far.iter_mut().zip(m) {
            let x = d(r, &m[i]);
            *f = if c.len() == 1 { x } else { f.min(x) };
        }
    }
    for _ in 0..iterations {
        let mut sum = vec![vec![0.0; m[0].len()]; k];
        let mut n = vec![0.0; k];
        for r in m {
            let i = nearest(r, &c)?;
            n[i] += 1.0;
            sum[i].iter_mut().zip(r).for_each(|(s, x)| *s += x);
        }
        let new: Matrix = (0..k)
            .map(|i| match n[i] {
                0.0 => c[i].clone(),
                n => sum[i].iter().map(|x| x / n).collect(),
            })
            .collect();
        let moved = new.iter().zip(&c).any(|(a, b)| d(a, b) > 1e-18);
        c = new;
        if !moved {
            break;
        }
    }
    Some(c)
}

fn each(a: &[Val], g: impl Fn(f64) -> f64) -> Option<Val> {
    Some(Val::Vec(a[0].vec().iter().map(|x| g(*x)).collect()))
}

/// Pairs without missing values.
fn pairs(a: &[Val]) -> Option<(Vector, Vector)> {
    let (y, p) = (a[0].vec(), a[1].vec());
    if y.len() != p.len() {
        return None;
    }
    let ok = y.iter().zip(p).filter(|(a, b)| a.is_finite() && b.is_finite());
    let (y, p): (Vector, Vector) = ok.map(|(a, b)| (*a, *b)).unzip();
    (!y.is_empty()).then_some((y, p))
}

fn metric(a: &[Val], g: fn(&[f64], &[f64]) -> f64) -> Option<Val> {
    let (y, p) = pairs(a)?;
    Some(Val::Num(g(&y, &p)))
}

pub const FUNCTIONS: &[Function] = &[
    f!(A, "sigmoid", ["x": Num], [], Num, "1 / (1 + e^-x)", |a| Some(Val::Num(sigmoid(a[0].num())))),
    f!(A, "relu", ["x": Num], [], Num, "max(x, 0)", |a| Some(Val::Num(a[0].num().max(0.0)))),
    f!(A, "leaky_relu", ["x": Num, "slope": Num], [0.01], Num, "x, or slope * x below 0", |a| { let x = a[0].num(); Some(Val::Num(if x > 0.0 { x } else { x * a[1].num() })) }),
    f!(A, "elu", ["x": Num, "alpha": Num], [1.0], Num, "Exponential linear unit", |a| { let x = a[0].num(); Some(Val::Num(if x > 0.0 { x } else { a[1].num() * x.exp_m1() })) }),
    f!(A, "gelu", ["x": Num], [], Num, "Gaussian error linear unit (tanh form)", |a| { let x = a[0].num(); Some(Val::Num(0.5 * x * (1.0 + ((2.0 / std::f64::consts::PI).sqrt() * (x + 0.044715 * x.powi(3))).tanh()))) }),
    f!(A, "swish", ["x": Num], [], Num, "x * sigmoid(x)", |a| Some(Val::Num(a[0].num() * sigmoid(a[0].num())))),
    f!(A, "softplus", ["x": Num], [], Num, "ln(1 + e^x)", |a| { let x = a[0].num(); Some(Val::Num(x.max(0.0) + (-x.abs()).exp().ln_1p())) }),
    f!(A, "softmax", ["x": Vec], [], Vec, "Probabilities adding up to 1", |a| (!a[0].vec().is_empty()).then(|| Val::Vec(softmax(a[0].vec())))),
    f!(A, "dense_layer", ["weights": Mat, "x": Vec, "bias": Vec], [], Vec, "W x + b: one layer of a neural network", |a| {
        let (w, x, b) = (a[0].mat(), a[1].vec(), a[2].vec());
        (w.len() == b.len() && w.iter().all(|r| r.len() == x.len())).then(|| Val::Vec(w.iter().zip(b).map(|(r, b)| crate::linalg::dot(r, x) + b).collect()))
    }),
    f!(L, "standardize", ["x": Vec], [], Vec, "Mean 0, standard deviation 1", |a| {
        let (x, m) = (a[0].vec(), mean(a[0].vec()));
        let s = (x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (x.len().max(2) - 1) as f64).sqrt();
        each(a, |v| (v - m) / s)
    }),
    f!(L, "min_max_scale", ["x": Vec], [], Vec, "Scaled to 0..1", |a| {
        let (lo, hi) = a[0].vec().iter().fold((f64::MAX, f64::MIN), |m, v| (m.0.min(*v), m.1.max(*v)));
        each(a, |v| (v - lo) / (hi - lo))
    }),
    f!(L, "one_hot", ["class": Num, "classes": Num], [], Vec, "Class (from 1) as a vector of 0 and 1", |a| {
        let (c, n) = (a[0].num(), a[1].num());
        ((1.0..=10_000.0).contains(&n) && (1.0..=n).contains(&c)).then(|| Val::Vec((1..=n as usize).map(|i| f64::from(i == c as usize)).collect()))
    }),
    f!(L, "kmeans", ["rows": Mat, "k": Num], [], Mat, "Centres of k clusters, one per row", |a| {
        let m = complete(a[0].mat());
        let k = a[1].num();
        (k >= 1.0).then(|| kmeans(&m, k as usize, 100)).flatten().map(Val::Mat)
    }),
    f!(L, "nearest_cluster", ["x": Vec, "centres": Mat], [], Num, "Number (from 1) of the nearest centre", |a| nearest(a[0].vec(), a[1].mat()).map(|i| Val::Num(i as f64 + 1.0))),
    f!(L, "holt_winters", ["x": Vec, "n": Num, "season": Num], [0.0], Vec, "Forecast of the next n values, with trend and season (values per cycle)", |a| {
        let (n, s) = (a[1].num(), a[2].num());
        if !(1.0..=10_000.0).contains(&n) || !(0.0..=10_000.0).contains(&s) { return None; }
        crate::series::holt_winters(a[0].vec(), n as usize, s as usize).map(Val::Vec)
    }),
    f!(M, "mse", ["actual": Vec, "predicted": Vec], [], Num, "Mean squared error", |a| metric(a, mse)),
    f!(M, "rmse", ["actual": Vec, "predicted": Vec], [], Num, "Root mean squared error", |a| metric(a, |y, p| mse(y, p).sqrt())),
    f!(M, "mae", ["actual": Vec, "predicted": Vec], [], Num, "Mean absolute error", |a| metric(a, |y, p| y.iter().zip(p).map(|(a, b)| (a - b).abs()).sum::<f64>() / y.len() as f64)),
    f!(M, "r2_score", ["actual": Vec, "predicted": Vec], [], Num, "Share of variance explained; 0 = no better than the mean", |a| metric(a, r2)),
    f!(M, "huber_loss", ["actual": Vec, "predicted": Vec, "delta": Num], [1.0], Num, "Squared near 0, linear beyond delta", |a| {
        let ((y, p), d) = (pairs(a)?, a[2].num());
        let l = |e: f64| if e <= d { e * e / 2.0 } else { d * (e - d / 2.0) };
        Some(Val::Num(y.iter().zip(&p).map(|(a, b)| l((a - b).abs())).sum::<f64>() / y.len() as f64))
    }),
    f!(M, "log_loss", ["actual": Vec, "probability": Vec], [], Num, "Cross-entropy for 0/1 classes", |a| metric(a, log_loss)),
    f!(M, "accuracy", ["actual": Vec, "predicted": Vec], [], Num, "Share classified correctly (threshold 0.5)", |a| metric(a, |y, p| { let c = confusion(y, p); (c[0] + c[2]) / y.len() as f64 })),
    f!(M, "precision_score", ["actual": Vec, "predicted": Vec], [], Num, "Predicted positives that are positive", |a| metric(a, |y, p| { let c = confusion(y, p); c[0] / (c[0] + c[1]) })),
    f!(M, "recall_score", ["actual": Vec, "predicted": Vec], [], Num, "Positives that were found", |a| metric(a, |y, p| { let c = confusion(y, p); c[0] / (c[0] + c[3]) })),
    f!(M, "f1_score", ["actual": Vec, "predicted": Vec], [], Num, "Harmonic mean of precision and recall", |a| metric(a, |y, p| { let c = confusion(y, p); 2.0 * c[0] / (2.0 * c[0] + c[1] + c[3]) })),
    f!(M, "auc", ["actual": Vec, "score": Vec], [], Num, "Area under the ROC curve; 0.5 = guessing", |a| { let (y, p) = pairs(a)?; auc(&y, &p).map(Val::Num) }),
    f!(M, "confusion_matrix", ["actual": Vec, "predicted": Vec], [], Mat, "[[TN, FP], [FN, TP]]", |a| { let (y, p) = pairs(a)?; let c = confusion(&y, &p); Some(Val::Mat(vec![vec![c[2], c[1]], vec![c[3], c[0]]])) }),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_match_hand_calculation() {
        let (y, s) = ([0.0, 0.0, 1.0, 1.0], [0.1, 0.4, 0.35, 0.8]);
        assert_eq!(auc(&y, &s), Some(0.75));
        assert_eq!(auc(&y, &[0.5; 4]), Some(0.5));
        assert_eq!(auc(&[1.0, 1.0], &[0.1, 0.2]), None);
        assert_eq!(confusion(&y, &s), [1.0, 0.0, 2.0, 1.0]);
        assert!((softmax(&[1000.0, 1000.0])[0] - 0.5).abs() < 1e-12);
        assert_eq!(r2(&[1.0, 2.0, 3.0], &[2.0; 3]), 0.0);
    }

    #[test]
    fn kmeans_finds_separate_groups() {
        let m: Matrix = (0..30)
            .map(|i| vec![(i % 3) as f64 * 10.0 + (i % 5) as f64 * 0.1, (i % 3) as f64])
            .collect();
        let mut c = kmeans(&m, 3, 100).unwrap();
        c.sort_by(|a, b| a[0].total_cmp(&b[0]));
        for (i, c) in c.iter().enumerate() {
            assert!((c[1] - i as f64).abs() < 1e-9 && (c[0] - i as f64 * 10.0 - 0.2).abs() < 0.1);
        }
    }
}
