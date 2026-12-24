//! Train, save, load and run models.
//!
//! Everything is deterministic: the same rows, settings and seed give the
//! same model. Features are standardised with the training rows only.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};

use crate::linalg::{dot, lstsq};
use crate::nn::{auc, confusion, kmeans, log_loss, mean, mse, nearest, r2, sigmoid};

const FORMAT: u32 = 1;
/// Largest model file that is read.
const MAX_FILE: u64 = 256 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Linear regression (`lambda` > 0: ridge).
    Linear,
    /// Logistic regression: probability of class 1.
    Logistic,
    /// Gradient-boosted trees.
    Boost,
    /// Neural network with ReLU layers.
    Neural,
    /// Clusters; no target.
    Kmeans,
}

impl Kind {
    pub const ALL: [(&'static str, Kind); 5] = [
        ("linear", Kind::Linear),
        ("logistic", Kind::Logistic),
        ("boost", Kind::Boost),
        ("neural", Kind::Neural),
        ("kmeans", Kind::Kmeans),
    ];

    pub fn name(self) -> &'static str {
        Self::ALL.iter().find(|k| k.1 == self).expect("listed").0
    }

    pub fn parse(s: &str) -> Result<Self> {
        let s = s.trim().to_ascii_lowercase();
        let found = Self::ALL.iter().find(|k| k.0 == s).map(|k| k.1);
        found.with_context(|| {
            let all = Self::ALL.map(|k| k.0).join(", ");
            format!("unknown model kind `{s}`; use one of {all}")
        })
    }
}

/// Settings of a training run.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Spec {
    /// Penalty on large weights (linear, logistic, neural).
    pub lambda: f64,
    /// Passes over the data (neural).
    pub epochs: usize,
    /// Step size (boost, neural).
    pub learning_rate: f64,
    /// Neurons per hidden layer (neural).
    pub hidden: Vec<usize>,
    pub trees: usize,
    pub depth: usize,
    /// Clusters (kmeans).
    pub clusters: usize,
    pub seed: u64,
}

impl Default for Spec {
    fn default() -> Self {
        Self {
            lambda: 1e-3,
            epochs: 50,
            learning_rate: 0.0,
            hidden: vec![16, 8],
            trees: 100,
            depth: 3,
            clusters: 4,
            seed: 1,
        }
    }
}

impl Spec {
    fn check(&self) -> Result<()> {
        ensure!(self.lambda >= 0.0 && self.lambda.is_finite(), "lambda must be 0 or more");
        ensure!((0.0..=1.0).contains(&self.learning_rate), "learning_rate must be 0 to 1");
        ensure!((1..=10_000).contains(&self.epochs), "epochs must be 1 to 10000");
        ensure!((1..=5_000).contains(&self.trees), "trees must be 1 to 5000");
        ensure!((1..=10).contains(&self.depth), "depth must be 1 to 10");
        ensure!((1..=1_000).contains(&self.clusters), "clusters must be 1 to 1000");
        ensure!(
            (1..=6).contains(&self.hidden.len())
                && self.hidden.iter().all(|h| (1..=1024).contains(h)),
            "hidden must be 1 to 6 layers of 1 to 1024 neurons, e.g. 16,8"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Node {
    /// Feature to compare; None = leaf.
    feature: Option<usize>,
    /// Threshold (x <= value goes left), or the value of a leaf.
    value: f64,
    left: usize,
    right: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Layer {
    /// One row per neuron.
    w: Vec<Vec<f64>>,
    b: Vec<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Fit {
    Linear { w: Vec<f64>, b: f64 },
    Trees { base: f64, trees: Vec<Vec<Node>> },
    Layers { layers: Vec<Layer>, y_mean: f64, y_sd: f64 },
    Centres { centres: Vec<Vec<f64>> },
}

pub type Metrics = BTreeMap<String, f64>;

/// A trained model with everything needed to use and to reproduce it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Model {
    format: u32,
    pub name: String,
    pub kind: Kind,
    /// True: predicts the probability of class 1.
    pub classifier: bool,
    pub features: Vec<String>,
    pub target: Option<String>,
    pub spec: Spec,
    /// Query and training period, filled in by the caller.
    pub sql: String,
    pub period: Option<String>,
    pub created: String,
    pub rows_train: usize,
    pub rows_test: usize,
    pub train: Metrics,
    /// On rows the model has not seen; empty without test rows.
    pub test: Metrics,
    /// How much each feature matters, adding up to 1.
    pub importance: Vec<f64>,
    mean: Vec<f64>,
    sd: Vec<f64>,
    fit: Fit,
}

/// xorshift64*: small and reproducible on every platform.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn shuffle(&mut self, v: &mut [usize]) {
        for i in (1..v.len()).rev() {
            v.swap(i, (self.next() % (i as u64 + 1)) as usize);
        }
    }
}

/// Training data: the first `train` rows are learned from, the rest test it.
pub struct Data {
    pub features: Vec<String>,
    pub target: Option<String>,
    pub x: Vec<Vec<f64>>,
    pub y: Vec<f64>,
    pub train: usize,
}

/// Train a model. `classify`: None = decide from the target (only 0 and 1).
pub fn train(
    name: &str,
    kind: Kind,
    classify: Option<bool>,
    d: &Data,
    spec: &Spec,
) -> Result<Model> {
    check_name(name)?;
    spec.check()?;
    let k = d.features.len();
    ensure!(k > 0, "no features");
    ensure!(d.x.iter().all(|r| r.len() == k), "rows differ in length");
    let finite = d.x.iter().flatten().chain(&d.y).all(|v| v.is_finite());
    ensure!(finite, "the data has missing values");
    let n = d.train;
    ensure!(n <= d.x.len() && n >= (k + 2).max(10), "only {n} training rows for {k} feature(s)");
    let supervised = kind != Kind::Kmeans;
    ensure!(!supervised || d.y.len() == d.x.len(), "`{}` needs a target", kind.name());
    let binary = supervised && d.y.iter().all(|y| *y == 0.0 || *y == 1.0);
    let classifier = supervised
        && match (kind, classify) {
            (Kind::Logistic, Some(false)) => bail!("logistic is a classifier; use linear"),
            (Kind::Linear, Some(true)) => bail!("linear is not a classifier; use logistic"),
            (Kind::Logistic, _) | (_, Some(true)) => true,
            (Kind::Linear, _) => false,
            (_, c) => c.unwrap_or(binary),
        };
    ensure!(!classifier || binary, "a classifier needs a target of 0 and 1");
    let (x, y) = (&d.x[..n], if supervised { &d.y[..n] } else { &[][..] });
    if supervised {
        ensure!(y.iter().any(|v| *v != y[0]), "the target is the same in every training row");
    }
    let mean: Vec<f64> = crate::linalg::col_means(x);
    let sd: Vec<f64> = (0..k)
        .map(|j| {
            let v = x.iter().map(|r| (r[j] - mean[j]).powi(2)).sum::<f64>() / n as f64;
            // a constant feature carries no information
            if v.sqrt() > 1e-12 * mean[j].abs().max(1e-300) {
                v.sqrt()
            } else {
                f64::INFINITY
            }
        })
        .collect();
    let z: Vec<Vec<f64>> = x.iter().map(|r| scale(r, &mean, &sd)).collect();
    let (fit, importance) = match kind {
        Kind::Linear => linear(&z, y, spec)?,
        Kind::Logistic => logistic(&z, y, spec)?,
        Kind::Boost => boost(&z, y, classifier, spec),
        Kind::Neural => neural(&z, y, classifier, spec)?,
        Kind::Kmeans => {
            let c = kmeans(&z, spec.clusters, 300).context("more clusters than rows")?;
            (Fit::Centres { centres: c }, vec![])
        }
    };
    let total: f64 = importance.iter().sum();
    let mut m = Model {
        format: FORMAT,
        name: name.into(),
        kind,
        classifier,
        features: d.features.clone(),
        target: d.target.clone().filter(|_| supervised),
        spec: spec.clone(),
        sql: String::new(),
        period: None,
        created: chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        rows_train: n,
        rows_test: d.x.len() - n,
        train: Metrics::new(),
        test: Metrics::new(),
        importance: importance.iter().map(|v| if total > 0.0 { v / total } else { 0.0 }).collect(),
        // JSON has no infinity
        sd: sd.iter().map(|s| if s.is_finite() { *s } else { 0.0 }).collect(),
        mean,
        fit,
    };
    m.train = m.evaluate(x, y)?;
    if n < d.x.len() {
        m.test = m.evaluate(&d.x[n..], if supervised { &d.y[n..] } else { &[] })?;
    }
    Ok(m)
}

fn scale(r: &[f64], mean: &[f64], sd: &[f64]) -> Vec<f64> {
    let one = |((x, m), s): ((&f64, &f64), &f64)| {
        if *s > 0.0 {
            (x - m) / s
        } else {
            0.0
        }
    };
    r.iter().zip(mean).zip(sd).map(one).collect()
}

fn linear(z: &[Vec<f64>], y: &[f64], s: &Spec) -> Result<(Fit, Vec<f64>)> {
    let (k, b) = (z[0].len(), mean(y));
    // ridge through the normal equations (features are standardised)
    let mut a = vec![vec![0.0; k]; k];
    let mut c = vec![0.0; k];
    for (r, y) in z.iter().zip(y) {
        for i in 0..k {
            c[i] += r[i] * (y - b);
            for j in 0..k {
                a[i][j] += r[i] * r[j];
            }
        }
    }
    (0..k).for_each(|i| a[i][i] += s.lambda * z.len() as f64);
    let w = lstsq(&a, &c).context("the regression has no solution")?;
    let imp = w.iter().map(|w| w.abs()).collect();
    Ok((Fit::Linear { w, b }, imp))
}

/// Newton's method.
#[allow(clippy::needless_range_loop)] // matrix indices
fn logistic(z: &[Vec<f64>], y: &[f64], s: &Spec) -> Result<(Fit, Vec<f64>)> {
    let k = z[0].len();
    let n = z.len() as f64;
    let lambda = s.lambda.max(1e-9) * n;
    let mut w = vec![0.0; k + 1]; // the last is the intercept
    let loss = |w: &[f64]| {
        let l: f64 = z
            .iter()
            .zip(y)
            .map(|(r, y)| {
                let t = dot(r, &w[..k]) + w[k];
                t.max(0.0) - t * y + (-t.abs()).exp().ln_1p()
            })
            .sum();
        l + lambda / 2.0 * dot(&w[..k], &w[..k])
    };
    let mut now = loss(&w);
    for _ in 0..100 {
        let mut g = vec![0.0; k + 1];
        let mut h = vec![vec![0.0; k + 1]; k + 1];
        for (r, y) in z.iter().zip(y) {
            let p = sigmoid(dot(r, &w[..k]) + w[k]);
            let v = (p * (1.0 - p)).max(1e-9);
            let at = |i: usize| if i == k { 1.0 } else { r[i] };
            for i in 0..=k {
                g[i] += (p - y) * at(i);
                for j in 0..=k {
                    h[i][j] += v * at(i) * at(j);
                }
            }
        }
        for i in 0..k {
            g[i] += lambda * w[i];
            h[i][i] += lambda;
        }
        let step = lstsq(&h, &g).context("the regression has no solution")?;
        // halve the step until it helps
        let mut t = 1.0;
        let next = loop {
            let v: Vec<f64> = w.iter().zip(&step).map(|(w, s)| w - t * s).collect();
            let l = loss(&v);
            if l <= now || t < 1e-6 {
                break (v, l);
            }
            t /= 2.0;
        };
        let done = now - next.1 < 1e-10 * now.abs().max(1.0);
        if next.1 <= now {
            (w, now) = next;
        }
        if done {
            break;
        }
    }
    let b = w.pop().expect("intercept");
    let imp = w.iter().map(|w| w.abs()).collect();
    Ok((Fit::Linear { w, b }, imp))
}

const BINS: usize = 64;

/// Histogram gradient boosting with second-order leaf values.
fn boost(z: &[Vec<f64>], y: &[f64], classifier: bool, s: &Spec) -> (Fit, Vec<f64>) {
    let (n, k) = (z.len(), z[0].len());
    let rate = if s.learning_rate > 0.0 { s.learning_rate } else { 0.1 };
    let min_leaf = (n / 200).clamp(5, 100);
    // thresholds at quantiles, and the bin of every value
    let cuts: Vec<Vec<f64>> = (0..k)
        .map(|j| {
            let mut v: Vec<f64> = z.iter().map(|r| r[j]).collect();
            v.sort_by(f64::total_cmp);
            let mut c: Vec<f64> = (1..BINS).map(|b| v[(b * n / BINS).min(n - 1)]).collect();
            c.dedup();
            c
        })
        .collect();
    let bins: Vec<Vec<u8>> = (0..k)
        .map(|j| z.iter().map(|r| cuts[j].partition_point(|c| *c < r[j]) as u8).collect())
        .collect();
    let m = mean(y);
    let base = if classifier { (m / (1.0 - m)).ln() } else { m };
    let mut score = vec![base; n];
    let mut gain_of = vec![0.0; k];
    let mut trees = Vec::with_capacity(s.trees);
    for _ in 0..s.trees {
        let gh: Vec<(f64, f64)> = score
            .iter()
            .zip(y)
            .map(|(f, y)| {
                if classifier {
                    let p = sigmoid(*f);
                    (p - y, (p * (1.0 - p)).max(1e-9))
                } else {
                    (f - y, 1.0)
                }
            })
            .collect();
        let mut nodes: Vec<Node> = vec![Node { feature: None, value: 0.0, left: 0, right: 0 }];
        let mut todo: Vec<(usize, usize, Vec<usize>)> = vec![(0, 0, (0..n).collect())];
        while let Some((id, depth, rows)) = todo.pop() {
            let add = |a: (f64, f64), i: &usize| (a.0 + gh[*i].0, a.1 + gh[*i].1);
            let (g, h) = rows.iter().fold((0.0, 0.0), add);
            let quality = |g: f64, h: f64| g * g / (h + 1.0);
            let mut best = (1e-9, 0, 0);
            if depth < s.depth && rows.len() >= 2 * min_leaf {
                for j in 0..k {
                    let mut hist = [(0.0, 0.0, 0usize); BINS];
                    for i in &rows {
                        let b = &mut hist[bins[j][*i] as usize];
                        *b = (b.0 + gh[*i].0, b.1 + gh[*i].1, b.2 + 1);
                    }
                    let mut l = (0.0, 0.0, 0);
                    for (b, x) in hist.iter().enumerate().take(cuts[j].len()) {
                        l = (l.0 + x.0, l.1 + x.1, l.2 + x.2);
                        if l.2 < min_leaf || rows.len() - l.2 < min_leaf {
                            continue;
                        }
                        let q = quality(l.0, l.1) + quality(g - l.0, h - l.1) - quality(g, h);
                        if q > best.0 {
                            best = (q, j, b);
                        }
                    }
                }
            }
            if best.0 <= 1e-9 {
                let v = -rate * g / (h + 1.0);
                nodes[id].value = v;
                rows.iter().for_each(|i| score[*i] += v);
                continue;
            }
            let (q, j, b) = best;
            gain_of[j] += q;
            let (l, r): (Vec<usize>, Vec<usize>) =
                rows.into_iter().partition(|i| bins[j][*i] as usize <= b);
            let next = nodes.len();
            nodes[id] = Node { feature: Some(j), value: cuts[j][b], left: next, right: next + 1 };
            for (o, rows) in [l, r].into_iter().enumerate() {
                nodes.push(Node { feature: None, value: 0.0, left: 0, right: 0 });
                todo.push((next + o, depth + 1, rows));
            }
        }
        trees.push(nodes);
    }
    (Fit::Trees { base, trees }, gain_of)
}

fn forward(layers: &[Layer], x: &[f64]) -> f64 {
    let mut a = x.to_vec();
    for (i, l) in layers.iter().enumerate() {
        a = l.w.iter().zip(&l.b).map(|(w, b)| dot(w, &a) + b).collect();
        if i + 1 < layers.len() {
            a.iter_mut().for_each(|v| *v = v.max(0.0));
        }
    }
    a[0]
}

/// Backpropagation with Adam and mini-batches.
fn neural(z: &[Vec<f64>], y: &[f64], classifier: bool, s: &Spec) -> Result<(Fit, Vec<f64>)> {
    let mut rng = Rng::new(s.seed);
    let rate = if s.learning_rate > 0.0 { s.learning_rate } else { 0.003 };
    let (y_mean, y_sd) = if classifier {
        (0.0, 1.0)
    } else {
        let m = mean(y);
        (m, (y.iter().map(|v| (v - m).powi(2)).sum::<f64>() / y.len() as f64).sqrt())
    };
    let mut sizes = vec![z[0].len()];
    sizes.extend(&s.hidden);
    sizes.push(1);
    let mut layers: Vec<Layer> = sizes
        .windows(2)
        .map(|w| {
            let r = (6.0 / w[0] as f64).sqrt();
            let mut row = || (0..w[0]).map(|_| (2.0 * rng.unit() - 1.0) * r).collect();
            Layer { w: (0..w[1]).map(|_| row()).collect(), b: vec![0.0; w[1]] }
        })
        .collect();
    let zero = |l: &[Layer]| -> Vec<Layer> {
        let z = |l: &Layer| Layer {
            w: l.w.iter().map(|r| vec![0.0; r.len()]).collect(),
            b: vec![0.0; l.b.len()],
        };
        l.iter().map(z).collect()
    };
    let (mut m1, mut m2) = (zero(&layers), zero(&layers));
    let mut order: Vec<usize> = (0..z.len()).collect();
    let mut t = 0;
    for _ in 0..s.epochs {
        rng.shuffle(&mut order);
        for batch in order.chunks(64) {
            let mut g = zero(&layers);
            for &i in batch {
                // activations[0] is the input, then one per layer
                let mut act = vec![z[i].clone()];
                for (j, l) in layers.iter().enumerate() {
                    let a = &act[j];
                    let out = l.w.iter().zip(&l.b).map(|(w, b)| dot(w, a) + b);
                    let last = j + 1 == layers.len();
                    act.push(out.map(|v| if last { v } else { v.max(0.0) }).collect());
                }
                let o = act[layers.len()][0];
                let e = if classifier { sigmoid(o) - y[i] } else { o - (y[i] - y_mean) / y_sd };
                let mut delta = vec![e / batch.len() as f64];
                for j in (0..layers.len()).rev() {
                    let mut back = vec![0.0; act[j].len()];
                    for (u, d) in delta.iter().enumerate() {
                        g[j].b[u] += d;
                        for (v, a) in act[j].iter().enumerate() {
                            g[j].w[u][v] += d * a;
                            back[v] += d * layers[j].w[u][v];
                        }
                    }
                    for (b, a) in back.iter_mut().zip(&act[j]) {
                        if j > 0 && *a <= 0.0 {
                            *b = 0.0;
                        }
                    }
                    delta = back;
                }
            }
            t += 1;
            let (c1, c2) = (1.0 - 0.9f64.powi(t), 1.0 - 0.999f64.powi(t));
            let adam = |x: &mut f64, g: f64, a: &mut f64, b: &mut f64| {
                *a = 0.9 * *a + 0.1 * g;
                *b = 0.999 * *b + 0.001 * g * g;
                *x -= rate * (*a / c1) / ((*b / c2).sqrt() + 1e-8);
            };
            for j in 0..layers.len() {
                for u in 0..layers[j].b.len() {
                    for v in 0..layers[j].w[u].len() {
                        let gw = g[j].w[u][v] + s.lambda * layers[j].w[u][v];
                        adam(&mut layers[j].w[u][v], gw, &mut m1[j].w[u][v], &mut m2[j].w[u][v]);
                    }
                    adam(&mut layers[j].b[u], g[j].b[u], &mut m1[j].b[u], &mut m2[j].b[u]);
                }
            }
        }
    }
    let ok = layers.iter().all(|l| l.w.iter().flatten().chain(&l.b).all(|v| v.is_finite()));
    ensure!(ok, "training diverged; use a smaller learning_rate");
    // mean change of the output per standard deviation of the input
    let sample: Vec<&Vec<f64>> = z.iter().step_by((z.len() / 500).max(1)).collect();
    let imp = (0..z[0].len()).map(|j| {
        let change = |r: &&Vec<f64>| {
            let mut v = (*r).clone();
            v[j] += 0.5;
            let up = forward(&layers, &v);
            v[j] -= 1.0;
            (up - forward(&layers, &v)).abs()
        };
        sample.iter().map(change).sum::<f64>()
    });
    let imp = imp.collect();
    Ok((Fit::Layers { layers, y_mean, y_sd }, imp))
}

impl Model {
    /// Prediction for one row of features, in the order of `features`: a
    /// value, the probability of class 1, or the cluster (from 1). None if a
    /// feature is missing.
    pub fn predict(&self, x: &[f64]) -> Option<f64> {
        if x.len() != self.features.len() || x.iter().any(|v| !v.is_finite()) {
            return None;
        }
        let z = scale(x, &self.mean, &self.sd);
        let v = match &self.fit {
            Fit::Linear { w, b } => dot(w, &z) + b,
            Fit::Trees { base, trees } => {
                let leaf = |t: &Vec<Node>| {
                    let mut i = 0;
                    while let Some(f) = t[i].feature {
                        i = if z[f] <= t[i].value { t[i].left } else { t[i].right };
                    }
                    t[i].value
                };
                base + trees.iter().map(leaf).sum::<f64>()
            }
            Fit::Layers { layers, y_mean, y_sd } => forward(layers, &z) * y_sd + y_mean,
            Fit::Centres { centres } => return nearest(&z, centres).map(|i| i as f64 + 1.0),
        };
        Some(if self.classifier { sigmoid(v) } else { v })
    }

    /// Quality on the given rows.
    pub fn evaluate(&self, x: &[Vec<f64>], y: &[f64]) -> Result<Metrics> {
        let p: Option<Vec<f64>> = x.iter().map(|r| self.predict(r)).collect();
        let p = p.context("the data has missing values")?;
        ensure!(!p.is_empty(), "no rows to evaluate");
        let n = p.len() as f64;
        let mut m: Vec<(&str, f64)> = vec![];
        if let Fit::Centres { centres } = &self.fit {
            let d = x.iter().zip(&p).map(|(r, c)| {
                let z = scale(r, &self.mean, &self.sd);
                z.iter().zip(&centres[*c as usize - 1]).map(|(a, b)| (a - b).powi(2)).sum::<f64>()
            });
            m.push(("mean_squared_distance", d.sum::<f64>() / n));
        } else if self.classifier {
            let c = confusion(y, &p);
            let share = mean(y);
            m.push(("accuracy", (c[0] + c[2]) / n));
            // what always answering the more common class would score
            m.push(("baseline_accuracy", share.max(1.0 - share)));
            m.push(("precision", c[0] / (c[0] + c[1])));
            m.push(("recall", c[0] / (c[0] + c[3])));
            m.push(("auc", auc(y, &p).unwrap_or(f64::NAN)));
            m.push(("log_loss", log_loss(y, &p)));
        } else {
            m.push(("rmse", mse(y, &p).sqrt()));
            m.push(("mae", y.iter().zip(&p).map(|(a, b)| (a - b).abs()).sum::<f64>() / n));
            m.push(("r2", r2(y, &p)));
        }
        Ok(m.into_iter().filter(|x| x.1.is_finite()).map(|(k, v)| (k.to_string(), v)).collect())
    }

    /// A file may come from anywhere: check it before use.
    fn check(&self) -> Result<()> {
        let k = self.features.len();
        ensure!(self.format == FORMAT, "written by another version (format {})", self.format);
        ensure!(k > 0 && self.mean.len() == k && self.sd.len() == k, "damaged: wrong size");
        let ok = match &self.fit {
            Fit::Linear { w, .. } => w.len() == k,
            Fit::Centres { centres } => !centres.is_empty() && centres.iter().all(|c| c.len() == k),
            Fit::Trees { trees, .. } => trees.iter().all(|t| {
                // children come after their parent, so that no walk is endless
                let node = |(i, n): (usize, &Node)| match n.feature {
                    None => true,
                    Some(f) => f < k && n.left > i && n.right > i && n.left.max(n.right) < t.len(),
                };
                !t.is_empty() && t.iter().enumerate().all(node)
            }),
            Fit::Layers { layers, .. } => {
                let mut size = k;
                layers.iter().all(|l| {
                    let ok = l.w.len() == l.b.len() && l.w.iter().all(|r| r.len() == size);
                    size = l.b.len();
                    ok && size > 0
                }) && size == 1
                    && !layers.is_empty()
            }
        };
        ensure!(ok, "damaged: wrong size");
        Ok(())
    }
}

pub fn check_name(name: &str) -> Result<()> {
    let ok = (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        && !name.starts_with('-');
    ensure!(ok, "invalid model name `{name}`; use a-z, 0-9, _ and - (at most 64)");
    Ok(())
}

type Cache = HashMap<String, (SystemTime, u64, Arc<Model>)>;

/// Saved models: one JSON file each in a folder.
#[derive(Debug, Clone)]
pub struct Store {
    dir: PathBuf,
    cache: Arc<Mutex<Cache>>,
}

impl Store {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into(), cache: Arc::default() }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn path(&self, name: &str) -> Result<PathBuf> {
        check_name(name)?;
        Ok(self.dir.join(format!("{name}.json")))
    }

    pub fn exists(&self, name: &str) -> bool {
        self.path(name).is_ok_and(|p| p.is_file())
    }

    /// Save; an existing model is only replaced with `replace`.
    pub fn save(&self, m: &Model, replace: bool) -> Result<PathBuf> {
        let path = self.path(&m.name)?;
        ensure!(replace || !path.exists(), "model `{}` exists; use replace", m.name);
        std::fs::create_dir_all(&self.dir)
            .with_context(|| format!("cannot create {}", self.dir.display()))?;
        // written aside, so that a crash never leaves half a model
        let tmp = self.dir.join(format!(".{}.{}.tmp", m.name, std::process::id()));
        let saved = std::fs::write(&tmp, serde_json::to_vec(m)?)
            .and_then(|()| std::fs::rename(&tmp, &path));
        if saved.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        saved.with_context(|| format!("cannot write {}", path.display()))?;
        Ok(path)
    }

    pub fn load(&self, name: &str) -> Result<Arc<Model>> {
        let path = self.path(name)?;
        let Ok(meta) = std::fs::metadata(&path) else {
            let all: Vec<String> = self.list()?.into_iter().map(|m| m.name.clone()).collect();
            if all.is_empty() {
                bail!("no model `{name}`; none are saved yet");
            }
            bail!("no model `{name}`; saved: {}", all.join(", "));
        };
        let stamp = (meta.modified()?, meta.len());
        if let Some((t, l, m)) = self.cache.lock().expect("cache").get(name) {
            if (*t, *l) == stamp {
                return Ok(m.clone());
            }
        }
        ensure!(stamp.1 <= MAX_FILE, "model `{name}` is too large");
        let m: Model = serde_json::from_slice(&std::fs::read(&path)?)
            .with_context(|| format!("{} is not a model", path.display()))?;
        m.check().with_context(|| format!("cannot use {}", path.display()))?;
        let m = Arc::new(m);
        self.cache.lock().expect("cache").insert(name.into(), (stamp.0, stamp.1, m.clone()));
        Ok(m)
    }

    /// Every readable model, by name.
    pub fn list(&self) -> Result<Vec<Arc<Model>>> {
        let Ok(dir) = std::fs::read_dir(&self.dir) else { return Ok(vec![]) };
        let mut names: Vec<String> = dir
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter_map(|n| n.strip_suffix(".json").map(String::from))
            .filter(|n| check_name(n).is_ok())
            .collect();
        names.sort();
        Ok(names.iter().filter_map(|n| self.load(n).ok()).collect())
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        let path = self.path(name)?;
        if !path.exists() {
            self.load(name)?; // says which models there are
        }
        std::fs::remove_file(&path).with_context(|| format!("cannot delete {}", path.display()))?;
        self.cache.lock().expect("cache").remove(name);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(n: usize, y: impl Fn(&[f64]) -> f64) -> Data {
        let mut r = Rng::new(7);
        let x: Vec<Vec<f64>> =
            (0..n).map(|_| vec![r.unit() * 4.0 - 2.0, r.unit() * 40.0 + 100.0, 3.0]).collect();
        Data {
            features: ["a", "b", "constant"].map(String::from).to_vec(),
            target: Some("y".into()),
            y: x.iter().map(|r| y(r)).collect(),
            x,
            train: n * 8 / 10,
        }
    }

    #[test]
    fn regressions_recover_what_they_should() {
        let line = data(500, |x| 2.0 * x[0] - 0.1 * x[1] + 5.0);
        let spec = Spec { lambda: 0.0, ..Spec::default() };
        let m = train("t", Kind::Linear, None, &line, &spec).unwrap();
        assert!((m.predict(&[1.0, 100.0, 3.0]).unwrap() + 3.0).abs() < 1e-6);
        assert!(m.test["r2"] > 0.999999 && m.rows_test == 100);
        assert_eq!(m.importance[2], 0.0, "a constant feature");
        assert_eq!(m.predict(&[f64::NAN, 1.0, 3.0]), None);
        // a curve that a straight line cannot follow
        let curve = data(2000, |x| x[0] * x[0]);
        assert!(train("t", Kind::Linear, None, &curve, &spec).unwrap().test["r2"] < 0.1);
        for k in [Kind::Boost, Kind::Neural] {
            let m = train("t", k, None, &curve, &Spec::default()).unwrap();
            assert!(!m.classifier && m.test["r2"] > 0.95, "{k:?} {:?}", m.test);
            assert!(m.importance[0] > 0.8, "{k:?} {:?}", m.importance);
        }
    }

    #[test]
    fn classifiers_and_clusters() {
        let ring = data(2000, |x| f64::from(x[0].abs() < 1.0));
        for k in [Kind::Boost, Kind::Neural] {
            let m = train("t", k, None, &ring, &Spec::default()).unwrap();
            assert!(m.classifier && m.test["auc"] > 0.95, "{k:?} {:?}", m.test);
        }
        let side = data(1000, |x| f64::from(x[0] > 0.0));
        let m = train("t", Kind::Logistic, None, &side, &Spec::default()).unwrap();
        assert!(m.test["accuracy"] > 0.95, "{:?}", m.test);
        let c = Spec { clusters: 3, ..Spec::default() };
        let m = train("t", Kind::Kmeans, None, &side, &c).unwrap();
        assert!((1.0..=3.0).contains(&m.predict(&side.x[0]).unwrap()));
    }

    #[test]
    fn same_seed_same_model_and_files_round_trip() {
        let d = data(300, |x| x[0].sin());
        let spec = Spec { epochs: 5, ..Spec::default() };
        let dir = tempfile::tempdir().unwrap();
        let s = Store::new(dir.path().join("models"));
        assert!(s.list().unwrap().is_empty());
        for k in [Kind::Linear, Kind::Boost, Kind::Neural, Kind::Kmeans] {
            let a = train(k.name(), k, None, &d, &spec).unwrap();
            let b = train(k.name(), k, None, &d, &spec).unwrap();
            s.save(&a, false).unwrap();
            assert!(s.save(&a, false).is_err() && s.save(&a, true).is_ok());
            let c = s.load(k.name()).unwrap();
            for x in &d.x {
                assert_eq!(a.predict(x), b.predict(x));
                assert_eq!(a.predict(x), c.predict(x), "{k:?}");
            }
        }
        assert_eq!(s.list().unwrap().len(), 4);
        s.delete("boost").unwrap();
        let e = format!("{:#}", s.load("boost").unwrap_err());
        assert!(e.contains("saved: kmeans, linear, neural"), "{e}");
        assert!(s.load("../x").is_err() && s.delete("nope").is_err());
        // damaged files are refused, and don't break the list
        let p = s.dir().join("linear.json");
        let t = std::fs::read_to_string(&p).unwrap();
        std::fs::write(&p, t.replacen("\"mean\":[", "\"mean\":[1.0,", 1)).unwrap();
        assert!(s.load("linear").is_err());
        assert_eq!(s.list().unwrap().len(), 2);
    }

    #[test]
    fn bad_input_is_explained() {
        let d = data(100, |x| x[0]);
        let run = |k, c, d: &Data, s: Spec| format!("{:#}", train("t", k, c, d, &s).unwrap_err());
        let s = Spec::default;
        assert!(run(Kind::Logistic, None, &d, s()).contains("0 and 1"));
        assert!(run(Kind::Linear, Some(true), &d, s()).contains("logistic"));
        assert!(run(Kind::Boost, None, &d, Spec { depth: 99, ..s() }).contains("depth"));
        assert!(run(Kind::Linear, None, &data(8, |x| x[0]), s()).contains("training rows"));
        assert!(run(Kind::Linear, None, &data(100, |_| 1.0), s()).contains("the same"));
        assert!(Kind::parse("svm").unwrap_err().to_string().contains("linear"));
    }
}
