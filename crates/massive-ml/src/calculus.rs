//! Calculus on formulas (`'x^2 * sin(y)'`) and on samples.
//!
//! A formula may use x, y, z (or t, the same as x), numbers, pi, e, the
//! operators `+ - * / ^`, and functions such as sin, exp, ln, sqrt. Derivatives are
//! exact (automatic differentiation), integrals adaptive.

use std::vec::Vec; // the type; `Kind::Vec` is the value

use crate::linalg::{dot, f, lstsq, norm};
use crate::sql::{Function, Kind::*, Val, Vector};

const C: &str = "calculus";
const S: &str = "calculus (samples)";

/// Value, two first derivatives and the mixed second derivative.
#[derive(Clone, Copy, Debug)]
struct Dual {
    v: f64,
    a: f64,
    b: f64,
    ab: f64,
}

impl Dual {
    fn new(v: f64) -> Self {
        Self { v, a: 0.0, b: 0.0, ab: 0.0 }
    }
    /// Apply a function with the given value and derivatives.
    fn chain(self, f: f64, d: f64, dd: f64) -> Self {
        // 0 * infinity is 0 here: the input doesn't move
        let m = |x: f64, y: f64| if y == 0.0 { 0.0 } else { x * y };
        Self { v: f, a: m(d, self.a), b: m(d, self.b), ab: m(d, self.ab) + m(dd, self.a * self.b) }
    }
    fn add(self, o: Self, k: f64) -> Self {
        Self {
            v: self.v + k * o.v,
            a: self.a + k * o.a,
            b: self.b + k * o.b,
            ab: self.ab + k * o.ab,
        }
    }
    fn mul(self, o: Self) -> Self {
        Self {
            v: self.v * o.v,
            a: self.a * o.v + self.v * o.a,
            b: self.b * o.v + self.v * o.b,
            ab: self.ab * o.v + self.a * o.b + self.b * o.a + self.v * o.ab,
        }
    }
    fn pow(self, o: Self) -> Self {
        let (x, n) = (self.v, o.v);
        if o.a == 0.0 && o.b == 0.0 && o.ab == 0.0 {
            let d = if n == 0.0 { 0.0 } else { n * x.powf(n - 1.0) };
            let dd = if n == 0.0 || n == 1.0 { 0.0 } else { n * (n - 1.0) * x.powf(n - 2.0) };
            return self.chain(x.powf(n), d, dd);
        }
        let l = o.mul(self.apply(Fun::Ln));
        l.apply(Fun::Exp)
    }
    fn apply(self, f: Fun) -> Self {
        let x = self.v;
        let (v, d, dd) = match f {
            Fun::Sin => (x.sin(), x.cos(), -x.sin()),
            Fun::Cos => (x.cos(), -x.sin(), -x.cos()),
            Fun::Tan => {
                let (t, s) = (x.tan(), 1.0 / x.cos().powi(2));
                (t, s, 2.0 * t * s)
            }
            Fun::Asin => {
                let s = 1.0 - x * x;
                (x.asin(), s.powf(-0.5), x * s.powf(-1.5))
            }
            Fun::Acos => {
                let s = 1.0 - x * x;
                (x.acos(), -s.powf(-0.5), -x * s.powf(-1.5))
            }
            Fun::Atan => {
                let s = 1.0 + x * x;
                (x.atan(), 1.0 / s, -2.0 * x / (s * s))
            }
            Fun::Sinh => (x.sinh(), x.cosh(), x.sinh()),
            Fun::Cosh => (x.cosh(), x.sinh(), x.cosh()),
            Fun::Tanh => {
                let t = x.tanh();
                (t, 1.0 - t * t, -2.0 * t * (1.0 - t * t))
            }
            Fun::Exp => (x.exp(), x.exp(), x.exp()),
            Fun::Ln => (x.ln(), 1.0 / x, -1.0 / (x * x)),
            Fun::Log10 => {
                let k = std::f64::consts::LN_10;
                (x.log10(), 1.0 / (x * k), -1.0 / (x * x * k))
            }
            Fun::Sqrt => (x.sqrt(), 0.5 * x.powf(-0.5), -0.25 * x.powf(-1.5)),
            Fun::Abs => (x.abs(), if x == 0.0 { f64::NAN } else { x.signum() }, 0.0),
        };
        self.chain(v, d, dd)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fun {
    Sin,
    Cos,
    Tan,
    Asin,
    Acos,
    Atan,
    Sinh,
    Cosh,
    Tanh,
    Exp,
    Ln,
    Log10,
    Sqrt,
    Abs,
}

const FUNS: &[(&str, Fun)] = &[
    ("sin", Fun::Sin),
    ("cos", Fun::Cos),
    ("tan", Fun::Tan),
    ("asin", Fun::Asin),
    ("acos", Fun::Acos),
    ("atan", Fun::Atan),
    ("sinh", Fun::Sinh),
    ("cosh", Fun::Cosh),
    ("tanh", Fun::Tanh),
    ("exp", Fun::Exp),
    ("ln", Fun::Ln),
    ("log", Fun::Ln),
    ("log10", Fun::Log10),
    ("sqrt", Fun::Sqrt),
    ("abs", Fun::Abs),
];

/// A parsed formula.
#[derive(Clone, Debug)]
pub enum Expr {
    Num(f64),
    /// 0 = x or t, 1 = y, 2 = z
    Var(usize),
    Call(FunId, Box<Expr>),
    Op(char, Box<Expr>, Box<Expr>),
}

/// A function of the formula language (opaque outside this module).
#[derive(Clone, Copy, Debug)]
pub struct FunId(Fun);

struct Parser {
    s: Vec<char>,
    i: usize,
    depth: usize,
}

type Parsed = Result<Expr, String>;

impl Parser {
    fn peek(&mut self) -> Option<char> {
        while self.s.get(self.i).is_some_and(|c| c.is_whitespace()) {
            self.i += 1;
        }
        self.s.get(self.i).copied()
    }
    fn eat(&mut self, c: char) -> bool {
        let yes = self.peek() == Some(c);
        self.i += usize::from(yes);
        yes
    }
    fn sum(&mut self) -> Parsed {
        self.depth += 1;
        if self.depth > 60 {
            return Err("too deeply nested".into());
        }
        let mut l = self.product()?;
        while let Some(c @ ('+' | '-')) = self.peek() {
            self.i += 1;
            l = Expr::Op(c, l.into(), self.product()?.into());
        }
        self.depth -= 1;
        Ok(l)
    }
    fn product(&mut self) -> Parsed {
        let mut l = self.unary()?;
        while let Some(c @ ('*' | '/')) = self.peek() {
            self.i += 1;
            l = Expr::Op(c, l.into(), self.unary()?.into());
        }
        Ok(l)
    }
    fn unary(&mut self) -> Parsed {
        let mut negative = false;
        while let Some(c @ ('-' | '+')) = self.peek() {
            self.i += 1;
            negative ^= c == '-';
        }
        let l = self.atom()?;
        let l = if self.eat('^') {
            self.depth += 1;
            if self.depth > 60 {
                return Err("too deeply nested".into());
            }
            let r = self.unary()?; // right to left: 2^3^2 = 2^9
            self.depth -= 1;
            Expr::Op('^', l.into(), r.into())
        } else {
            l
        };
        Ok(if negative { Expr::Op('-', Expr::Num(0.0).into(), l.into()) } else { l })
    }
    fn atom(&mut self) -> Parsed {
        let start = match self.peek() {
            Some('(') => {
                self.i += 1;
                let e = self.sum()?;
                return if self.eat(')') { Ok(e) } else { Err("missing `)`".into()) };
            }
            Some(_) => self.i,
            None => return Err("it ends too early".into()),
        };
        let c = self.s[start];
        if c.is_ascii_digit() || c == '.' {
            while self.s.get(self.i).is_some_and(|c| {
                c.is_ascii_digit()
                    || *c == '.'
                    || (matches!(c, 'e' | 'E')
                        && self.s.get(self.i + 1).is_some_and(|d| d.is_ascii_digit() || *d == '-'))
                    || (*c == '-' && matches!(self.s[self.i - 1], 'e' | 'E'))
            }) {
                self.i += 1;
            }
            let t: String = self.s[start..self.i].iter().collect();
            return t.parse().map(Expr::Num).map_err(|_| format!("`{t}` is not a number"));
        }
        if !c.is_alphabetic() {
            return Err(format!("unexpected `{c}`"));
        }
        while self.s.get(self.i).is_some_and(|c| c.is_alphanumeric()) {
            self.i += 1;
        }
        let name: String = self.s[start..self.i].iter().collect::<String>().to_lowercase();
        if self.eat('(') {
            let Some((_, f)) = FUNS.iter().find(|f| f.0 == name) else {
                let all: Vec<&str> = FUNS.iter().map(|f| f.0).collect();
                return Err(format!("unknown function `{name}`; use {}", all.join(", ")));
            };
            let e = self.sum()?;
            return match self.eat(')') {
                true => Ok(Expr::Call(FunId(*f), e.into())),
                false => Err("missing `)`".into()),
            };
        }
        match name.as_str() {
            "x" | "t" => Ok(Expr::Var(0)),
            "y" => Ok(Expr::Var(1)),
            "z" => Ok(Expr::Var(2)),
            "pi" => Ok(Expr::Num(std::f64::consts::PI)),
            "e" => Ok(Expr::Num(std::f64::consts::E)),
            _ => Err(format!("unknown name `{name}`; variables are x, y, z and t")),
        }
    }
}

/// Parse a formula; the error says what is wrong with it.
pub fn parse(s: &str) -> Parsed {
    let fail = |e| format!("can't read the formula `{s}`: {e}");
    if s.len() > 1000 {
        return Err("the formula is longer than 1000 characters".into());
    }
    let mut p = Parser { s: s.replace("**", "^").chars().collect(), i: 0, depth: 0 };
    let e = p.sum().map_err(fail)?;
    match p.peek() {
        None => Ok(e),
        Some(c) => Err(fail(format!("unexpected `{c}`"))),
    }
}

impl Expr {
    /// None if a variable has no value.
    fn dual(&self, at: &[Dual]) -> Option<Dual> {
        Some(match self {
            Expr::Num(v) => Dual::new(*v),
            Expr::Var(i) => *at.get(*i)?,
            Expr::Call(f, e) => e.dual(at)?.apply(f.0),
            Expr::Op(c, l, r) => {
                let (l, r) = (l.dual(at)?, r.dual(at)?);
                match c {
                    '+' => l.add(r, 1.0),
                    '-' => l.add(r, -1.0),
                    '*' => l.mul(r),
                    '/' => l.mul(r.chain(1.0 / r.v, -1.0 / (r.v * r.v), 2.0 / r.v.powi(3))),
                    _ => l.pow(r),
                }
            }
        })
    }

    fn at(&self, p: &[f64]) -> f64 {
        let mut d = [Dual::new(0.0); 3];
        p.iter().zip(&mut d).for_each(|(v, d)| d.v = *v);
        self.dual(&d[..p.len().min(3)]).map_or(f64::NAN, |d| d.v)
    }

    /// Value, derivative by variable `i`, and second derivative by `i`, `j`.
    fn partial(&self, p: &[f64], i: usize, j: usize) -> Option<(f64, f64, f64)> {
        let mut d: Vec<Dual> = p.iter().map(|v| Dual::new(*v)).collect();
        d.get_mut(i)?.a = 1.0;
        d.get_mut(j)?.b = 1.0;
        let r = self.dual(&d)?;
        Some((r.v, r.a, r.ab))
    }

    fn grad(&self, p: &[f64]) -> Option<Vector> {
        (0..p.len()).map(|i| Some(self.partial(p, i, i)?.1)).collect()
    }

    /// Taylor coefficients at `x`, up to power `n`.
    fn series(&self, x: f64, n: usize) -> Option<Vector> {
        let constant = |v: f64| {
            let mut c = vec![0.0; n + 1];
            c[0] = v;
            c
        };
        let mul = |a: &[f64], b: &[f64]| -> Vector {
            (0..=n).map(|k| (0..=k).map(|i| a[i] * b[k - i]).sum()).collect()
        };
        let div = |a: &[f64], b: &[f64]| -> Vector {
            let mut q = vec![0.0; n + 1];
            for k in 0..=n {
                let s: f64 = (1..=k).map(|i| b[i] * q[k - i]).sum();
                q[k] = (a[k] - s) / b[0];
            }
            q
        };
        // integral of g * u' starting at c0
        let from = |c0: f64, g: &dyn Fn(&[f64]) -> Vector, u: &[f64]| {
            let mut r = constant(c0);
            for k in 1..=n {
                let g = g(&r);
                r[k] = (1..=k).map(|i| i as f64 * u[i] * g[k - i]).sum::<f64>() / k as f64;
            }
            r
        };
        let exp = |u: &[f64]| from(u[0].exp(), &|r| r.to_vec(), u);
        let ln = |u: &[f64]| from(u[0].ln(), &|_| div(&constant(1.0), u), u);
        // (sin, cos) or (sinh, cosh), which depend on each other
        let pair = |u: &[f64], s0: f64, c0: f64, sign: f64| {
            let (mut s, mut c) = (constant(s0), constant(c0));
            for k in 1..=n {
                let d =
                    |g: &[f64]| (1..=k).map(|i| i as f64 * u[i] * g[k - i]).sum::<f64>() / k as f64;
                (s[k], c[k]) = (d(&c), sign * d(&s));
            }
            (s, c)
        };
        let power = |u: &[f64], p: f64| -> Vector {
            if p.fract() == 0.0 && (0.0..=1000.0).contains(&p) {
                return (0..p as usize).fold(constant(1.0), |r, _| mul(&r, u));
            }
            exp(&ln(u).iter().map(|v| v * p).collect::<Vector>())
        };
        Some(match self {
            Expr::Num(v) => constant(*v),
            Expr::Var(0) => {
                let mut c = constant(x);
                if n > 0 {
                    c[1] = 1.0;
                }
                c
            }
            Expr::Var(_) => return None,
            Expr::Op(c, l, r) => {
                let (l, r) = (l.series(x, n)?, r.series(x, n)?);
                match c {
                    '+' => l.iter().zip(&r).map(|(a, b)| a + b).collect(),
                    '-' => l.iter().zip(&r).map(|(a, b)| a - b).collect(),
                    '*' => mul(&l, &r),
                    '/' => div(&l, &r),
                    _ if r[1..].iter().all(|v| *v == 0.0) => power(&l, r[0]),
                    _ => exp(&mul(&r, &ln(&l))),
                }
            }
            Expr::Call(f, e) => {
                let u = e.series(x, n)?;
                let v = u[0];
                let scaled = |s: Vector, k: f64| s.iter().map(|x| x * k).collect::<Vector>();
                // 1 / sqrt(1 - u^2)
                let arc = |sign: f64, c0: f64| {
                    let mut w = scaled(mul(&u, &u), -1.0);
                    w[0] += 1.0;
                    let g = scaled(power(&w, -0.5), sign);
                    from(c0, &|_| g.clone(), &u)
                };
                match f.0 {
                    Fun::Exp => exp(&u),
                    Fun::Ln => ln(&u),
                    Fun::Log10 => scaled(ln(&u), std::f64::consts::LOG10_E),
                    Fun::Sqrt => power(&u, 0.5),
                    Fun::Sin => pair(&u, v.sin(), v.cos(), -1.0).0,
                    Fun::Cos => pair(&u, v.sin(), v.cos(), -1.0).1,
                    Fun::Tan => {
                        let (s, c) = pair(&u, v.sin(), v.cos(), -1.0);
                        div(&s, &c)
                    }
                    Fun::Sinh => pair(&u, v.sinh(), v.cosh(), 1.0).0,
                    Fun::Cosh => pair(&u, v.sinh(), v.cosh(), 1.0).1,
                    Fun::Tanh => {
                        let (s, c) = pair(&u, v.sinh(), v.cosh(), 1.0);
                        div(&s, &c)
                    }
                    Fun::Asin => arc(1.0, v.asin()),
                    Fun::Acos => arc(-1.0, v.acos()),
                    Fun::Atan => {
                        let mut w = mul(&u, &u);
                        w[0] += 1.0;
                        from(v.atan(), &|_| div(&constant(1.0), &w), &u)
                    }
                    Fun::Abs if v != 0.0 => scaled(u, v.signum()),
                    Fun::Abs => return None,
                }
            }
        })
    }
}

/// Nodes and weights of the 15-point Kronrod rule, and the weights of the
/// 7-point Gauss rule inside it, on -1..1 (the positive half).
#[allow(clippy::excessive_precision)]
const KRONROD: [(f64, f64, f64); 8] = [
    (0.991_455_371_120_812_6, 0.022_935_322_010_529_224, 0.0),
    (0.949_107_912_342_758_5, 0.063_092_092_629_978_56, 0.129_484_966_168_869_7),
    (0.864_864_423_359_769_1, 0.104_790_010_322_250_19, 0.0),
    (0.741_531_185_599_394_4, 0.140_653_259_715_525_92, 0.279_705_391_489_276_64),
    (0.586_087_235_467_691_1, 0.169_004_726_639_267_9, 0.0),
    (0.405_845_151_377_397_2, 0.190_350_578_064_785_4, 0.381_830_050_505_118_93),
    (0.207_784_955_007_898_47, 0.204_432_940_075_298_9, 0.0),
    (0.0, 0.209_482_141_084_727_82, 0.417_959_183_673_469_4),
];

/// (integral, estimated error)
fn kronrod(f: &dyn Fn(f64) -> f64, a: f64, b: f64) -> (f64, f64) {
    let (m, h) = ((a + b) / 2.0, (b - a) / 2.0);
    let (mut k, mut g) = (0.0, 0.0);
    for (x, wk, wg) in KRONROD {
        let v = if x == 0.0 { f(m) } else { f(m - h * x) + f(m + h * x) };
        k += wk * v;
        g += wg * v;
    }
    (k * h, ((k - g) * h).abs())
}

/// Adaptive integral; the limits may be infinite. None if it doesn't settle.
pub fn integrate(f: &dyn Fn(f64) -> f64, a: f64, b: f64) -> Option<f64> {
    if a.is_nan() || b.is_nan() {
        return None;
    }
    if a > b {
        return integrate(f, b, a).map(|v| -v);
    }
    if a == b {
        return Some(0.0);
    }
    if a.is_infinite() || b.is_infinite() {
        // x = t / (1 - t^2) maps -1..1 to the whole line
        let to = |x: f64| match x {
            f64::NEG_INFINITY => -1.0,
            f64::INFINITY => 1.0,
            0.0 => 0.0,
            x => ((1.0 + 4.0 * x * x).sqrt() - 1.0) / (2.0 * x),
        };
        let g = |t: f64| {
            let w = 1.0 - t * t;
            let v = f(t / w) * (1.0 + t * t) / (w * w);
            // the tail of e^-x is 0, not 0 * infinity
            if w < 1e-9 && !v.is_finite() {
                0.0
            } else {
                v
            }
        };
        return integrate(&g, to(a), to(b));
    }
    let mut parts = vec![(a, b, kronrod(f, a, b))];
    for _ in 0..500 {
        let sum: f64 = parts.iter().map(|p| p.2 .0).sum();
        let err: f64 = parts.iter().map(|p| p.2 .1).sum();
        if !sum.is_finite() {
            return None;
        }
        if err <= 1e-10 * sum.abs().max(1e-3) {
            return Some(sum);
        }
        let i = (0..parts.len()).max_by(|i, j| parts[*i].2 .1.total_cmp(&parts[*j].2 .1))?;
        let (a, b, _) = parts.swap_remove(i);
        let m = (a + b) / 2.0;
        parts.push((a, m, kronrod(f, a, m)));
        parts.push((m, b, kronrod(f, m, b)));
    }
    let sum: f64 = parts.iter().map(|p| p.2 .0).sum();
    let err: f64 = parts.iter().map(|p| p.2 .1).sum();
    (err <= 1e-5 * sum.abs().max(1e-3)).then_some(sum)
}

/// Four panels of the Kronrod rule: for the inner integrals.
fn panels(f: &dyn Fn(f64) -> f64, a: f64, b: f64) -> f64 {
    let h = (b - a) / 4.0;
    (0..4).map(|i| kronrod(f, a + h * i as f64, a + h * (i + 1) as f64).0).sum()
}

fn root(f: &dyn Fn(f64) -> f64, mut a: f64, mut b: f64) -> Option<f64> {
    let (mut fa, fb) = (f(a), f(b));
    if fa == 0.0 || fb == 0.0 {
        return Some(if fa == 0.0 { a } else { b });
    }
    if fa.is_nan() || fb.is_nan() || fa.signum() == fb.signum() {
        return None;
    }
    for _ in 0..200 {
        let m = (a + b) / 2.0;
        let fm = f(m);
        if fm == 0.0 || m == a || m == b {
            return Some(m);
        }
        if fa * fm < 0.0 {
            b = m;
        } else {
            (a, fa) = (m, fm);
        }
    }
    Some((a + b) / 2.0)
}

/// Golden-section search, after a scan for the lowest region.
fn minimum(f: &dyn Fn(f64) -> f64, a: f64, b: f64) -> Option<f64> {
    if a >= b || !(b - a).is_finite() {
        return None;
    }
    let x = |i: usize| a + (b - a) * i as f64 / 200.0;
    let best =
        (0..=200).filter(|i| f(x(*i)).is_finite()).min_by(|i, j| f(x(*i)).total_cmp(&f(x(*j))))?;
    let (mut lo, mut hi) = (x(best.saturating_sub(1)), x((best + 1).min(200)));
    let g = (5f64.sqrt() - 1.0) / 2.0;
    for _ in 0..100 {
        let (c, d) = (hi - g * (hi - lo), lo + g * (hi - lo));
        if f(c) < f(d) {
            hi = d;
        } else {
            lo = c;
        }
    }
    Some((lo + hi) / 2.0)
}

/// Limit from one side, by extrapolation. None if it doesn't settle.
fn limit(f: &dyn Fn(f64) -> f64, x: f64, side: f64) -> Option<f64> {
    let y: Vector = (2..14)
        .map(|k| {
            let h = 0.5f64.powi(k);
            f(if x.is_infinite() { x.signum() / h } else { x + side * h })
        })
        .collect();
    let mut t = y;
    let mut best: Option<(f64, f64)> = None;
    for k in 1..6 {
        let q = 2f64.powi(k);
        t = t.windows(2).map(|w| (q * w[1] - w[0]) / (q - 1.0)).collect();
        let n = t.len();
        let e = (t[n - 1] - t[n - 2]).abs();
        if e.is_finite() && best.is_none_or(|b| e < b.0) {
            best = Some((e, t[n - 1]));
        }
    }
    best.filter(|(e, v)| *e < 1e-6 * v.abs().max(1.0)).map(|b| b.1)
}

fn num(x: f64) -> Option<Val> {
    Some(Val::Num(x))
}

fn ex(v: &Val) -> Option<Expr> {
    parse(v.text()).ok()
}

fn exs(v: &Val) -> Option<Vec<Expr>> {
    let Val::Texts(t) = v else { return None };
    (!t.is_empty()).then(|| t.iter().map(|s| parse(s).ok()).collect())?
}

fn point(v: &Val) -> Option<&[f64]> {
    (1..=3).contains(&v.vec().len()).then(|| v.vec())
}

/// Jacobian: one row per component of the field.
fn jacobian(a: &[Val]) -> Option<Vec<Vector>> {
    let p = point(&a[1])?;
    exs(&a[0])?.iter().map(|e| e.grad(p)).collect()
}

/// Position, velocity and acceleration of a curve.
fn motion(c: &[Expr], t: f64) -> Option<(Vector, Vector, Vector)> {
    let mut out = (vec![], vec![], vec![]);
    for e in c {
        let (x, v, a) = e.partial(&[t], 0, 0)?;
        out.0.push(x);
        out.1.push(v);
        out.2.push(a);
    }
    Some(out)
}

pub fn polyval(c: &[f64], x: f64) -> f64 {
    c.iter().rev().fold(0.0, |s, c| s * x + c)
}

/// x (increasing) and y of the same length.
fn xy<'a>(y: &'a Val, x: &'a Val) -> Option<(&'a [f64], &'a [f64])> {
    let (x, y) = (x.vec(), y.vec());
    (x.len() == y.len() && x.len() > 1 && x.windows(2).all(|w| w[0] < w[1])).then_some((x, y))
}

pub const FUNCTIONS: &[Function] = &[
    f!(C, "evaluate", ["f": Text, "p": Vec], [], Num, "Value of a formula in x, y, z: evaluate('x^2 + sin(y)', [1, 2])", |a| num(ex(&a[0])?.at(a[1].vec()))),
    f!(C, "deriv", ["f": Text, "x": Num, "order": Num], [1.0], Num, "Derivative of a formula at x, exact: deriv('x^2 * ln(x)', 2)", |a| {
        let (x, n) = (a[1].num(), a[2].num());
        if !(0.0..=50.0).contains(&n) { return None; }
        let e = ex(&a[0])?;
        if n == 1.0 { return num(e.partial(&[x], 0, 0)?.1); }
        num(e.series(x, n as usize)?[n as usize] * (1..=n as usize).map(|i| i as f64).product::<f64>())
    }),
    f!(C, "limit_of", ["f": Text, "x": Num, "side": Num], [0.0], Num, "Limit at x, which may be 'Infinity'; side -1 = from below, 1 = from above. NULL if there is none", |a| {
        let (e, x, s) = (ex(&a[0])?, a[1].num(), a[2].num());
        let g = |v: f64| e.at(&[v]);
        if x.is_infinite() || s != 0.0 { return num(limit(&g, x, s.signum())?); }
        let (l, r) = (limit(&g, x, -1.0)?, limit(&g, x, 1.0)?);
        ((l - r).abs() < 1e-5 * l.abs().max(1.0)).then(|| Val::Num((l + r) / 2.0))
    }),
    f!(C, "find_root", ["f": Text, "a": Num, "b": Num], [], Num, "x in a..b where the formula is 0; it must change sign", |a| { let e = ex(&a[0])?; num(root(&|x| e.at(&[x]), a[1].num(), a[2].num())?) }),
    f!(C, "find_minimum", ["f": Text, "a": Num, "b": Num], [], Num, "x in a..b where the formula is lowest", |a| { let e = ex(&a[0])?; num(minimum(&|x| e.at(&[x]), a[1].num(), a[2].num())?) }),
    f!(C, "find_maximum", ["f": Text, "a": Num, "b": Num], [], Num, "x in a..b where the formula is highest", |a| { let e = ex(&a[0])?; num(minimum(&|x| -e.at(&[x]), a[1].num(), a[2].num())?) }),
    f!(C, "integral_of", ["f": Text, "a": Num, "b": Num], [], Num, "Definite integral; the limits may be 'Infinity'. NULL if it diverges", |a| { let e = ex(&a[0])?; num(integrate(&|x| e.at(&[x]), a[1].num(), a[2].num())?) }),
    f!(C, "taylor", ["f": Text, "x": Num, "n": Num], [5.0], Vec, "Taylor coefficients at x, lowest power first, for polyval(c, dx)", |a| {
        let n = a[2].num();
        if !(0.0..=50.0).contains(&n) { return None; }
        Some(Val::Vec(ex(&a[0])?.series(a[1].num(), n as usize)?))
    }),
    f!(C, "series_sum", ["f": Text, "a": Num, "b": Num], [], Num, "Sum over the whole numbers x = a..b", |a| {
        let (e, lo, hi) = (ex(&a[0])?, a[1].num().ceil(), a[2].num().floor());
        if !(0.0..=1e7).contains(&(hi - lo)) { return None; }
        num((0..=(hi - lo) as u64).map(|i| e.at(&[lo + i as f64])).sum())
    }),
    f!(C, "ode_solve", ["f": Text, "x0": Num, "y0": Num, "x1": Num, "steps": Num], [1000.0], Num, "y(x1) for y' = f(x, y) with y(x0) = y0 (Runge-Kutta)", |a| {
        let (e, mut x, mut y, n) = (ex(&a[0])?, a[1].num(), a[2].num(), a[4].num());
        if !(1.0..=1e6).contains(&n) { return None; }
        let (x0, h) = (x, (a[3].num() - x) / n.floor());
        for i in 0..n as usize {
            let g = |x, y| e.at(&[x, y]);
            let k1 = g(x, y);
            let k2 = g(x + h / 2.0, y + h / 2.0 * k1);
            let k3 = g(x + h / 2.0, y + h / 2.0 * k2);
            y += h / 6.0 * (k1 + 2.0 * k2 + 2.0 * k3 + g(x + h, y + h * k3));
            x = x0 + h * (i + 1) as f64;
        }
        num(y)
    }),
    f!(C, "gradient_at", ["f": Text, "p": Vec], [], Vec, "Gradient at the point [x, y, z]", |a| Some(Val::Vec(ex(&a[0])?.grad(point(&a[1])?)?))),
    f!(C, "directional_derivative", ["f": Text, "p": Vec, "direction": Vec], [], Num, "Slope at p in a direction (any length)", |a| {
        let (p, u) = (point(&a[1])?, a[2].vec());
        (u.len() == p.len()).then_some(())?;
        num(dot(&ex(&a[0])?.grad(p)?, u) / norm(u))
    }),
    f!(C, "hessian_at", ["f": Text, "p": Vec], [], Mat, "Second derivatives; their eigenvalues tell a minimum (all > 0) from a saddle", |a| {
        let (e, p) = (ex(&a[0])?, point(&a[1])?);
        let row = |i| (0..p.len()).map(|j| Some(e.partial(p, i, j)?.2)).collect::<Option<Vector>>();
        Some(Val::Mat((0..p.len()).map(row).collect::<Option<_>>()?))
    }),
    f!(C, "laplacian", ["f": Text, "p": Vec], [], Num, "Sum of the second derivatives", |a| {
        let (e, p) = (ex(&a[0])?, point(&a[1])?);
        num((0..p.len()).map(|i| e.partial(p, i, i).map(|d| d.2)).sum::<Option<f64>>()?)
    }),
    f!(C, "jacobian", ["field": Texts, "p": Vec], [], Mat, "Derivatives of a vector field: jacobian(['x*y', 'x^2'], [1, 2])", |a| Some(Val::Mat(jacobian(a)?))),
    f!(C, "divergence", ["field": Texts, "p": Vec], [], Num, "Divergence of a vector field", |a| {
        let j = jacobian(a)?;
        (j.len() == j[0].len()).then(|| Val::Num((0..j.len()).map(|i| j[i][i]).sum()))
    }),
    f!(C, "curl", ["field": Texts, "p": Vec], [], Vec, "Curl of a vector field with 3 components", |a| {
        let j = jacobian(a)?;
        (j.len() == 3 && j[0].len() == 3).then(|| Val::Vec(vec![j[2][1] - j[1][2], j[0][2] - j[2][0], j[1][0] - j[0][1]]))
    }),
    f!(C, "arc_length", ["curve": Texts, "a": Num, "b": Num], [], Num, "Length of a curve: arc_length(['cos(t)', 'sin(t)'], 0, 1)", |a| {
        let c = exs(&a[0])?;
        num(integrate(&|t| motion(&c, t).map_or(f64::NAN, |m| norm(&m.1)), a[1].num(), a[2].num())?)
    }),
    f!(C, "curvature_at", ["curve": Texts, "t": Num], [], Num, "Curvature of a curve at t (1 / radius)", |a| {
        let (_, v, w) = motion(&exs(&a[0])?, a[1].num())?;
        let (vv, ww, vw) = (dot(&v, &v), dot(&w, &w), dot(&v, &w));
        num((vv * ww - vw * vw).max(0.0).sqrt() / vv.powf(1.5))
    }),
    f!(C, "line_integral", ["field": Texts, "curve": Texts, "a": Num, "b": Num], [], Num, "Work of a vector field along a curve in t", |a| {
        let (f, c) = (exs(&a[0])?, exs(&a[1])?);
        if f.len() != c.len() || c.len() > 3 { return None; }
        let g = |t| motion(&c, t).map_or(f64::NAN, |(x, v, _)| f.iter().zip(&v).map(|(f, v)| f.at(&x) * v).sum());
        num(integrate(&g, a[2].num(), a[3].num())?)
    }),
    f!(C, "double_integral", ["f": Text, "x0": Num, "x1": Num, "y0": Text, "y1": Text], [], Num, "Over x0..x1 and y0..y1, which may depend on x: double_integral('x*y', 0, 1, '0', 'x')", |a| {
        let (f, lo, hi) = (ex(&a[0])?, ex(&a[3])?, ex(&a[4])?);
        let inner = |x: f64| panels(&|y| f.at(&[x, y]), lo.at(&[x]), hi.at(&[x]));
        num(integrate(&inner, a[1].num(), a[2].num())?)
    }),
    f!(C, "triple_integral", ["f": Text, "x0": Num, "x1": Num, "y0": Text, "y1": Text, "z0": Text, "z1": Text], [], Num, "Also over z0..z1, which may depend on x and y", |a| {
        let (f, y0, y1) = (ex(&a[0])?, ex(&a[3])?, ex(&a[4])?);
        let (z0, z1) = (ex(&a[5])?, ex(&a[6])?);
        let inner = |x: f64| panels(&|y| panels(&|z| f.at(&[x, y, z]), z0.at(&[x, y]), z1.at(&[x, y])), y0.at(&[x]), y1.at(&[x]));
        num(panels(&inner, a[1].num(), a[2].num()))
    }),
    f!(S, "gradient", ["y": Vec, "x": Vec], [], Vec, "Slope at every sample (as NumPy)", |a| {
        let (x, y) = xy(&a[0], &a[1])?;
        let n = x.len();
        let slope = |i: usize, j: usize| (y[j] - y[i]) / (x[j] - x[i]);
        Some(Val::Vec((0..n).map(|i| {
            if i == 0 { return slope(0, 1); }
            if i == n - 1 { return slope(n - 2, n - 1); }
            let (l, r) = (x[i] - x[i - 1], x[i + 1] - x[i]);
            (slope(i, i + 1) * l + slope(i - 1, i) * r) / (l + r)
        }).collect()))
    }),
    f!(S, "trapezoid", ["y": Vec, "x": Vec], [], Num, "Integral of samples", |a| { let (x, y) = xy(&a[0], &a[1])?; num((1..x.len()).map(|i| (y[i] + y[i - 1]) / 2.0 * (x[i] - x[i - 1])).sum()) }),
    f!(S, "cumulative_trapezoid", ["y": Vec, "x": Vec], [], Vec, "Running integral of samples, from 0", |a| {
        let (x, y) = xy(&a[0], &a[1])?;
        let mut s = 0.0;
        Some(Val::Vec((0..x.len()).map(|i| { if i > 0 { s += (y[i] + y[i - 1]) / 2.0 * (x[i] - x[i - 1]); } s }).collect()))
    }),
    f!(S, "interp", ["x": Num, "xs": Vec, "ys": Vec], [], Num, "Linear interpolation; NULL outside", |a| {
        let ((xs, ys), x) = (xy(&a[2], &a[1])?, a[0].num());
        if !(xs[0]..=xs[xs.len() - 1]).contains(&x) { return None; }
        let i = xs.partition_point(|v| *v < x).max(1);
        num(ys[i - 1] + (ys[i] - ys[i - 1]) * (x - xs[i - 1]) / (xs[i] - xs[i - 1]))
    }),
    f!(S, "polyfit", ["x": Vec, "y": Vec, "degree": Num], [1.0], Vec, "Polynomial by least squares, lowest power first", |a| {
        let (x, y, d) = (a[0].vec(), a[1].vec(), a[2].num());
        if x.len() != y.len() || !(0.0..=20.0).contains(&d) || x.len() <= d as usize { return None; }
        let rows: Vec<Vector> = x.iter().map(|x| (0..=d as i32).map(|k| x.powi(k)).collect()).collect();
        Some(Val::Vec(lstsq(&rows, y)?))
    }),
    f!(S, "polyval", ["c": Vec, "x": Num], [], Num, "Value of the polynomial c[1] + c[2] x + c[3] x^2 ...", |a| num(polyval(a[0].vec(), a[1].num()))),
    f!(S, "poly_derivative", ["c": Vec], [], Vec, "Coefficients of the derivative", |a| Some(Val::Vec(a[0].vec().iter().enumerate().skip(1).map(|(i, c)| i as f64 * c).collect()))),
    f!(S, "poly_integral", ["c": Vec], [], Vec, "Coefficients of the antiderivative, constant 0", |a| Some(Val::Vec(std::iter::once(0.0).chain(a[0].vec().iter().enumerate().map(|(i, c)| c / (i + 1) as f64)).collect()))),
    f!(S, "poly_roots", ["c": Vec], [], Vec, "Real roots, smallest first", |a| {
        let mut c = a[0].vec().to_vec();
        while c.last() == Some(&0.0) { c.pop(); }
        let n = c.len().checked_sub(1).filter(|n| (1..=50).contains(n))?;
        // eigenvalues of the companion matrix
        let m: Vec<Vector> = (0..n).map(|i| (0..n).map(|j| if j == n - 1 { -c[i] / c[n] } else { f64::from(i == j + 1) }).collect()).collect();
        let mut r: Vector = crate::linalg::eigenvalues(&m)?.into_iter().filter(|(re, im)| im.abs() <= 1e-7 * re.abs().max(1.0)).map(|x| x.0).collect();
        r.sort_by(f64::total_cmp);
        Some(Val::Vec(r))
    }),
];

#[cfg(test)]
mod tests {
    use super::*;
    use std::f64::consts::{E, PI};

    fn t(s: &str) -> Val {
        Val::Text(s.into())
    }
    fn ts(s: &[&str]) -> Val {
        Val::Texts(s.iter().map(|s| s.to_string()).collect())
    }
    fn n(x: f64) -> Val {
        Val::Num(x)
    }
    fn v(x: &[f64]) -> Val {
        Val::Vec(x.to_vec())
    }
    fn run(name: &str, a: &[Val]) -> Option<Val> {
        let f = FUNCTIONS.iter().find(|f| f.name == name).unwrap();
        let mut a = a.to_vec();
        let given = f.defaults.len() - (f.args.len() - a.len());
        a.extend(f.defaults[given..].iter().map(|d| Val::Num(*d)));
        (f.run)(&a).filter(|v| !matches!(v, Val::Num(x) if !x.is_finite()))
    }
    fn is(name: &str, a: &[Val], want: f64) {
        let got = run(name, a).map(|v| v.num());
        let ok = got.is_some_and(|g| (g - want).abs() < 1e-7 * want.abs().max(1.0));
        assert!(ok, "{name}{a:?}: {got:?}, not {want}");
    }
    fn are(name: &str, a: &[Val], want: &[f64]) {
        let got = run(name, a).unwrap();
        let ok = got.vec().iter().zip(want).all(|(a, b)| (a - b).abs() < 1e-7);
        assert!(got.vec().len() == want.len() && ok, "{name}{a:?}: {got:?}, not {want:?}");
    }

    #[test]
    fn formulas() {
        for (f, want) in [
            ("2+3*4", 14.0),
            ("-2^2", -4.0),
            ("2^3^2", 512.0),
            ("2^-1", 0.5),
            ("(1+2)*3/4", 2.25),
            ("1.5e-3*1000", 1.5),
            ("2*pi + e", 2.0 * PI + E),
            ("x**2 - Y", 7.0),
            ("sqrt(abs(-16))", 4.0),
        ] {
            assert!((parse(f).unwrap().at(&[3.0, 2.0]) - want).abs() < 1e-12, "{f}");
        }
        for (f, want) in [
            ("2 +", "ends too early"),
            ("sin(x", "missing `)`"),
            ("foo(x)", "unknown function `foo`"),
            ("q + 1", "unknown name `q`"),
            ("2 x", "unexpected `x`"),
        ] {
            assert!(parse(f).unwrap_err().contains(want), "{f}: {:?}", parse(f));
        }
        assert!(parse(&"(".repeat(500)).is_err() && parse(&"-".repeat(500)).is_err());
        assert!(parse(&"2^".repeat(400)).is_err());
    }

    #[test]
    fn calculus_1() {
        is("deriv", &[t("x^2 * ln(x)"), n(2.0)], 4.0 * 2f64.ln() + 2.0);
        is("deriv", &[t("sin(x)"), n(1.0), n(2.0)], -1f64.sin());
        is("deriv", &[t("exp(2*x)"), n(0.0), n(5.0)], 32.0);
        is("deriv", &[t("x^x"), n(2.0)], 4.0 * (2f64.ln() + 1.0));
        is("limit_of", &[t("sin(x)/x"), n(0.0)], 1.0);
        is("limit_of", &[t("(1+1/x)^x"), n(f64::INFINITY)], E);
        assert_eq!(run("limit_of", &[t("abs(x)/x"), n(0.0)]), None);
        is("limit_of", &[t("abs(x)/x"), n(0.0), n(1.0)], 1.0);
        is("find_root", &[t("x^2-2"), n(0.0), n(2.0)], 2f64.sqrt());
        assert_eq!(run("find_root", &[t("x^2+2"), n(0.0), n(2.0)]), None);
        is("evaluate", &[t("x+y*z"), v(&[1.0, 2.0, 3.0])], 7.0);
        let m = run("find_minimum", &[t("(x-1.3)^2"), n(-10.0), n(10.0)]).unwrap().num();
        assert!((m - 1.3).abs() < 1e-6);
    }

    #[test]
    fn every_function_has_the_right_derivatives() {
        for (name, _) in FUNS {
            let e = parse(&format!("{name}(x)")).unwrap();
            let (x, h) = (0.4, 1e-4);
            let y = |d: f64| e.at(&[x + d]);
            let (_, a, b) = e.partial(&[x], 0, 0).unwrap();
            assert!((a - (y(h) - y(-h)) / (2.0 * h)).abs() < 1e-6, "{name}'");
            assert!((b - (y(h) - 2.0 * y(0.0) + y(-h)) / (h * h)).abs() < 1e-5, "{name}''");
            // the series is a second, independent implementation
            let s = e.series(x, 2).unwrap();
            assert!((s[1] - a).abs() < 1e-12 && (2.0 * s[2] - b).abs() < 1e-11, "{name} series");
        }
    }

    #[test]
    fn calculus_2() {
        is("integral_of", &[t("x^2"), n(0.0), n(3.0)], 9.0);
        is("integral_of", &[t("x^2"), n(3.0), n(0.0)], -9.0);
        is("integral_of", &[t("exp(-x^2)"), n(f64::NEG_INFINITY), n(f64::INFINITY)], PI.sqrt());
        is("integral_of", &[t("1/x^2"), n(1.0), n(f64::INFINITY)], 1.0);
        is("integral_of", &[t("1/sqrt(x)"), n(0.0), n(1.0)], 2.0);
        assert_eq!(run("integral_of", &[t("1/x"), n(0.0), n(1.0)]), None, "diverges");
        are("taylor", &[t("exp(x)"), n(0.0), n(4.0)], &[1.0, 1.0, 0.5, 1.0 / 6.0, 1.0 / 24.0]);
        is("arc_length", &[ts(&["cos(t)", "sin(t)"]), n(0.0), n(2.0 * PI)], 2.0 * PI);
        is("series_sum", &[t("1/2^x"), n(0.0), n(60.0)], 2.0);
        is("ode_solve", &[t("y"), n(0.0), n(1.0), n(1.0)], E);
    }

    #[test]
    fn calculus_3() {
        let p = v(&[1.0, 2.0, 3.0]);
        are("gradient_at", &[t("x^2*y + z^3"), p.clone()], &[4.0, 1.0, 27.0]);
        is("directional_derivative", &[t("x*y"), v(&[1.0, 2.0]), v(&[3.0, 4.0])], 2.0);
        let h = run("hessian_at", &[t("x^2*y"), v(&[1.0, 2.0])]).unwrap();
        assert_eq!(h.mat(), [[4.0, 2.0], [2.0, 0.0]]);
        is("laplacian", &[t("x^2+y^2+z^2"), p.clone()], 6.0);
        is("divergence", &[ts(&["x*y", "y*z", "z*x"]), p.clone()], 6.0);
        are("curl", &[ts(&["-y", "x", "0"]), p.clone()], &[0.0, 0.0, 2.0]);
        // the curl of a gradient is 0
        are("curl", &[ts(&["2*x*y", "x^2+z", "y"]), p], &[0.0, 0.0, 0.0]);
        is("curvature_at", &[ts(&["2*cos(t)", "2*sin(t)"]), n(0.7)], 0.5);
        // Green: the work of [-y, x] around a unit circle is twice its area
        let circle = ts(&["cos(t)", "sin(t)"]);
        is("line_integral", &[ts(&["-y", "x"]), circle, n(0.0), n(2.0 * PI)], 2.0 * PI);
        is("double_integral", &[t("x*y"), n(0.0), n(1.0), t("0"), t("x")], 0.125);
        // a tetrahedron x + y + z <= 1
        let lim = [t("0"), t("1-x"), t("0"), t("1-x-y")];
        let mut a = vec![t("1"), n(0.0), n(1.0)];
        a.extend(lim);
        is("triple_integral", &a, 1.0 / 6.0);
    }

    #[test]
    fn samples_and_polynomials() {
        let (x, y) = (v(&[0.0, 1.0, 3.0]), v(&[0.0, 1.0, 9.0]));
        are("gradient", &[y.clone(), x.clone()], &[1.0, 2.0, 4.0]);
        is("trapezoid", &[y.clone(), x.clone()], 10.5);
        is("interp", &[n(2.0), x.clone(), y.clone()], 5.0);
        assert_eq!(run("interp", &[n(4.0), x.clone(), y.clone()]), None);
        are("polyfit", &[x, y, n(2.0)], &[0.0, 0.0, 1.0]);
        are("poly_roots", &[v(&[-6.0, 11.0, -6.0, 1.0])], &[1.0, 2.0, 3.0]);
        are("poly_roots", &[v(&[1.0, 0.0, 1.0])], &[]);
        are("poly_derivative", &[v(&[5.0, 3.0, 2.0])], &[3.0, 4.0]);
        are("poly_integral", &[v(&[3.0, 4.0])], &[0.0, 3.0, 2.0]);
    }
}
