//! Vectors, matrices, eigenvalues and eigenvectors.

use nalgebra::{DMatrix, DVector, SymmetricEigen};

use std::vec::Vec; // the type; `Kind::Vec` is the value

use crate::sql::{Function, Kind::*, Matrix, Val, Vector};

const G: &str = "matrix";
const V: &str = "vector";
const EPS: f64 = 1e-12;

/// None unless the matrix is rectangular, not empty and finite.
fn dm(m: &[Vector]) -> Option<DMatrix<f64>> {
    let c = m.first()?.len();
    if c == 0 || m.iter().any(|r| r.len() != c || r.iter().any(|x| !x.is_finite())) {
        return None;
    }
    Some(DMatrix::from_fn(m.len(), c, |i, j| m[i][j]))
}

fn square(m: &[Vector]) -> Option<DMatrix<f64>> {
    dm(m).filter(|m| m.is_square())
}

fn rows(m: &DMatrix<f64>) -> Matrix {
    m.row_iter().map(|r| r.iter().copied().collect()).collect()
}

fn mat(m: DMatrix<f64>) -> Option<Val> {
    Some(Val::Mat(rows(&m)))
}

fn num(x: f64) -> Option<Val> {
    Some(Val::Num(x))
}

fn vec(v: Vector) -> Option<Val> {
    Some(Val::Vec(v))
}

fn same(a: &[Val]) -> Option<(&[f64], &[f64])> {
    let (x, y) = (a[0].vec(), a[1].vec());
    (x.len() == y.len() && !x.is_empty()).then_some((x, y))
}

pub fn dot(x: &[f64], y: &[f64]) -> f64 {
    x.iter().zip(y).map(|(a, b)| a * b).sum()
}

pub fn norm(x: &[f64]) -> f64 {
    dot(x, x).sqrt()
}

fn is_symmetric(m: &DMatrix<f64>) -> bool {
    let tol = m.amax() * 1e-9;
    m.is_square() && (0..m.nrows()).all(|i| (0..i).all(|j| (m[(i, j)] - m[(j, i)]).abs() <= tol))
}

/// Eigenvalues (largest first) and unit eigenvectors, as rows, of a symmetric
/// matrix. The largest component of each vector is positive.
pub fn eigen(m: &[Vector]) -> Option<(Vector, Matrix)> {
    let m = square(m).filter(is_symmetric)?;
    let e = SymmetricEigen::try_new(m, 1e-15, 10_000)?;
    let mut order: Vec<usize> = (0..e.eigenvalues.len()).collect();
    order.sort_by(|a, b| e.eigenvalues[*b].total_cmp(&e.eigenvalues[*a]));
    let vectors = order.iter().map(|i| {
        let v: Vector = e.eigenvectors.column(*i).iter().copied().collect();
        let big =
            v.iter().copied().fold(0.0f64, |m, x| if x.abs() > m.abs() + EPS { x } else { m });
        if big < 0.0 {
            v.iter().map(|x| -x).collect()
        } else {
            v
        }
    });
    let vectors = vectors.collect();
    Some((order.iter().map(|i| e.eigenvalues[*i]).collect(), vectors))
}

/// Eigenvalues of any square matrix as (real, imaginary), largest real first.
pub(crate) fn eigenvalues(m: &[Vector]) -> Option<Vec<(f64, f64)>> {
    if let Some((v, _)) = eigen(m) {
        return Some(v.into_iter().map(|x| (x, 0.0)).collect());
    }
    let s = nalgebra::Schur::try_new(square(m)?, 1e-15, 10_000)?;
    let mut v: Vec<(f64, f64)> = s.complex_eigenvalues().iter().map(|c| (c.re, c.im)).collect();
    v.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.total_cmp(&a.1)));
    Some(v)
}

/// Rows without missing values.
pub fn complete(m: &[Vector]) -> Matrix {
    let c = m.first().map_or(0, Vec::len);
    let ok = |r: &&Vector| r.len() == c && r.iter().all(|x| x.is_finite());
    m.iter().filter(ok).cloned().collect()
}

pub fn col_means(m: &[Vector]) -> Vector {
    let n = m.len() as f64;
    let c = m.first().map_or(0, Vec::len);
    (0..c).map(|j| m.iter().map(|r| r[j]).sum::<f64>() / n).collect()
}

/// Sample covariance of the columns.
#[allow(clippy::needless_range_loop)] // matrix indices
pub fn cov(m: &[Vector]) -> Option<Matrix> {
    let m = complete(m);
    if m.len() < 2 {
        return None;
    }
    let mu = col_means(&m);
    let k = mu.len();
    let mut c = vec![vec![0.0; k]; k];
    for r in &m {
        for i in 0..k {
            for j in 0..=i {
                c[i][j] += (r[i] - mu[i]) * (r[j] - mu[j]);
            }
        }
    }
    let n = (m.len() - 1) as f64;
    for i in 0..k {
        for j in 0..=i {
            c[i][j] /= n;
            c[j][i] = c[i][j];
        }
    }
    Some(c)
}

fn corr(m: &[Vector]) -> Option<Matrix> {
    let c = cov(m)?;
    let k = c.len();
    let r = |i: usize, j: usize| if i == j { 1.0 } else { c[i][j] / (c[i][i] * c[j][j]).sqrt() };
    Some((0..k).map(|i| (0..k).map(|j| r(i, j)).collect()).collect())
}

/// Least squares `min |A x - b|`.
pub fn lstsq(a: &[Vector], b: &[f64]) -> Option<Vector> {
    let a = dm(a).filter(|a| a.nrows() == b.len())?;
    let svd = a.svd(true, true);
    let tol = svd.singular_values.amax() * 1e-12;
    let x = svd.solve(&DVector::from_column_slice(b), tol).ok()?;
    Some(x.iter().copied().collect())
}

fn solve(a: &[Vector], b: &[f64]) -> Option<Vector> {
    let a = square(a).filter(|a| a.nrows() == b.len())?;
    let x = a.lu().solve(&DVector::from_column_slice(b))?;
    Some(x.iter().copied().collect())
}

/// Weights proportional to inverse(cov) * mu, adding up to 1.
fn weights(c: &[Vector], mu: &[f64]) -> Option<Val> {
    let w = solve(c, mu)?;
    let s: f64 = w.iter().sum();
    (s.abs() > EPS).then(|| Val::Vec(w.iter().map(|x| x / s).collect()))
}

fn svd(m: &[Vector]) -> Option<nalgebra::SVD<f64, nalgebra::Dyn, nalgebra::Dyn>> {
    dm(m)?.try_svd(true, true, 1e-15, 10_000)
}

fn singular(m: &[Vector]) -> Option<Vector> {
    Some(svd(m)?.singular_values.iter().copied().collect())
}

macro_rules! f {
    ($g:expr, $name:literal, [$($a:literal : $k:expr),*], [$($d:literal),*], $ret:expr, $doc:literal, $run:expr) => {
        Function { name: $name, group: $g, args: &[$(($a, $k)),*], defaults: &[$($d),*], ret: $ret, doc: $doc, run: $run }
    };
}
pub(crate) use f;

pub const FUNCTIONS: &[Function] = &[
    // vectors
    f!(V, "vec_dot", ["x": Vec, "y": Vec], [], Num, "Dot product", |a| { let (x, y) = same(a)?; num(dot(x, y)) }),
    f!(V, "vec_norm", ["x": Vec, "p": Num], [2.0], Num, "Length; p = 1 for the sum of absolute values", |a| {
        let p = a[1].num();
        (p >= 1.0).then(|| Val::Num(a[0].vec().iter().map(|x| x.abs().powf(p)).sum::<f64>().powf(1.0 / p)))
    }),
    f!(V, "vec_unit", ["x": Vec], [], Vec, "Scaled to length 1", |a| {
        let n = norm(a[0].vec());
        (n > 0.0).then(|| Val::Vec(a[0].vec().iter().map(|x| x / n).collect()))
    }),
    f!(V, "vec_add", ["x": Vec, "y": Vec], [], Vec, "x + y", |a| { let (x, y) = same(a)?; vec(x.iter().zip(y).map(|(a, b)| a + b).collect()) }),
    f!(V, "vec_sub", ["x": Vec, "y": Vec], [], Vec, "x - y", |a| { let (x, y) = same(a)?; vec(x.iter().zip(y).map(|(a, b)| a - b).collect()) }),
    f!(V, "vec_mul", ["x": Vec, "y": Vec], [], Vec, "Element by element", |a| { let (x, y) = same(a)?; vec(x.iter().zip(y).map(|(a, b)| a * b).collect()) }),
    f!(V, "vec_scale", ["x": Vec, "k": Num], [], Vec, "k * x", |a| vec(a[0].vec().iter().map(|x| x * a[1].num()).collect())),
    f!(V, "vec_cosine", ["x": Vec, "y": Vec], [], Num, "Cosine similarity, -1 to 1", |a| { let (x, y) = same(a)?; num(dot(x, y) / (norm(x) * norm(y))) }),
    f!(V, "vec_angle", ["x": Vec, "y": Vec], [], Num, "Angle in radians", |a| { let (x, y) = same(a)?; num((dot(x, y) / (norm(x) * norm(y))).clamp(-1.0, 1.0).acos()) }),
    f!(V, "vec_distance", ["x": Vec, "y": Vec, "p": Num], [2.0], Num, "Distance; p = 1 for Manhattan", |a| {
        let ((x, y), p) = (same(a)?, a[2].num());
        (p >= 1.0).then(|| Val::Num(x.iter().zip(y).map(|(a, b)| (a - b).abs().powf(p)).sum::<f64>().powf(1.0 / p)))
    }),
    f!(V, "vec_project", ["x": Vec, "onto": Vec], [], Vec, "Projection of x onto a vector", |a| {
        let (x, y) = same(a)?;
        let k = dot(x, y) / dot(y, y);
        k.is_finite().then(|| Val::Vec(y.iter().map(|v| v * k).collect()))
    }),
    f!(V, "vec_sum", ["x": Vec], [], Num, "Sum", |a| num(a[0].vec().iter().sum())),
    f!(V, "vec_mean", ["x": Vec], [], Num, "Mean", |a| num(crate::nn::mean(a[0].vec()))),
    f!(V, "vec_stddev", ["x": Vec], [], Num, "Sample standard deviation", |a| {
        let (x, m) = (a[0].vec(), crate::nn::mean(a[0].vec()));
        (x.len() > 1).then(|| Val::Num((x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (x.len() - 1) as f64).sqrt()))
    }),
    f!(V, "vec_argmax", ["x": Vec], [], Num, "Position of the largest element, from 1", |a| {
        a[0].vec().iter().enumerate().filter(|x| x.1.is_finite()).max_by(|x, y| x.1.total_cmp(y.1).then(y.0.cmp(&x.0))).map(|x| Val::Num(x.0 as f64 + 1.0))
    }),
    f!(V, "vec_outer", ["x": Vec, "y": Vec], [], Mat, "Outer product", |a| Some(Val::Mat(a[0].vec().iter().map(|x| a[1].vec().iter().map(|y| x * y).collect()).collect()))),
    // matrices
    f!(G, "mat_mul", ["a": Mat, "b": Mat], [], Mat, "Matrix product", |a| {
        let (x, y) = (dm(a[0].mat())?, dm(a[1].mat())?);
        if x.ncols() != y.nrows() { return None; }
        mat(x * y)
    }),
    f!(G, "mat_vec", ["a": Mat, "x": Vec], [], Vec, "Matrix times vector", |a| {
        let (m, x) = (a[0].mat(), a[1].vec());
        m.iter().all(|r| r.len() == x.len()).then(|| Val::Vec(m.iter().map(|r| dot(r, x)).collect()))
    }),
    f!(G, "mat_add", ["a": Mat, "b": Mat], [], Mat, "Sum", |a| {
        let (x, y) = (dm(a[0].mat())?, dm(a[1].mat())?);
        if x.shape() != y.shape() { return None; }
        mat(x + y)
    }),
    f!(G, "mat_scale", ["a": Mat, "k": Num], [], Mat, "k * A", |a| mat(dm(a[0].mat())? * a[1].num())),
    f!(G, "mat_transpose", ["a": Mat], [], Mat, "Transpose", |a| mat(dm(a[0].mat())?.transpose())),
    f!(G, "mat_identity", ["n": Num], [], Mat, "Identity matrix", |a| {
        let n = a[0].num();
        if !(1.0..=1000.0).contains(&n) { return None; }
        mat(DMatrix::identity(n as usize, n as usize))
    }),
    f!(G, "mat_diag", ["x": Vec], [], Mat, "Matrix with x on the diagonal", |a| {
        if a[0].vec().is_empty() || a[0].vec().len() > 1000 { return None; }
        mat(DMatrix::from_diagonal(&DVector::from_column_slice(a[0].vec())))
    }),
    f!(G, "mat_diagonal", ["a": Mat], [], Vec, "Diagonal", |a| vec(dm(a[0].mat())?.diagonal().iter().copied().collect())),
    f!(G, "mat_trace", ["a": Mat], [], Num, "Sum of the diagonal", |a| num(square(a[0].mat())?.trace())),
    f!(G, "mat_det", ["a": Mat], [], Num, "Determinant", |a| num(square(a[0].mat())?.determinant())),
    f!(G, "mat_rank", ["a": Mat], [], Num, "Rank", |a| {
        let s = singular(a[0].mat())?;
        let tol = s.iter().copied().fold(0.0, f64::max) * 1e-10;
        num(s.iter().filter(|x| **x > tol).count() as f64)
    }),
    f!(G, "mat_inverse", ["a": Mat], [], Mat, "Inverse; NULL if singular", |a| {
        let m = square(a[0].mat())?;
        let s = m.singular_values();
        if s.min() <= s.max() * 1e-14 { return None; }
        mat(m.try_inverse()?)
    }),
    f!(G, "mat_pinv", ["a": Mat], [], Mat, "Moore-Penrose pseudo-inverse", |a| {
        let s = svd(a[0].mat())?;
        let tol = s.singular_values.amax() * 1e-12;
        mat(s.pseudo_inverse(tol).ok()?)
    }),
    f!(G, "mat_solve", ["a": Mat, "b": Vec], [], Vec, "x with A x = b", |a| vec(solve(a[0].mat(), a[1].vec())?)),
    f!(G, "mat_lstsq", ["a": Mat, "b": Vec], [], Vec, "Least-squares x for A x = b (regression coefficients)", |a| vec(lstsq(a[0].mat(), a[1].vec())?)),
    f!(G, "mat_norm", ["a": Mat], [], Num, "Frobenius norm", |a| num(dm(a[0].mat())?.norm())),
    f!(G, "mat_condition", ["a": Mat], [], Num, "Condition number", |a| {
        let s = singular(a[0].mat())?;
        num(s.iter().copied().fold(0.0, f64::max) / s.iter().copied().fold(f64::MAX, f64::min))
    }),
    f!(G, "mat_exp", ["a": Mat], [], Mat, "Matrix exponential", |a| mat(square(a[0].mat())?.exp())),
    f!(G, "mat_cholesky", ["a": Mat], [], Mat, "Lower L with L L' = A; NULL unless positive definite", |a| {
        let m = square(a[0].mat()).filter(is_symmetric)?;
        mat(m.cholesky()?.l())
    }),
    // eigenvalues and decompositions
    f!(G, "eigenvalues", ["a": Mat], [], Vec, "Eigenvalues, largest first (real parts if complex)", |a| vec(eigenvalues(a[0].mat())?.iter().map(|x| x.0).collect())),
    f!(G, "eigenvalues_im", ["a": Mat], [], Vec, "Imaginary parts, in the order of eigenvalues()", |a| vec(eigenvalues(a[0].mat())?.iter().map(|x| x.1).collect())),
    f!(G, "eigenvectors", ["a": Mat], [], Mat, "Unit eigenvectors of a symmetric matrix, one per row, in the order of eigenvalues()", |a| Some(Val::Mat(eigen(a[0].mat())?.1))),
    f!(G, "eigenvector", ["a": Mat, "n": Num], [1.0], Vec, "The n-th eigenvector of a symmetric matrix", |a| {
        let n = a[1].num();
        if n < 1.0 { return None; }
        vec(eigen(a[0].mat())?.1.get(n as usize - 1)?.clone())
    }),
    f!(G, "spectral_radius", ["a": Mat], [], Num, "Largest absolute eigenvalue", |a| num(eigenvalues(a[0].mat())?.iter().map(|x| x.0.hypot(x.1)).fold(0.0, f64::max))),
    f!(G, "svd_values", ["a": Mat], [], Vec, "Singular values, largest first", |a| vec(singular(a[0].mat())?)),
    f!(G, "svd_u", ["a": Mat], [], Mat, "U of A = U S V'", |a| mat(svd(a[0].mat())?.u?)),
    f!(G, "svd_vt", ["a": Mat], [], Mat, "V' of A = U S V'", |a| mat(svd(a[0].mat())?.v_t?)),
    f!(G, "qr_q", ["a": Mat], [], Mat, "Q of A = Q R", |a| mat(dm(a[0].mat())?.qr().q())),
    f!(G, "qr_r", ["a": Mat], [], Mat, "R of A = Q R", |a| mat(dm(a[0].mat())?.qr().r())),
    // statistics of observations (one per row)
    f!(G, "col_means", ["rows": Mat], [], Vec, "Mean of each column", |a| { let m = complete(a[0].mat()); (!m.is_empty()).then(|| Val::Vec(col_means(&m))) }),
    f!(G, "cov_matrix", ["rows": Mat], [], Mat, "Covariance of the columns: cov_matrix(array_agg([x, y]))", |a| Some(Val::Mat(cov(a[0].mat())?))),
    f!(G, "corr_matrix", ["rows": Mat], [], Mat, "Correlation of the columns", |a| Some(Val::Mat(corr(a[0].mat())?))),
    f!(G, "pca_variance", ["rows": Mat], [], Vec, "Share of variance per principal component", |a| {
        let v = eigen(&cov(a[0].mat())?)?.0;
        let s: f64 = v.iter().sum();
        vec(v.iter().map(|x| x / s).collect())
    }),
    f!(G, "pca_components", ["rows": Mat], [], Mat, "Principal components, one per row", |a| Some(Val::Mat(eigen(&cov(a[0].mat())?)?.1))),
    f!(G, "pca_scores", ["rows": Mat, "k": Num], [2.0], Mat, "Rows projected on the first k components", |a| {
        let (m, k) = (complete(a[0].mat()), a[1].num().max(1.0) as usize);
        let (mu, e) = (col_means(&m), eigen(&cov(&m)?)?.1);
        let row = |r: &Vector| {
            let d: Vector = r.iter().zip(&mu).map(|(a, b)| a - b).collect();
            e.iter().take(k).map(|v| dot(v, &d)).collect()
        };
        Some(Val::Mat(m.iter().map(row).collect()))
    }),
    f!(G, "mahalanobis", ["x": Vec, "mean": Vec, "cov": Mat], [], Num, "Distance in units of the covariance", |a| {
        let (x, m) = same(a)?;
        let d: Vector = x.iter().zip(m).map(|(a, b)| a - b).collect();
        num(dot(&d, &solve(a[2].mat(), &d)?).sqrt())
    }),
    f!(G, "portfolio_variance", ["weights": Vec, "cov": Mat], [], Num, "w' C w", |a| {
        let (w, c) = (a[0].vec(), a[1].mat());
        (c.len() == w.len() && c.iter().all(|r| r.len() == w.len())).then(|| Val::Num(w.iter().zip(c).map(|(x, r)| x * dot(r, w)).sum()))
    }),
    f!(G, "min_variance_weights", ["cov": Mat], [], Vec, "Fully invested portfolio with the least variance (short sales allowed)", |a| weights(a[0].mat(), &vec![1.0; a[0].mat().len()])),
    f!(G, "max_sharpe_weights", ["cov": Mat, "mean": Vec], [], Vec, "Tangency portfolio (short sales allowed)", |a| weights(a[0].mat(), a[1].vec())),
];

#[cfg(test)]
mod tests {
    use super::*;

    fn near(a: &[Vector], b: &[Vector]) -> bool {
        a.len() == b.len()
            && a.iter().flatten().zip(b.iter().flatten()).all(|(x, y)| (x - y).abs() < 1e-9)
    }

    #[test]
    fn eigenvectors_satisfy_their_definition() {
        let a = vec![vec![4.0, 1.0, 0.5], vec![1.0, 3.0, -0.7], vec![0.5, -0.7, 2.0]];
        let (l, v) = eigen(&a).unwrap();
        assert!(l[0] >= l[1] && l[1] >= l[2]);
        assert!((l.iter().sum::<f64>() - 9.0).abs() < 1e-9, "trace");
        for (l, v) in l.iter().zip(&v) {
            for (row, x) in a.iter().zip(v) {
                assert!((dot(row, v) - l * x).abs() < 1e-9);
            }
            assert!((norm(v) - 1.0).abs() < 1e-9);
        }
        // a rotation has complex eigenvalues and no real eigenvectors
        let r = vec![vec![0.0, -1.0], vec![1.0, 0.0]];
        let e = eigenvalues(&r).unwrap();
        assert!(e[0].0.abs() < 1e-12 && (e[0].1 - 1.0).abs() < 1e-12, "{e:?}");
        assert!(eigen(&r).is_none());
        assert!(eigen(&[vec![1.0, 2.0]]).is_none() && eigen(&[]).is_none());
    }

    #[test]
    fn decompositions_rebuild_the_matrix() {
        let a = vec![vec![2.0, 1.0], vec![1.0, 3.0], vec![0.0, 1.0]];
        let run =
            |n: &str, args: &[Val]| (FUNCTIONS.iter().find(|f| f.name == n).unwrap().run)(args);
        let m = Val::Mat(a.clone());
        let (Some(q), Some(r)) =
            (run("qr_q", std::slice::from_ref(&m)), run("qr_r", std::slice::from_ref(&m)))
        else {
            panic!()
        };
        assert!(near(run("mat_mul", &[q, r]).unwrap().mat(), &a));
        // A pinv(A) A = A
        let p = run("mat_pinv", std::slice::from_ref(&m)).unwrap();
        let ap = run("mat_mul", &[m.clone(), p]).unwrap();
        assert!(near(run("mat_mul", &[ap, m]).unwrap().mat(), &a));
        let singular = Val::Mat(vec![vec![1.0, 2.0], vec![2.0, 4.0]]);
        assert_eq!(run("mat_inverse", std::slice::from_ref(&singular)), None);
        assert_eq!(run("mat_rank", &[singular]), Some(Val::Num(1.0)));
    }
}
