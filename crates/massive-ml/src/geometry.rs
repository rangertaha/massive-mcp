//! Points, planes, rotations and surfaces in three dimensions.

use crate::linalg::{col_means, complete, cov, dot, eigen, f, lstsq, norm};
use std::vec::Vec; // the type; `Kind::Vec` is the value

use crate::sql::{Function, Kind::*, Val, Vector};

const G: &str = "3d";
type P = [f64; 3];

fn p(v: &Val) -> Option<P> {
    v.vec().try_into().ok()
}

fn points(v: &Val) -> Option<Vec<Vector>> {
    let m = complete(v.mat());
    (!m.is_empty() && m[0].len() == 3).then_some(m)
}

fn sub(a: P, b: P) -> P {
    [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
}

fn cross(a: P, b: P) -> P {
    [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]]
}

fn out(v: P) -> Option<Val> {
    v.iter().all(|x| x.is_finite()).then(|| Val::Vec(v.to_vec()))
}

fn num(x: f64) -> Option<Val> {
    Some(Val::Num(x))
}

/// z = c0 + c1 x + c2 y + c3 x^2 + c4 x y + c5 y^2
fn terms(x: f64, y: f64) -> Vector {
    vec![1.0, x, y, x * x, x * y, y * y]
}

/// First and second derivatives of the fitted surface.
fn slopes(a: &[Val]) -> Option<[f64; 5]> {
    let c: [f64; 6] = a[0].vec().try_into().ok()?;
    let (x, y) = (a[1].num(), a[2].num());
    Some([
        c[1] + 2.0 * c[3] * x + c[4] * y,
        c[2] + c[4] * x + 2.0 * c[5] * y,
        2.0 * c[3],
        c[4],
        2.0 * c[5],
    ])
}

pub const FUNCTIONS: &[Function] = &[
    f!(G, "cross_product", ["a": Vec, "b": Vec], [], Vec, "Vector perpendicular to both", |a| out(cross(p(&a[0])?, p(&a[1])?))),
    f!(G, "triple_product", ["a": Vec, "b": Vec, "c": Vec], [], Num, "a . (b x c): signed volume of the box", |a| num(dot(&p(&a[0])?, &cross(p(&a[1])?, p(&a[2])?)))),
    f!(G, "rotate_3d", ["v": Vec, "axis": Vec, "angle": Num], [], Vec, "Rotate around an axis by an angle in radians", |a| {
        let (v, k, t) = (p(&a[0])?, p(&a[1])?, a[2].num());
        let n = norm(&k);
        let k = k.map(|x| x / n);
        let (c, d) = (cross(k, v), dot(&k, &v) * (1.0 - t.cos()));
        out([0, 1, 2].map(|i| v[i] * t.cos() + c[i] * t.sin() + k[i] * d))
    }),
    f!(G, "to_spherical", ["v": Vec], [], Vec, "[x, y, z] to [r, polar angle, azimuth]", |a| {
        let v = p(&a[0])?;
        let r = norm(&v);
        out([r, if r > 0.0 { (v[2] / r).clamp(-1.0, 1.0).acos() } else { 0.0 }, v[1].atan2(v[0])])
    }),
    f!(G, "from_spherical", ["v": Vec], [], Vec, "[r, polar angle, azimuth] to [x, y, z]", |a| {
        let [r, t, f] = p(&a[0])?;
        out([r * t.sin() * f.cos(), r * t.sin() * f.sin(), r * t.cos()])
    }),
    f!(G, "to_cylindrical", ["v": Vec], [], Vec, "[x, y, z] to [radius, angle, z]", |a| { let [x, y, z] = p(&a[0])?; out([x.hypot(y), y.atan2(x), z]) }),
    f!(G, "from_cylindrical", ["v": Vec], [], Vec, "[radius, angle, z] to [x, y, z]", |a| { let [r, f, z] = p(&a[0])?; out([r * f.cos(), r * f.sin(), z]) }),
    f!(G, "triangle_area", ["a": Vec, "b": Vec, "c": Vec], [], Num, "Area of a triangle", |a| { let o = p(&a[0])?; num(norm(&cross(sub(p(&a[1])?, o), sub(p(&a[2])?, o))) / 2.0) }),
    f!(G, "triangle_normal", ["a": Vec, "b": Vec, "c": Vec], [], Vec, "Unit normal of a triangle", |a| {
        let o = p(&a[0])?;
        let c = cross(sub(p(&a[1])?, o), sub(p(&a[2])?, o));
        let n = norm(&c);
        out(c.map(|x| x / n))
    }),
    f!(G, "tetrahedron_volume", ["a": Vec, "b": Vec, "c": Vec, "d": Vec], [], Num, "Volume of a tetrahedron", |a| {
        let o = p(&a[0])?;
        num(dot(&sub(p(&a[1])?, o), &cross(sub(p(&a[2])?, o), sub(p(&a[3])?, o))).abs() / 6.0)
    }),
    f!(G, "centroid", ["points": Mat], [], Vec, "Mean point", |a| { let m = complete(a[0].mat()); (!m.is_empty()).then(|| Val::Vec(col_means(&m))) }),
    f!(G, "path_length", ["points": Mat], [], Num, "Length of the path through the points", |a| {
        let m = complete(a[0].mat());
        num(m.windows(2).map(|w| w[0].iter().zip(&w[1]).map(|(a, b)| (a - b).powi(2)).sum::<f64>().sqrt()).sum())
    }),
    f!(G, "plane_fit", ["points": Mat], [], Vec, "Best plane [a, b, c, d]: a x + b y + c z = d, unit normal", |a| {
        let m = points(&a[0])?;
        if m.len() < 3 { return None; }
        let n = eigen(&cov(&m)?)?.1.pop()?;
        let d = dot(&n, &col_means(&m));
        Some(Val::Vec(vec![n[0], n[1], n[2], d]))
    }),
    f!(G, "plane_distance", ["point": Vec, "plane": Vec], [], Num, "Signed distance of a point to a plane from plane_fit", |a| {
        let (q, l) = (p(&a[0])?, a[1].vec());
        (l.len() == 4).then(|| Val::Num((dot(&q, &l[..3]) - l[3]) / norm(&l[..3])))
    }),
    f!(G, "line_distance", ["point": Vec, "a": Vec, "b": Vec], [], Num, "Distance of a point to the line through a and b", |a| {
        let (q, x, y) = (p(&a[0])?, p(&a[1])?, p(&a[2])?);
        num(norm(&cross(sub(q, x), sub(q, y))) / norm(&sub(y, x)))
    }),
    f!(G, "surface_fit", ["points": Mat], [], Vec, "Quadratic surface z = f(x, y) by least squares; pass the result to surface_*", |a| {
        let m = points(&a[0])?;
        if m.len() < 6 { return None; }
        let x: Vec<Vector> = m.iter().map(|r| terms(r[0], r[1])).collect();
        Some(Val::Vec(lstsq(&x, &m.iter().map(|r| r[2]).collect::<Vector>())?))
    }),
    f!(G, "surface_z", ["surface": Vec, "x": Num, "y": Num], [], Num, "Height of the fitted surface", |a| (a[0].vec().len() == 6).then(|| Val::Num(dot(a[0].vec(), &terms(a[1].num(), a[2].num()))))),
    f!(G, "surface_gradient", ["surface": Vec, "x": Num, "y": Num], [], Vec, "[dz/dx, dz/dy]", |a| { let s = slopes(a)?; Some(Val::Vec(vec![s[0], s[1]])) }),
    f!(G, "surface_curvature", ["surface": Vec, "x": Num, "y": Num], [], Vec, "[Gaussian, mean] curvature", |a| {
        let [x, y, xx, xy, yy] = slopes(a)?;
        let w = 1.0 + x * x + y * y;
        let mean = ((1.0 + x * x) * yy - 2.0 * x * y * xy + (1.0 + y * y) * xx) / (2.0 * w.powf(1.5));
        Some(Val::Vec(vec![(xx * yy - xy * xy) / (w * w), mean]))
    }),
    f!(G, "interpolate_3d", ["points": Mat, "x": Num, "y": Num, "power": Num], [2.0], Num, "z at (x, y) by inverse-distance weighting", |a| {
        let (m, x, y) = (points(&a[0])?, a[1].num(), a[2].num());
        let (mut s, mut w) = (0.0, 0.0);
        for r in &m {
            let d = (r[0] - x).hypot(r[1] - y);
            if d < 1e-12 { return num(r[2]); }
            let k = d.powf(-a[3].num());
            s += k * r[2];
            w += k;
        }
        num(s / w)
    }),
];

#[cfg(test)]
mod tests {
    use super::*;

    fn run(n: &str, a: &[Val]) -> Val {
        (FUNCTIONS.iter().find(|f| f.name == n).unwrap().run)(a).unwrap()
    }
    fn v(x: &[f64]) -> Val {
        Val::Vec(x.to_vec())
    }
    fn close(a: &Val, b: &[f64]) {
        let same = a.vec().iter().zip(b).all(|(x, y)| (x - y).abs() < 1e-9);
        assert!(a.vec().len() == b.len() && same, "{a:?} != {b:?}");
    }

    #[test]
    fn rotations_and_coordinates() {
        let q = std::f64::consts::FRAC_PI_2;
        close(&run("cross_product", &[v(&[1., 0., 0.]), v(&[0., 1., 0.])]), &[0., 0., 1.]);
        close(&run("rotate_3d", &[v(&[1., 0., 0.]), v(&[0., 0., 5.]), Val::Num(q)]), &[0., 1., 0.]);
        let x = [1.5, -2.0, 0.7];
        close(&run("from_spherical", &[run("to_spherical", &[v(&x)])]), &x);
        close(&run("from_cylindrical", &[run("to_cylindrical", &[v(&x)])]), &x);
        let t = [v(&[0., 0., 0.]), v(&[1., 0., 0.]), v(&[0., 1., 0.]), v(&[0., 0., 1.])];
        assert_eq!(run("triangle_area", &t[..3]).num(), 0.5);
        assert!((run("tetrahedron_volume", &t).num() - 1.0 / 6.0).abs() < 1e-12);
    }

    #[test]
    fn planes_and_surfaces() {
        let grid = || (0..5).flat_map(|i| (0..5).map(move |j| (i as f64, j as f64)));
        let plane = grid().map(|(x, y)| vec![x, y, 2.0 * x - y + 3.0]).collect();
        let f = run("plane_fit", &[Val::Mat(plane)]);
        assert!(run("plane_distance", &[v(&[1., 1., 4.]), f]).num().abs() < 1e-9);
        // a paraboloid z = x^2 + y^2 has curvature 4 and 2 at the origin
        let bowl = grid().map(|(x, y)| vec![x, y, x * x + y * y]).collect();
        let s = run("surface_fit", &[Val::Mat(bowl)]);
        let at = |n: &str, x: f64, y: f64| run(n, &[s.clone(), Val::Num(x), Val::Num(y)]);
        assert!((at("surface_z", 1.5, 2.5).num() - 8.5).abs() < 1e-9);
        close(&at("surface_gradient", 1.0, 2.0), &[2.0, 4.0]);
        close(&at("surface_curvature", 0.0, 0.0), &[4.0, 2.0]);
    }
}
