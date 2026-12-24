//! Registration of every function with DataFusion.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Float64Builder, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Float64Type};
use datafusion::common::{exec_err, plan_err, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

use crate::model::Store;

pub type Vector = Vec<f64>;
pub type Matrix = Vec<Vec<f64>>;

/// Type of an argument or a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Num,
    Vec,
    Mat,
    Text,
    Texts,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Val {
    Num(f64),
    Vec(Vector),
    Mat(Matrix),
    Text(String),
    Texts(Vec<String>),
}

impl Val {
    pub fn num(&self) -> f64 {
        match self {
            Val::Num(x) => *x,
            _ => f64::NAN,
        }
    }
    pub fn vec(&self) -> &[f64] {
        match self {
            Val::Vec(v) => v,
            _ => &[],
        }
    }
    pub fn mat(&self) -> &[Vector] {
        match self {
            Val::Mat(m) => m,
            _ => &[],
        }
    }
    pub fn text(&self) -> &str {
        match self {
            Val::Text(s) => s,
            _ => "",
        }
    }
}

/// One SQL function.
#[derive(Clone, Copy)]
pub struct Function {
    pub name: &'static str,
    pub group: &'static str,
    /// Argument names and types; the last `defaults.len()` are optional numbers.
    pub args: &'static [(&'static str, Kind)],
    pub defaults: &'static [f64],
    pub ret: Kind,
    pub doc: &'static str,
    /// None = NULL.
    pub run: fn(&[Val]) -> Option<Val>,
}

impl Function {
    /// `ridge(x matrix, lambda=1)`
    pub fn signature(&self) -> String {
        let required = self.args.len() - self.defaults.len();
        let args = self.args.iter().enumerate().map(|(i, (n, k))| {
            if i >= required {
                return format!("{n}={}", self.defaults[i - required]);
            }
            let k = match k {
                Kind::Num => "",
                Kind::Vec => "[]",
                Kind::Mat => "[][]",
                Kind::Text => " text",
                Kind::Texts => " text[]",
            };
            format!("{n}{k}")
        });
        format!("{}({})", self.name, args.collect::<Vec<_>>().join(", "))
    }
}

/// All functions, by group.
pub fn functions() -> Vec<Function> {
    let mut v = vec![];
    v.extend_from_slice(crate::linalg::FUNCTIONS);
    v.extend_from_slice(crate::calculus::FUNCTIONS);
    v.extend_from_slice(crate::probability::FUNCTIONS);
    v.extend_from_slice(crate::geometry::FUNCTIONS);
    v.extend_from_slice(crate::nn::FUNCTIONS);
    v.extend_from_slice(crate::text::FUNCTIONS);
    v
}

/// (group, signature, description) of every function, in groups.
pub fn catalog() -> Vec<(&'static str, String, &'static str)> {
    use crate::series::{AGGREGATES, WINDOWS, WINDOW_GROUP};
    let mut v: Vec<_> = AGGREGATES.iter().map(|f| (f.group, f.signature(), f.doc)).collect();
    v.extend(WINDOWS.iter().map(|f| (WINDOW_GROUP, f.signature() + " OVER (...)", f.doc)));
    v.extend(functions().iter().map(|f| (f.group, f.signature(), f.doc)));
    v.push(("models", "predict('model', features[])".into(), "Prediction of a saved model"));
    v
}

/// Register everything; `predict` reads models from `store`.
pub fn register_all(ctx: &SessionContext, store: Store) {
    for f in functions() {
        ctx.register_udf(ScalarUDF::from(Udf::new(f)));
    }
    ctx.register_udf(ScalarUDF::from(Predict::new(store)));
    crate::series::register_all(ctx);
}

fn item(t: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(t, true)))
}

fn arrow_type(k: Kind) -> DataType {
    match k {
        Kind::Num => DataType::Float64,
        Kind::Vec => item(DataType::Float64),
        Kind::Mat => item(item(DataType::Float64)),
        Kind::Text => DataType::Utf8,
        Kind::Texts => item(DataType::Utf8),
    }
}

fn fits(k: Kind, t: &DataType) -> bool {
    let inner = |t: &DataType| match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            Some(f.data_type().clone())
        }
        _ => None,
    };
    let text =
        |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let num = |t: &DataType| t.is_numeric() || t.is_null() || *t == DataType::Boolean;
    if t.is_null() {
        return true;
    }
    match k {
        Kind::Num => num(t),
        Kind::Text => text(t),
        Kind::Vec => inner(t).is_some_and(|t| num(&t)),
        Kind::Texts => inner(t).is_some_and(|t| text(&t) || t.is_null()),
        Kind::Mat => inner(t).is_some_and(|t| t.is_null() || inner(&t).is_some_and(|t| num(&t))),
    }
}

fn floats(a: &dyn Array) -> Vector {
    let a = a.as_primitive::<Float64Type>();
    a.iter().map(|x| x.unwrap_or(f64::NAN)).collect()
}

fn read(a: &ArrayRef, k: Kind, i: usize) -> Option<Val> {
    if a.is_null(i) {
        return None;
    }
    Some(match k {
        Kind::Num => Val::Num(a.as_primitive::<Float64Type>().value(i)),
        Kind::Text => Val::Text(a.as_string::<i32>().value(i).to_string()),
        Kind::Vec => Val::Vec(floats(&a.as_list::<i32>().value(i))),
        Kind::Texts => {
            let l = a.as_list::<i32>().value(i);
            Val::Texts(l.as_string::<i32>().iter().flatten().map(String::from).collect())
        }
        Kind::Mat => {
            let l = a.as_list::<i32>().value(i);
            let l = l.as_list::<i32>();
            // rows that are NULL are left out
            Val::Mat((0..l.len()).filter(|r| !l.is_null(*r)).map(|r| floats(&l.value(r))).collect())
        }
    })
}

fn push(b: &mut Float64Builder, x: f64) {
    b.append_option(x.is_finite().then_some(x + 0.0)); // -0 becomes 0
}

fn write(out: Vec<Option<Val>>, k: Kind) -> ArrayRef {
    match k {
        Kind::Num => Arc::new(Float64Array::from_iter(
            out.iter().map(|v| v.as_ref().map(|v| v.num() + 0.0).filter(|x| x.is_finite())),
        )),
        Kind::Text => {
            Arc::new(StringArray::from_iter(out.iter().map(|v| v.as_ref().map(|v| v.text()))))
        }
        Kind::Vec => {
            let mut b = ListBuilder::new(Float64Builder::new());
            for v in &out {
                v.iter().flat_map(|v| v.vec()).for_each(|x| push(b.values(), *x));
                b.append(v.is_some());
            }
            Arc::new(b.finish())
        }
        Kind::Texts => {
            let mut b = ListBuilder::new(StringBuilder::new());
            for v in &out {
                if let Some(Val::Texts(t)) = v {
                    t.iter().for_each(|x| b.values().append_value(x));
                }
                b.append(v.is_some());
            }
            Arc::new(b.finish())
        }
        Kind::Mat => {
            let mut b = ListBuilder::new(ListBuilder::new(Float64Builder::new()));
            for v in &out {
                for row in v.iter().flat_map(|v| v.mat()) {
                    row.iter().for_each(|x| push(b.values().values(), *x));
                    b.values().append(true);
                }
                b.append(v.is_some());
            }
            Arc::new(b.finish())
        }
    }
}

/// A [`Function`] applied row by row.
struct Udf {
    f: Function,
    signature: Signature,
}

impl Udf {
    fn new(f: Function) -> Self {
        Self { f, signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl std::fmt::Debug for Udf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.f.name)
    }
}
impl PartialEq for Udf {
    fn eq(&self, o: &Self) -> bool {
        self.f.name == o.f.name
    }
}
impl Eq for Udf {}
impl Hash for Udf {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.f.name.hash(h);
    }
}

impl ScalarUDFImpl for Udf {
    fn name(&self) -> &str {
        self.f.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(arrow_type(self.f.ret))
    }
    fn coerce_types(&self, given: &[DataType]) -> Result<Vec<DataType>> {
        let (max, min) = (self.f.args.len(), self.f.args.len() - self.f.defaults.len());
        if given.len() < min || given.len() > max {
            return plan_err!("wrong number of arguments; use {}", self.f.signature());
        }
        for (t, (n, k)) in given.iter().zip(self.f.args) {
            if !fits(*k, t) {
                return plan_err!("`{n}` has the wrong type; use {}", self.f.signature());
            }
        }
        Ok(self.f.args[..given.len()].iter().map(|(_, k)| arrow_type(*k)).collect())
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let constant = a.args.iter().all(|x| matches!(x, ColumnarValue::Scalar(_)));
        let rows = if constant { 1 } else { a.number_rows };
        let arrays: Vec<ArrayRef> =
            a.args.iter().map(|x| x.to_array(rows)).collect::<Result<_>>()?;
        let missing = self.f.args.len() - arrays.len();
        let defaults = &self.f.defaults[self.f.defaults.len() - missing..];
        let mut out = Vec::with_capacity(rows);
        for i in 0..rows {
            let mut v: Vec<Val> = Vec::with_capacity(self.f.args.len());
            for (x, (_, k)) in arrays.iter().zip(self.f.args) {
                match read(x, *k, i) {
                    Some(x) => v.push(x),
                    None => break,
                }
            }
            let complete = v.len() == arrays.len();
            if complete && self.f.group == "calculus" {
                // a formula with a mistake is an error, not NULL
                for x in &v {
                    let texts: &[String] = match x {
                        Val::Text(s) => std::slice::from_ref(s),
                        Val::Texts(t) => t,
                        _ => &[],
                    };
                    for s in texts {
                        if let Err(e) = crate::calculus::parse(s) {
                            return exec_err!("{e}");
                        }
                    }
                }
            }
            v.extend(defaults.iter().map(|d| Val::Num(*d)));
            out.push(if complete { (self.f.run)(&v) } else { None });
        }
        let out = write(out, self.f.ret);
        if constant {
            return Ok(ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(
                &out, 0,
            )?));
        }
        Ok(ColumnarValue::Array(out))
    }
}

/// `predict('model', [features])`: the prediction of a saved model.
#[derive(Debug)]
struct Predict {
    store: Store,
    signature: Signature,
}

impl Predict {
    fn new(store: Store) -> Self {
        Self { store, signature: Signature::user_defined(Volatility::Stable) }
    }
}
impl PartialEq for Predict {
    fn eq(&self, o: &Self) -> bool {
        self.store.dir() == o.store.dir()
    }
}
impl Eq for Predict {}
impl Hash for Predict {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.store.dir().hash(h);
    }
}

impl ScalarUDFImpl for Predict {
    fn name(&self) -> &str {
        "predict"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }
    fn coerce_types(&self, t: &[DataType]) -> Result<Vec<DataType>> {
        if t.len() != 2 || !fits(Kind::Text, &t[0]) || !fits(Kind::Vec, &t[1]) {
            return plan_err!("use predict('model', [feature, ...])");
        }
        Ok(vec![DataType::Utf8, arrow_type(Kind::Vec)])
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let names = a.args[0].to_array(a.number_rows)?;
        let x = a.args[1].to_array(a.number_rows)?;
        let mut model: Option<(String, Arc<crate::Model>)> = None;
        let mut out = Vec::with_capacity(a.number_rows);
        for i in 0..a.number_rows {
            let (Some(Val::Text(name)), Some(Val::Vec(v))) =
                (read(&names, Kind::Text, i), read(&x, Kind::Vec, i))
            else {
                out.push(None);
                continue;
            };
            if model.as_ref().is_none_or(|(n, _)| *n != name) {
                match self.store.load(&name) {
                    Ok(m) => model = Some((name, m)),
                    Err(e) => return exec_err!("{e:#}"),
                }
            }
            let m = &model.as_ref().expect("just loaded").1;
            if v.len() != m.features.len() {
                return exec_err!(
                    "model `{}` needs {} features ({}), got {}",
                    m.name,
                    m.features.len(),
                    m.features.join(", "),
                    v.len()
                );
            }
            out.push(m.predict(&v).map(Val::Num));
        }
        Ok(ColumnarValue::Array(write(out, Kind::Num)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{train, Data, Kind as Model, Spec};

    async fn one(ctx: &SessionContext, sql: &str) -> std::result::Result<String, String> {
        let r = async { ctx.sql(sql).await?.collect().await }.await;
        let r = r.map_err(|e| e.to_string())?;
        let opt = datafusion::arrow::util::display::FormatOptions::default().with_null("NULL");
        let a = datafusion::arrow::util::display::ArrayFormatter::try_new(r[0].column(0), &opt);
        let text = a.unwrap().value(0).to_string();
        Ok(text)
    }

    #[tokio::test]
    async fn functions_work_in_sql() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = SessionContext::new();
        let builtin: Vec<String> = ctx.state().scalar_functions().keys().cloned().collect();
        register_all(&ctx, Store::new(dir.path()));
        let all = functions();
        for (i, f) in all.iter().enumerate() {
            assert!(!builtin.contains(&f.name.to_string()), "{} is built in", f.name);
            assert!(all[..i].iter().all(|g| g.name != f.name), "{} twice", f.name);
        }
        for (sql, want) in [
            ("SELECT vec_dot([1,2,3], [4,5,6])", "32.0"),
            ("SELECT vec_dot([1,2], [4,5,6])", "NULL"),
            ("SELECT vec_dot([1,NULL], [4,5])", "NULL"),
            ("SELECT vec_norm(NULL)", "NULL"),
            ("SELECT eigenvalues([[2,0],[0,3]])", "[3.0, 2.0]"),
            ("SELECT eigenvector([[2,0],[0,3]])", "[0.0, 1.0]"),
            ("SELECT mat_inverse([[2,0],[0,4]])", "[[0.5, 0.0], [0.0, 0.25]]"),
            ("SELECT mat_inverse([[1,2],[2,4]])", "NULL"),
            ("SELECT cross_product([1,0,0], [0,1,0])", "[0.0, 0.0, 1.0]"),
            ("SELECT deriv('x^3', 2)", "12.0"),
            ("SELECT divergence(['x^2', 'y'], [1, 5])", "3.0"),
            ("SELECT round(integral_of('exp(-x)', 0, 'Infinity'::double), 12)", "1.0"),
            ("SELECT ngrams('one two three')", "[one two, two three]"),
            ("SELECT sentiment_label('profits surge')", "positive"),
            (
                "SELECT cov_matrix(array_agg([x, 2*x])) FROM (VALUES (1),(2),(3)) t(x)",
                "[[1.0, 2.0], [2.0, 4.0]]",
            ),
            ("SELECT sum(relu(x)) FROM (VALUES (-1),(2),(3)) t(x)", "5.0"),
            ("SELECT auc(array_agg(y), array_agg(p)) FROM (VALUES (0,0.1),(1,0.9)) t(y,p)", "1.0"),
        ] {
            assert_eq!(one(&ctx, sql).await.as_deref(), Ok(want), "{sql}");
        }
        for (sql, want) in [
            ("SELECT vec_dot([1])", "use vec_dot(x[], y[])"),
            ("SELECT eigenvalues([1,2])", "use eigenvalues(a[][])"),
            ("SELECT predict('nope', [1])", "none are saved"),
            ("SELECT deriv('foo(x)', 1)", "unknown function `foo`"),
        ] {
            let e = one(&ctx, sql).await.unwrap_err();
            assert!(e.contains(want), "{sql}: {e}");
        }
    }

    #[tokio::test]
    async fn predict_runs_a_saved_model() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let x: Vec<Vector> = (0..50).map(|i| vec![i as f64]).collect();
        let d = Data {
            features: vec!["x".into()],
            target: Some("y".into()),
            y: x.iter().map(|r| 3.0 * r[0] + 1.0).collect(),
            x,
            train: 50,
        };
        let spec = Spec { lambda: 0.0, ..Spec::default() };
        store.save(&train("line", Model::Linear, None, &d, &spec).unwrap(), false).unwrap();
        let ctx = SessionContext::new();
        register_all(&ctx, store);
        let q = "SELECT round(sum(predict('line', [x])), 6) FROM (VALUES (1.0),(2.0),(NULL)) t(x)";
        assert_eq!(one(&ctx, q).await.unwrap(), "11.0");
        let e = one(&ctx, "SELECT predict('line', [1, 2])").await.unwrap_err();
        assert!(e.contains("needs 1 features (x), got 2"), "{e}");
    }
}
