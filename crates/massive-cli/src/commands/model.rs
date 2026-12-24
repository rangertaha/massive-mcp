use anyhow::Result;
use clap::{Args, Subcommand};
use massive_core::format::TextFormat;
use massive_core::ml::{Metrics, Model, Spec, Store, TrainRequest};
use massive_core::{Config, Engine};

#[derive(Subcommand)]
pub enum ModelCmd {
    /// Train a model on a query and save it.
    Train(Box<TrainArgs>),
    /// List saved models.
    List,
    /// Show one model: features, metrics and training query.
    Show {
        name: String,
        /// The whole model as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run a model on every row of a query.
    Predict(PredictArgs),
    /// Delete a model.
    Delete { name: String },
}

#[derive(Args)]
#[command(after_help = "Example: will SPY rise tomorrow?
  massive model train spy-up --kind boost --target up \"
    SELECT * FROM (SELECT date, rsi(close, 14) OVER w AS rsi,
      roc(close, 5) OVER w AS roc5,
      CASE WHEN lead(close) OVER w > close THEN 1 ELSE 0 END AS up
      FROM stocks_day WHERE ticker = 'SPY'
      WINDOW w AS (PARTITION BY ticker ORDER BY window_start))\"
Features may only use the past; the target looks ahead with lead().")]
pub struct TrainArgs {
    /// Name to save it under: a-z, 0-9, _ and -.
    name: String,
    /// One SELECT with a date column, the features and the target.
    sql: String,
    /// linear, logistic, boost, neural or kmeans.
    #[arg(short, long, default_value = "linear")]
    kind: String,
    /// Column to predict (not for kmeans).
    #[arg(short, long)]
    target: Option<String>,
    /// Feature columns, comma-separated [default: every other number].
    #[arg(short, long, value_delimiter = ',')]
    features: Vec<String>,
    /// Predict a value even if the target is only 0 and 1.
    #[arg(long)]
    regression: bool,
    /// Share of the days, at the end, kept for testing.
    #[arg(long, default_value_t = 0.2)]
    test_share: f64,
    /// Days left out between training and test: at least the days the
    /// target looks ahead.
    #[arg(long, default_value_t = 1)]
    gap_days: usize,
    /// Penalty on large weights.
    #[arg(long, default_value_t = Spec::default().lambda)]
    lambda: f64,
    /// Step size (boost, neural) [default: 0.1 and 0.003].
    #[arg(long)]
    learning_rate: Option<f64>,
    /// Passes over the data (neural).
    #[arg(long, default_value_t = Spec::default().epochs)]
    epochs: usize,
    /// Neurons per hidden layer (neural).
    #[arg(long, value_delimiter = ',', default_value = "16,8")]
    hidden: Vec<usize>,
    /// Number of trees (boost).
    #[arg(long, default_value_t = Spec::default().trees)]
    trees: usize,
    /// Depth of a tree (boost).
    #[arg(long, default_value_t = Spec::default().depth)]
    depth: usize,
    /// Number of clusters (kmeans).
    #[arg(long, default_value_t = Spec::default().clusters)]
    clusters: usize,
    /// Same seed, same model.
    #[arg(long, default_value_t = Spec::default().seed)]
    seed: u64,
    /// Overwrite a model of the same name.
    #[arg(long)]
    replace: bool,
}

#[derive(Args)]
pub struct PredictArgs {
    name: String,
    /// One SELECT that returns the model's features.
    sql: String,
    #[arg(short = 'o', long, default_value = "table")]
    format: TextFormat,
    /// Max rows.
    #[arg(short = 'n', long, default_value_t = 50)]
    limit: usize,
}

#[derive(Args)]
pub struct FunctionsArgs {
    /// Only functions whose name, group or description has this word.
    word: Option<String>,
}

pub fn functions(a: FunctionsArgs) -> Result<()> {
    let word = a.word.unwrap_or_default().to_lowercase();
    let mut group = "";
    let mut n = 0;
    for (g, signature, doc) in massive_ml::sql::catalog() {
        if !format!("{g} {signature} {doc}").to_lowercase().contains(&word) {
            continue;
        }
        if g != group {
            group = g;
            println!("{}{group}", if n > 0 { "\n" } else { "" });
        }
        n += 1;
        println!("  {signature}");
        println!("      {}", massive_core::format::wrap(doc, 74, 0).replace('\n', "\n      "));
    }
    anyhow::ensure!(n > 0, "no function about `{word}`; see all with: massive functions");
    println!("\n{n} function(s); x[] is a vector such as [1, 2], a[][] a list of rows");
    Ok(())
}

fn metrics(m: &Metrics) -> String {
    m.iter().map(|(k, v)| format!("{k} {v:.4}")).collect::<Vec<_>>().join(", ")
}

fn wrapped(label: &str, s: &str) {
    println!("{}", massive_core::format::wrap(&format!("{label:<11}{s}"), 80, 11));
}

fn show(m: &Model) {
    wrapped("model", &format!("{} ({})", m.name, m.kind.name()));
    if let Some(t) = &m.target {
        wrapped("predicts", &format!("{}{t}", if m.classifier { "probability of " } else { "" }));
    }
    if let Some(p) = &m.period {
        wrapped("period", p);
    }
    wrapped("rows", &format!("{} to train, {} to test", m.rows_train, m.rows_test));
    wrapped("training", &metrics(&m.train));
    if m.rows_test > 0 {
        wrapped("test", &metrics(&m.test));
    }
    if m.importance.is_empty() {
        return wrapped("features", &m.features.join(", "));
    }
    let mut f: Vec<_> = m.features.iter().zip(&m.importance).collect();
    f.sort_by(|a, b| b.1.total_cmp(a.1));
    let f: Vec<String> = f.iter().map(|(n, i)| format!("{n} {:.0}%", **i * 100.0)).collect();
    wrapped("importance", &f.join(", "));
}

pub async fn run(c: ModelCmd, cfg: &Config) -> Result<()> {
    // everything but training and predicting works without opening the lake
    let store = || anyhow::Ok(Store::new(cfg.ensure_data_dir()?.join("models")));
    match c {
        ModelCmd::Train(a) => {
            let req = TrainRequest {
                name: a.name,
                kind: a.kind,
                sql: a.sql,
                target: a.target,
                features: a.features,
                classify: a.regression.then_some(false),
                test_share: a.test_share,
                gap_days: a.gap_days,
                spec: Spec {
                    lambda: a.lambda,
                    epochs: a.epochs,
                    learning_rate: a.learning_rate.unwrap_or(0.0),
                    hidden: a.hidden,
                    trees: a.trees,
                    depth: a.depth,
                    clusters: a.clusters,
                    seed: a.seed,
                },
                replace: a.replace,
            };
            let t = Engine::new(cfg).await?.train(&req).await?;
            show(&t.model);
            for n in &t.notes {
                super::note(&format!("note: {n}"));
            }
            super::note(&format!("saved: {}", t.file));
        }
        ModelCmd::List => {
            let all = store()?.list()?;
            if all.is_empty() {
                eprintln!("no models yet; see: massive model train --help");
                return Ok(());
            }
            println!("{:<24} {:<9} {:<14} {:>9}  test", "name", "kind", "target", "rows");
            for m in all {
                let main = ["auc", "r2", "mean_squared_distance"];
                let best = main.iter().find_map(|k| Some(format!("{k} {:.3}", m.test.get(*k)?)));
                println!(
                    "{:<24} {:<9} {:<14} {:>9}  {}",
                    m.name.chars().take(24).collect::<String>(),
                    m.kind.name(),
                    m.target.as_deref().unwrap_or("-").chars().take(14).collect::<String>(),
                    super::thousands((m.rows_train + m.rows_test) as u64),
                    best.unwrap_or_else(|| "-".into()).replace("mean_squared_", "")
                );
            }
        }
        ModelCmd::Show { name, json } => {
            let m = store()?.load(&name)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&*m)?);
            } else {
                show(&m);
                println!("\n{}", m.sql.trim());
            }
        }
        ModelCmd::Predict(a) => {
            let engine = Engine::new(cfg).await?;
            let r = engine.query(&engine.predict_sql(&a.name, &a.sql)?, a.limit.max(1)).await?;
            super::print_rows(&r.batches, a.format)?;
            if r.truncated {
                eprintln!("(first {} shown; raise --limit for more)", r.rows);
            }
        }
        ModelCmd::Delete { name } => {
            store()?.delete(&name)?;
            println!("deleted {name}");
        }
    }
    Ok(())
}
