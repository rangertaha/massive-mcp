use anyhow::Result;
use clap::Args;
use massive_ta::sql::functions;

#[derive(Args)]
pub struct IndicatorsArgs {
    /// Show details for one indicator (inputs, params, outputs, SQL).
    name: Option<String>,
    /// Filter by group (overlap, momentum, volatility, volume, trend,
    /// statistic, price, cycle, operator, candlestick).
    #[arg(short, long)]
    group: Option<String>,
    /// Substring search on name or description.
    #[arg(short, long)]
    search: Option<String>,
}

pub fn run(a: IndicatorsArgs) -> Result<()> {
    if let Some(name) = a.name {
        return describe(&name);
    }
    let search = a.search.map(|s| s.to_ascii_lowercase());
    let mut fs: Vec<_> = functions()
        .into_iter()
        .filter(|f| a.group.as_deref().is_none_or(|g| g.eq_ignore_ascii_case(f.def.group)))
        .filter(|f| {
            search.as_deref().is_none_or(|s| {
                f.sql_name().contains(s) || f.def.description.to_ascii_lowercase().contains(s)
            })
        })
        .collect();
    fs.sort_by_key(|f| (f.def.group, f.sql_name()));

    // 80 columns: group heading, signature, indented description.
    let mut last = "";
    for f in &fs {
        if f.def.group != last {
            println!("{}{}:", if last.is_empty() { "" } else { "\n" }, f.def.group);
            last = f.def.group;
        }
        println!("  {}", truncate(&f.signature(), 78));
        println!("      {}", truncate(f.def.description, 74));
    }
    let n = fs.iter().map(|f| f.def.name).collect::<std::collections::HashSet<_>>().len();
    eprintln!("\n{n} indicator(s), {} SQL function(s).", fs.len());
    eprintln!("Details: massive indicators <name>");
    Ok(())
}

fn describe(name: &str) -> Result<()> {
    let Some(d) = massive_ta::lookup(name) else {
        let hint = massive_ta::suggest(name, 6);
        anyhow::bail!("unknown indicator `{name}`; did you mean: {}", hint.join(", "));
    };
    println!("{} ({})", d.name, d.group);
    println!("  {}", d.description);
    println!("inputs:  {}", d.inputs.join(", "));
    let params: Vec<String> = d.params.iter().map(|(n, v)| format!("{n}={v}")).collect();
    println!("params:  {}", if params.is_empty() { "(none)".into() } else { params.join(", ") });
    println!("outputs: {}", d.outputs.join(", "));
    println!("sql:");
    for f in functions().into_iter().filter(|f| f.def.name == d.name) {
        println!("  {}", f.signature());
    }
    println!("  ... OVER (PARTITION BY ticker ORDER BY window_start)");
    Ok(())
}

fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let t: String = s.chars().take(max - 3).collect();
        format!("{t}...")
    }
}
