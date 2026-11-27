//! Build validated indicator SQL from structured input (what the MCP server
//! and `massive bars` do), instead of concatenating strings.
//!
//! Run: `cargo run -p massive-ta --example builder`

use massive_ta::builder::{parse, Call, Window};

fn main() -> Result<(), massive_ta::builder::Error> {
    let w = Window::default(); // PARTITION BY ticker ORDER BY window_start

    // Fluent: name, inputs, params, output, alias — each step is validated.
    let rsi = Call::new("rsi")?.param("period", 7.0)?;
    println!("{}", rsi.select(&w));
    // rsi(close, 7) OVER (PARTITION BY ticker ORDER BY window_start) AS "rsi_7"

    let mid = Call::new("ema")?
        .input("values", "(high + low) / 2")?
        .param("period", 20.0)?
        .alias("ema_mid")?;
    println!("{}", mid.select(&w));

    // Multi-output indicators expand to one call per requested output.
    for c in Call::new("bbands")?.param("period", 20.0)?.expand(&["upper", "lower"])? {
        println!("{}", c.select(&w));
    }

    // Compact text form, as accepted by `massive bars -i ...`.
    println!("{}", parse("macd_histogram(close, 12, 26, 9)")?.expr());

    // Mistakes are errors with hints, never broken SQL.
    for bad in ["rsx(close)", "rsi(close; DROP TABLE x)", "rsi(close, abc)"] {
        match parse(bad) {
            Ok(c) => println!("unexpected: {}", c.expr()),
            Err(e) => println!("rejected `{bad}`: {e}"),
        }
    }
    Ok(())
}
