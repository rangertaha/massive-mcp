//! Compute indicators on plain `f64` slices — no DataFusion, no lake.
//!
//! Run: `cargo run -p massive-ta --example compute`

fn main() {
    // Any time-ordered series works; here a small synthetic close series.
    let close: Vec<f64> =
        (0..60).map(|i| 100.0 + (i as f64 * 0.3).sin() * 5.0 + i as f64 * 0.1).collect();
    let high: Vec<f64> = close.iter().map(|c| c + 1.0).collect();
    let low: Vec<f64> = close.iter().map(|c| c - 1.0).collect();

    // Look an indicator up by name and run it. Parameters are positional and
    // optional: missing ones use the defaults shown by `def.signature()`.
    let rsi = massive_ta::lookup("rsi").expect("rsi exists");
    println!("{}", rsi.signature()); // rsi(values, period=14)
    let out = rsi.run(&[&close], &[14.0]);
    println!("RSI(14) last value: {:.2}", out[0].last().unwrap());

    // Multi-output indicators return one series per output, in `def.outputs` order.
    let bb = massive_ta::lookup("bbands").unwrap();
    let bands = bb.run(&[&close], &[20.0, 2.0, 2.0]);
    for (name, series) in bb.outputs.iter().zip(&bands) {
        println!("bbands {name:6} last: {:.2}", series.last().unwrap());
    }

    // Inputs are named; pass them in the order of `def.inputs`.
    let atr = massive_ta::lookup("atr").unwrap();
    println!("{} inputs: {:?}", atr.name, atr.inputs); // ["high", "low", "close"]
    let atr14 = &atr.run(&[&high, &low, &close], &[])[0]; // [] = all defaults
    println!("ATR(14) last value: {:.3}", atr14.last().unwrap());

    // Warm-up and missing values are NaN.
    println!("first defined RSI index: {:?}", out[0].iter().position(|v| !v.is_nan()));

    // Browse the catalog.
    let momentum = massive_ta::registry().iter().filter(|d| d.group == "momentum").count();
    println!("{} indicators, {momentum} in the momentum group", massive_ta::registry().len());
}
