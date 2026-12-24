//! Choosing the lake: `storage use`, `--data-dir` and MASSIVE_DATA_DIR.
//! Needs no market data, credentials or network.

use std::path::Path;
use std::process::{Command, Output};

fn massive(home: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_massive"));
    for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("MASSIVE_")) {
        c.env_remove(k);
    }
    c.args(args)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env("XDG_DATA_HOME", home.join("share"))
        .envs(env.iter().copied())
        .current_dir(home)
        .output()
        .unwrap()
}

fn text(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

/// A home whose configuration points at a bucket nobody can reach.
fn cloud_home() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    let conf = home.path().join("config/massive");
    std::fs::create_dir_all(&conf).unwrap();
    let toml = "[storage]\nurl = \"s3://bucket.invalid/lake\"\n";
    std::fs::write(conf.join("config.toml"), toml).unwrap();
    home
}

#[test]
fn a_data_dir_overrides_a_configured_bucket() {
    let home = cloud_home();
    let drive = home.path().join("drive");
    std::fs::create_dir(&drive).unwrap();
    let dir = drive.to_str().unwrap();
    for (args, env) in [
        (vec!["--data-dir", dir, "datasets"], vec![]),
        (vec!["datasets"], vec![("MASSIVE_DATA_DIR", dir)]),
    ] {
        let o = massive(home.path(), &args, &env);
        let t = text(&o);
        assert!(o.status.success() && t.contains(dir) && !t.contains("s3://"), "{t}");
    }
}

#[test]
fn storage_use_switches_to_a_drive() {
    let home = cloud_home();
    let run = |args: &[&str]| massive(home.path(), args, &[]);

    // an unmounted drive, or a folder of other files, changes nothing
    let other = home.path().join("photos");
    std::fs::create_dir(&other).unwrap();
    std::fs::write(other.join("a.jpg"), "x").unwrap();
    for (dir, why) in [("missing", "mounted"), ("photos", "no lake")] {
        let o = run(&["storage", "use", dir]);
        // (messages are wrapped)
        let flat = text(&o).split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(!o.status.success() && flat.contains(why), "{}", text(&o));
    }
    let conf = home.path().join("config/massive/config.toml");
    assert!(std::fs::read_to_string(&conf).unwrap().contains("s3://"));

    let drive = home.path().join("drive");
    std::fs::create_dir(&drive).unwrap();
    let o = run(&["storage", "use", "drive"]);
    assert!(o.status.success(), "{}", text(&o));
    let t = text(&run(&["datasets"]));
    assert!(t.contains(drive.to_str().unwrap()) && !t.contains("s3://"), "{t}");
}
