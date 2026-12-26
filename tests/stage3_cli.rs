#![allow(clippy::disallowed_methods)]

use std::{path::Path, process::Command};

fn y2b(config: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_y2b"));
    cmd.arg("--config").arg(config);
    cmd
}

#[test]
fn migrate_and_schema_version_report_the_binary_schema_without_config() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("missing.toml");
    let database = dir.path().join("explicit.db");
    let migrate = y2b(&config)
        .args(["migrate", "--database"])
        .arg(&database)
        .output()
        .unwrap();
    assert!(
        migrate.status.success(),
        "{}",
        String::from_utf8_lossy(&migrate.stderr)
    );
    let schema = y2b(&config).arg("schema-version").output().unwrap();
    assert!(schema.status.success());
    assert_eq!(migrate.stdout, schema.stdout);
    assert_eq!(
        y2b_rs::Database::open_existing(&database)
            .unwrap()
            .schema_version()
            .unwrap()
            .to_string(),
        String::from_utf8(schema.stdout).unwrap().trim()
    );
}
