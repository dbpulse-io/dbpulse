//! Check the command-line contract through the compiled binary.

use std::process::Command;

#[test]
fn missing_dsn_is_reported_without_a_dsn_argument_or_environment_variable() -> anyhow::Result<()> {
    let output = Command::new(env!("CARGO_BIN_EXE_dbpulse"))
        .env_remove("DBPULSE_DSN")
        .output()?;
    let stderr = String::from_utf8(output.stderr)?;
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("required arguments"), "{stderr}");
    assert!(stderr.contains("--dsn"), "{stderr}");
    Ok(())
}
