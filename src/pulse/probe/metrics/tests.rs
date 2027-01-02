//! Verify the metric and error mapping for completed probes.

mod labels;
mod tls;

use super::*;
use anyhow::anyhow;

fn health_result(version: &str, read_only: bool) -> HealthCheckResult {
    HealthCheckResult {
        version: version.to_string(),
        db_host: None,
        uptime_seconds: None,
        tls_metadata: None,
        read_only,
        read_only_reason: read_only.then(|| "Database is in recovery mode".to_string()),
    }
}

#[test]
fn test_classify_error_type_only_returns_known_types() {
    // The startup pre-registration in metrics::init creates a counter child
    // for every entry in ERROR_TYPES. A classifier returning something not
    // in that list would produce a series that only appears after the first
    // such failure -- the exact absent-series problem this all guards.
    let samples = [
        anyhow!("authentication failed for user"),
        anyhow!("Access denied for user 'x'"),
        anyhow!("connection timeout while reading"),
        anyhow!("connection refused"),
        anyhow!("transaction rollback failed"),
        anyhow!("something else entirely"),
        anyhow!(""),
    ];
    for database in ["mysql", "postgres"] {
        for error in &samples {
            let classified = classify_error_type(database, error);
            assert!(
                crate::metrics::ERROR_TYPES.contains(&classified),
                "{classified:?} is not pre-registered in ERROR_TYPES"
            );
        }
    }
}
