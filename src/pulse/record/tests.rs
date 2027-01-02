//! Verify the pulse record's JSON contract.

#![allow(clippy::unwrap_used)]

use super::Pulse;

#[test]
fn test_pulse_line_without_read_only_still_deserializes() {
    // Pulse lines written by earlier versions have no `read_only` key.
    let json = r#"{"runtime_ms":1,"time":"2024-01-01T00:00:00Z","version":"PostgreSQL 16.0"}"#;
    let pulse: Pulse = serde_json::from_str(json).unwrap();
    assert!(!pulse.read_only);
    assert!(pulse.read_only_reason.is_none());
}

#[test]
fn test_pulse_default() {
    let pulse = Pulse::default();
    assert_eq!(pulse.runtime_ms, 0);
    assert_eq!(pulse.time, "");
    assert_eq!(pulse.version, "");
    assert!(pulse.tls_version.is_none());
    assert!(pulse.tls_cipher.is_none());
}

#[test]
fn test_pulse_serialization() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: 123,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 15.0".to_string(),
        tls_version: Some("TLSv1.3".to_string()),
        tls_cipher: Some("AES256-GCM-SHA384".to_string()),
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains("\"runtime_ms\":123"));
    assert!(json.contains("\"version\":\"PostgreSQL 15.0\""));
    assert!(json.contains("\"tls_version\":\"TLSv1.3\""));
    assert!(json.contains("\"tls_cipher\":\"AES256-GCM-SHA384\""));
}

#[test]
fn test_pulse_serialization_without_tls() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: 50,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "MySQL 8.0".to_string(),
        tls_version: None,
        tls_cipher: None,
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains("\"runtime_ms\":50"));
    assert!(json.contains("\"version\":\"MySQL 8.0\""));
    // These fields should be omitted when None (skip_serializing_if)
    assert!(!json.contains("tls_version"));
    assert!(!json.contains("tls_cipher"));
}

#[test]
fn test_pulse_deserialization_full() {
    let json = r#"{
        "runtime_ms": 123,
        "time": "2024-01-01T00:00:00Z",
        "version": "PostgreSQL 15.0",
        "tls_version": "TLSv1.3",
        "tls_cipher": "AES256-GCM-SHA384"
    }"#;

    let pulse: Pulse = serde_json::from_str(json).unwrap();
    assert_eq!(pulse.runtime_ms, 123);
    assert_eq!(pulse.time, "2024-01-01T00:00:00Z");
    assert_eq!(pulse.version, "PostgreSQL 15.0");
    assert_eq!(pulse.tls_version, Some("TLSv1.3".to_string()));
    assert_eq!(pulse.tls_cipher, Some("AES256-GCM-SHA384".to_string()));
}

#[test]
fn test_pulse_deserialization_without_tls() {
    let json = r#"{
        "runtime_ms": 50,
        "time": "2024-01-01T00:00:00Z",
        "version": "MySQL 8.0"
    }"#;

    let pulse: Pulse = serde_json::from_str(json).unwrap();
    assert_eq!(pulse.runtime_ms, 50);
    assert_eq!(pulse.time, "2024-01-01T00:00:00Z");
    assert_eq!(pulse.version, "MySQL 8.0");
    assert!(pulse.tls_version.is_none());
    assert!(pulse.tls_cipher.is_none());
}

#[test]
fn test_pulse_serialization_only_tls_version() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: 100,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 14.0".to_string(),
        tls_version: Some("TLSv1.2".to_string()),
        tls_cipher: None,
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains("\"tls_version\":\"TLSv1.2\""));
    assert!(!json.contains("tls_cipher"));
}

#[test]
fn test_pulse_serialization_only_tls_cipher() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: 100,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 14.0".to_string(),
        tls_version: None,
        tls_cipher: Some("AES128-SHA".to_string()),
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains("\"tls_cipher\":\"AES128-SHA\""));
    assert!(!json.contains("tls_version"));
}

#[test]
fn test_pulse_deserialization_partial_tls() {
    let json = r#"{
        "runtime_ms": 75,
        "time": "2024-01-01T00:00:00Z",
        "version": "MySQL 8.0",
        "tls_version": "TLSv1.2"
    }"#;

    let pulse: Pulse = serde_json::from_str(json).unwrap();
    assert_eq!(pulse.runtime_ms, 75);
    assert_eq!(pulse.tls_version, Some("TLSv1.2".to_string()));
    assert!(pulse.tls_cipher.is_none());
}

#[test]
fn test_pulse_zero_runtime() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: 0,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 15.0".to_string(),
        tls_version: None,
        tls_cipher: None,
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains("\"runtime_ms\":0"));
}

#[test]
fn test_pulse_negative_runtime() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: -1,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 15.0".to_string(),
        tls_version: None,
        tls_cipher: None,
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains("\"runtime_ms\":-1"));
}

#[test]
fn test_pulse_empty_strings() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: 50,
        time: String::new(),
        version: String::new(),
        tls_version: Some(String::new()),
        tls_cipher: Some(String::new()),
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains("\"time\":\"\""));
    assert!(json.contains("\"version\":\"\""));
    assert!(json.contains("\"tls_version\":\"\""));
    assert!(json.contains("\"tls_cipher\":\"\""));
}

#[test]
fn test_pulse_large_runtime() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: i64::MAX,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 15.0".to_string(),
        tls_version: None,
        tls_cipher: None,
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(json.contains(&format!("\"runtime_ms\":{}", i64::MAX)));
}

#[test]
fn test_pulse_special_characters_in_version() {
    let pulse = Pulse {
        uptime_seconds: None,
        runtime_ms: 50,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 15.0 \"special\" <tags> & symbols".to_string(),
        tls_version: None,
        tls_cipher: None,
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    // Verify JSON escaping works
    let parsed: Pulse = serde_json::from_str(&json).unwrap();
    assert_eq!(
        parsed.version,
        "PostgreSQL 15.0 \"special\" <tags> & symbols"
    );
}

#[test]
fn test_pulse_unicode_in_fields() {
    let pulse = Pulse {
        runtime_ms: 50,
        time: "2024-01-01T00:00:00Z".to_string(),
        version: "PostgreSQL 15.0 🚀 数据库".to_string(),
        uptime_seconds: None,
        tls_version: Some("TLSv1.3 ✓".to_string()),
        tls_cipher: Some("AES256 🔒".to_string()),
        ..Default::default()
    };

    let json = serde_json::to_string(&pulse).unwrap();
    let parsed: Pulse = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed.version, "PostgreSQL 15.0 🚀 数据库");
    assert_eq!(parsed.tls_version, Some("TLSv1.3 ✓".to_string()));
    assert_eq!(parsed.tls_cipher, Some("AES256 🔒".to_string()));
}

#[test]
fn test_pulse_debug_trait() {
    let pulse = Pulse::default();
    let debug_str = format!("{pulse:?}");
    assert!(debug_str.contains("Pulse"));
    assert!(debug_str.contains("runtime_ms"));
}
