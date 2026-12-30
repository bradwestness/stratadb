//! OpenTelemetry OTLP/HTTP JSON log-record capture (`resourceLogs`) and batched exporter.

use std::fmt;

use serde_json::{Value, json};
use tracing::Level;
use tracing::field::{Field, Visit};

use super::otlp_payload::{ResourceInfo, kv_str};

pub(crate) const LOG_CHANNEL_CAPACITY: usize = 2048;

/// One captured `tracing` log event ready for OTLP/HTTP JSON `resourceLogs` export.
#[derive(Clone, Debug)]
pub(crate) struct LogRecordEvent {
    pub(crate) time_unix_nano: u64,
    pub(crate) severity_number: u8,
    pub(crate) severity_text: &'static str,
    pub(crate) body: String,
    pub(crate) target: String,
    pub(crate) file: Option<String>,
    pub(crate) line: Option<u32>,
    pub(crate) attributes: Vec<(String, String)>,
    pub(crate) trace_id: Option<String>,
    pub(crate) span_id: Option<String>,
}

/// Visitor extracting the `message` body and structured key/value attributes from a `tracing::Event`.
#[derive(Default)]
pub(crate) struct EventFieldRecorder {
    pub(crate) message: Option<String>,
    pub(crate) attributes: Vec<(String, String)>,
}

impl Visit for EventFieldRecorder {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let formatted = format!("{value:?}");
        if field.name() == "message" {
            self.message = Some(formatted);
        } else {
            self.attributes.push((field.name().to_owned(), formatted));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_owned());
        } else {
            self.attributes
                .push((field.name().to_owned(), value.to_owned()));
        }
    }
}

/// Maps `tracing::Level` to the OpenTelemetry Logs Data Model severity number and text.
#[must_use]
pub(crate) const fn severity_for_level(level: Level) -> (u8, &'static str) {
    match level {
        Level::TRACE => (1, "TRACE"),
        Level::DEBUG => (5, "DEBUG"),
        Level::INFO => (9, "INFO"),
        Level::WARN => (13, "WARN"),
        Level::ERROR => (17, "ERROR"),
    }
}

/// Builds an OTLP/HTTP JSON `ExportLogsServiceRequest` (`resourceLogs`) document.
#[must_use]
pub(crate) fn build_logs_payload(resource: &ResourceInfo, records: &[LogRecordEvent]) -> Value {
    let encoded: Vec<Value> = records.iter().map(encode_log_record).collect();
    json!({
        "resourceLogs": [{
            "resource": resource.to_json(),
            "scopeLogs": [{
                "scope": {
                    "name": "stratadb-server",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "logRecords": encoded,
            }],
        }],
    })
}

fn encode_log_record(record: &LogRecordEvent) -> Value {
    let mut attrs: Vec<Value> = record
        .attributes
        .iter()
        .map(|(k, v)| kv_str(k, v))
        .collect();
    attrs.push(kv_str("code.namespace", &record.target));
    if let Some(ref file) = record.file {
        attrs.push(kv_str("code.filepath", file));
    }
    if let Some(line) = record.line {
        attrs.push(json!({
            "key": "code.lineno",
            "value": { "intValue": line.to_string() },
        }));
    }
    let ts = record.time_unix_nano.to_string();
    let mut obj = json!({
        "timeUnixNano": ts,
        "observedTimeUnixNano": record.time_unix_nano.to_string(),
        "severityNumber": record.severity_number,
        "severityText": record.severity_text,
        "body": { "stringValue": record.body },
        "attributes": attrs,
    });
    if let Some(map) = obj.as_object_mut() {
        if let Some(ref trace_id) = record.trace_id {
            map.insert("traceId".to_owned(), Value::String(trace_id.clone()));
        }
        if let Some(ref span_id) = record.span_id {
            map.insert("spanId".to_owned(), Value::String(span_id.clone()));
        }
    }
    obj
}
