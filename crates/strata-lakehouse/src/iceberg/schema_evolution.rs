//! Apache Iceberg v2 schema compatibility validation and evolution helpers.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::error::LakehouseError;
use crate::iceberg::metadata::TableMetadata;
use crate::schema::ExportSchema;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedField {
    id: i32,
    name: String,
    required: bool,
    field_type: Value,
}

#[derive(Clone, Debug)]
struct ParsedSchema {
    schema_id: i32,
    fields: BTreeMap<i32, ParsedField>,
}

/// Validates that `desired` is backward-compatible with all schemas recorded in `meta` and,
/// when `desired` differs from the active schema, appends a new Iceberg schema version and
/// updates `meta.current_schema_id` and `meta.last_column_id`.
pub(crate) fn reconcile_table_schema(
    meta: &mut TableMetadata,
    desired: &ExportSchema,
) -> Result<(), LakehouseError> {
    if meta.schemas.is_empty() {
        return Err(LakehouseError::InvalidConfig(
            "Iceberg metadata corrupt: schemas list is empty".into(),
        ));
    }

    let mut parsed_schemas = Vec::with_capacity(meta.schemas.len());
    for raw in &meta.schemas {
        parsed_schemas.push(parse_iceberg_schema(raw)?);
    }

    let active_idx = parsed_schemas
        .iter()
        .position(|s| s.schema_id == meta.current_schema_id)
        .ok_or_else(|| {
            LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: current_schema_id {} missing from schemas",
                meta.current_schema_id
            ))
        })?;
    let active = &parsed_schemas[active_idx];
    let desired_parsed = parse_iceberg_schema(&desired.iceberg_schema_json_with_id(0))?;

    validate_schema_compatibility(&parsed_schemas, active, &desired_parsed)?;

    meta.last_column_id = meta.last_column_id.max(desired.last_column_id());
    if active.fields == desired_parsed.fields {
        return Ok(());
    }

    let max_schema_id = parsed_schemas
        .iter()
        .map(|s| s.schema_id)
        .max()
        .unwrap_or(meta.current_schema_id);
    let new_schema_id = max_schema_id
        .checked_add(1)
        .ok_or_else(|| LakehouseError::InvalidConfig("Iceberg schema-id overflow".into()))?;
    meta.schemas
        .push(desired.iceberg_schema_json_with_id(new_schema_id));
    meta.current_schema_id = new_schema_id;
    Ok(())
}

/// Returns the active Iceberg schema JSON matching `meta.current_schema_id`.
pub(crate) fn active_schema_json(meta: &TableMetadata) -> Result<&Value, LakehouseError> {
    let target = i64::from(meta.current_schema_id);
    meta.schemas
        .iter()
        .find(|s| s.get("schema-id").and_then(Value::as_i64) == Some(target))
        .ok_or_else(|| {
            LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: current_schema_id {} missing from schemas",
                meta.current_schema_id
            ))
        })
}

fn validate_schema_compatibility(
    all_schemas: &[ParsedSchema],
    active: &ParsedSchema,
    desired: &ParsedSchema,
) -> Result<(), LakehouseError> {
    let active_by_name: BTreeMap<&str, i32> = active
        .fields
        .values()
        .map(|f| (f.name.as_str(), f.id))
        .collect();

    for field in desired.fields.values() {
        check_field_against_history(all_schemas, field)?;
        if !active.fields.contains_key(&field.id) && field.required {
            return Err(LakehouseError::InvalidConfig(format!(
                "cannot add new required Iceberg field {:?} (field_id={}) to existing table",
                field.name, field.id
            )));
        }
        if let Some(&existing_id) = active_by_name.get(field.name.as_str())
            && existing_id != field.id
        {
            return Err(LakehouseError::InvalidConfig(format!(
                "incompatible Iceberg schema: column {:?} uses field_id {} but existing table assigns it field_id {existing_id}",
                field.name, field.id
            )));
        }
    }
    Ok(())
}

fn check_field_against_history(
    all_schemas: &[ParsedSchema],
    desired_field: &ParsedField,
) -> Result<(), LakehouseError> {
    for schema in all_schemas {
        let Some(prev) = schema.fields.get(&desired_field.id) else {
            continue;
        };
        if prev.field_type != desired_field.field_type {
            return Err(LakehouseError::InvalidConfig(format!(
                "incompatible Iceberg schema: field_id {} changed type from {} to {} (schema-id={})",
                desired_field.id, prev.field_type, desired_field.field_type, schema.schema_id
            )));
        }
        if prev.required != desired_field.required {
            return Err(LakehouseError::InvalidConfig(format!(
                "incompatible Iceberg schema: field_id {} changed required from {} to {} (schema-id={})",
                desired_field.id, prev.required, desired_field.required, schema.schema_id
            )));
        }
        if prev.name != desired_field.name {
            return Err(LakehouseError::InvalidConfig(format!(
                "incompatible Iceberg schema: field_id {} reused for column {:?} (previously {:?} in schema-id={})",
                desired_field.id, desired_field.name, prev.name, schema.schema_id
            )));
        }
    }
    Ok(())
}

fn parse_iceberg_schema(raw: &Value) -> Result<ParsedSchema, LakehouseError> {
    let schema_id = raw
        .get("schema-id")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| {
            LakehouseError::InvalidConfig(
                "Iceberg metadata corrupt: schema missing valid integer schema-id".into(),
            )
        })?;
    let raw_fields = raw.get("fields").and_then(Value::as_array).ok_or_else(|| {
        LakehouseError::InvalidConfig(format!(
            "Iceberg metadata corrupt: schema-id {schema_id} missing fields array"
        ))
    })?;

    let mut fields = BTreeMap::new();
    for item in raw_fields {
        let parsed = parse_iceberg_field(item, schema_id)?;
        if fields.insert(parsed.id, parsed.clone()).is_some() {
            return Err(LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: duplicate field_id {} in schema-id {schema_id}",
                parsed.id
            )));
        }
    }
    Ok(ParsedSchema { schema_id, fields })
}

fn parse_iceberg_field(raw: &Value, schema_id: i32) -> Result<ParsedField, LakehouseError> {
    let id = raw
        .get("id")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| {
            LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: field missing integer id in schema-id {schema_id}"
            ))
        })?;
    let name = raw
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: field {id} missing name in schema-id {schema_id}"
            ))
        })?
        .to_owned();
    let required = raw
        .get("required")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: field {id} missing required bool in schema-id {schema_id}"
            ))
        })?;
    let field_type = raw
        .get("type")
        .ok_or_else(|| {
            LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: field {id} missing type in schema-id {schema_id}"
            ))
        })?
        .clone();
    Ok(ParsedField {
        id,
        name,
        required,
        field_type,
    })
}
