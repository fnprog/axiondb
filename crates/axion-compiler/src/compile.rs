//! `.axion` DSL -> deterministic `AxionManifest` compilation.

use std::collections::{BTreeMap, BTreeSet};

use axion_codegen::{
    Attribute, AxionSchema, DefaultValue, FieldType, ModelDef,
};
use axion_manifest::{
    AxionManifest, GraphDescriptor, IndexDescriptor, IndexKind, PolicyDescriptor, PolicyKind,
    ProjectionDescriptor, ReadConsistency, ReplicationDescriptor, ReplicationMode,
    RetentionDescriptor, TableEntry, TableLayout, TierKind, TieringDescriptor,
};
use axion_schema::{TextCollation, ColumnDef, ColumnType, TableSchema, Value};

use crate::attrs::{parse_args, parse_list, Args};
use crate::CompileError;

pub(crate) fn build_manifest(
    schema: &AxionSchema,
) -> Result<(AxionManifest, Vec<String>), CompileError> {
    let mut manifest = AxionManifest::new();
    let mut warnings = Vec::new();
    let mut saw_schema_version = false;
    let mut graph_names = BTreeSet::new();

    for attr in &schema.directives {
        let mut args = parse_args(attr)?;
        match attr.name.as_str() {
            "schema_version" => {
                if saw_schema_version {
                    return Err(CompileError::Validation(
                        "duplicate @schema_version directive".to_string(),
                    ));
                }
                saw_schema_version = true;
                let raw = single_value(&args, "version", &attr.name, true)?;
                manifest.schema_version = raw.parse::<u32>().map_err(|_| {
                    CompileError::Validation(format!(
                        "invalid @schema_version value `{raw}`"
                    ))
                })?;
            }
            "capability" => {
                if !args.named.is_empty() {
                    return Err(CompileError::Validation(
                        "@capability takes positional capability names".to_string(),
                    ));
                }
                if args.positional.is_empty() {
                    return Err(CompileError::Validation(
                        "@capability requires at least one capability name".to_string(),
                    ));
                }
                for cap in &args.positional {
                    if cap.is_empty() || cap.trim() != cap || cap.contains(char::is_whitespace) {
                        return Err(CompileError::Validation(format!(
                            "invalid capability name `{cap}`"
                        )));
                    }
                    if !manifest.capabilities.insert(cap.clone()) {
                        return Err(CompileError::Validation(format!(
                            "duplicate capability `{cap}`"
                        )));
                    }
                }
            }
            "graph" => {
                let descriptor = parse_graph_directive(&mut args)?;
                if !graph_names.insert(descriptor.name.clone()) {
                    return Err(CompileError::Validation(format!(
                        "duplicate @graph descriptor `{}`",
                        descriptor.name
                    )));
                }
                manifest.set_graph_descriptor(&descriptor)?;
            }
            "extension" => {
                let (key, value) = parse_key_value_attr(&args, &attr.name)?;
                if manifest.extensions.insert(key.clone(), value).is_some() {
                    return Err(CompileError::Validation(format!(
                        "duplicate manifest extension `{key}`"
                    )));
                }
            }
            other => {
                return Err(CompileError::Validation(format!(
                    "unknown schema directive `@{other}`"
                )))
            }
        }
    }

    if manifest.capabilities.is_empty() {
        manifest.capabilities.insert("embedded".to_string());
    }

    let mut models_by_table: BTreeMap<String, &ModelDef> = BTreeMap::new();
    for model in &schema.models {
        let table = to_snake_case(&model.name);
        if let Some(previous) = models_by_table.insert(table.clone(), model) {
            return Err(CompileError::Validation(format!(
                "models `{}` and `{}` map to the same table name `{table}`",
                previous.name, model.name
            )));
        }
    }

    for (index, (table_name, model)) in models_by_table.iter().enumerate() {
        let table_id = u32::try_from(index + 1)
            .map_err(|_| CompileError::Validation("too many tables".to_string()))?;
        let entry = build_table_entry(table_name, model, table_id, &mut warnings)?;
        manifest.tables.insert(table_name.clone(), entry);
    }

    manifest.validate()?;
    Ok((manifest, warnings))
}

fn parse_graph_directive(args: &mut Args) -> Result<GraphDescriptor, CompileError> {
    if let Some(extra) = args.positional.first() {
        return Err(CompileError::Validation(format!(
            "unexpected positional argument `{extra}` in @graph"
        )));
    }
    let name = args
        .named
        .remove("name")
        .ok_or_else(|| CompileError::Validation("@graph requires `name`".to_string()))?;
    let snapshot_path = args
        .named
        .remove("snapshot")
        .unwrap_or_else(|| "graph.snap".to_string());
    let nodes = match args
        .named
        .remove("nodes")
        .or_else(|| args.named.remove("node_labels"))
    {
        Some(raw) => parse_list(&raw)?,
        None => Vec::new(),
    };
    let edges = match args
        .named
        .remove("edges")
        .or_else(|| args.named.remove("edge_labels"))
    {
        Some(raw) => parse_list(&raw)?,
        None => Vec::new(),
    };
    args.reject_unknown("@graph")?;
    Ok(GraphDescriptor {
        name,
        snapshot_path,
        node_labels: nodes,
        edge_labels: edges,
    })
}

fn single_value(
    args: &Args,
    key: &str,
    attr_name: &str,
    allow_positional: bool,
) -> Result<String, CompileError> {
    if allow_positional && args.named.is_empty() {
        match args.positional.as_slice() {
            [value] => return Ok(value.clone()),
            [] => {
                return Err(CompileError::Validation(format!(
                    "@{attr_name} requires a value"
                )))
            }
            _ => {
                return Err(CompileError::Validation(format!(
                    "@{attr_name} takes exactly one value"
                )))
            }
        }
    }
    if args.positional.is_empty() {
        if let Some(value) = args.named.get(key) {
            if args.named.len() == 1 {
                return Ok(value.clone());
            }
        }
    }
    if let Some(value) = args.named.get(key) {
        if args.named.len() == 1 && args.positional.is_empty() {
            return Ok(value.clone());
        }
    }
    Err(CompileError::Validation(format!(
        "invalid arguments for @{attr_name}"
    )))
}

fn parse_key_value_attr(args: &Args, attr_name: &str) -> Result<(String, String), CompileError> {
    if !args.positional.is_empty() {
        if args.named.is_empty() && args.positional.len() == 2 {
            let key = args.positional[0].clone();
            let value = args.positional[1].clone();
            validate_extension_key(&key, attr_name)?;
            return Ok((key, value));
        }
        return Err(CompileError::Validation(format!(
            "@{attr_name} expects `(\"key\", \"value\")` or `(key = ..., value = ...)`"
        )));
    }
    let key = args
        .named
        .get("key")
        .or_else(|| args.named.get("name"))
        .cloned()
        .ok_or_else(|| {
            CompileError::Validation(format!("@{attr_name} requires a key/name"))
        })?;
    let value = args.named.get("value").cloned().ok_or_else(|| {
        CompileError::Validation(format!("@{attr_name} requires a value"))
    })?;
    if args.named.len() != 2 || !args.named.contains_key("value") {
        return Err(CompileError::Validation(format!(
            "unexpected option on @{attr_name}"
        )));
    }
    validate_extension_key(&key, attr_name)?;
    Ok((key, value))
}

fn validate_extension_key(key: &str, attr_name: &str) -> Result<(), CompileError> {
    if key.is_empty() || key.trim() != key {
        return Err(CompileError::Validation(format!(
            "invalid extension key `{key}` on @{attr_name}"
        )));
    }
    Ok(())
}

fn to_snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (i, ch) in name.chars().enumerate() {
        if ch.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push(ch);
        }
    }
    out
}

fn column_type(field_type: FieldType) -> ColumnType {
    match field_type {
        FieldType::Int => ColumnType::Int,
        FieldType::Float => ColumnType::Float,
        FieldType::Bool => ColumnType::Bool,
        FieldType::Text => ColumnType::Text,
        FieldType::Blob => ColumnType::Blob,
        FieldType::Date => ColumnType::Date,
        FieldType::Timestamp => ColumnType::Timestamp,
    }
}

fn default_value(value: &DefaultValue) -> Result<Value, CompileError> {
    match value {
        DefaultValue::Int(v) => Ok(Value::Int(*v)),
        DefaultValue::Float(v) => v
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|_| CompileError::Validation(format!("invalid float default `{v}`"))),
        DefaultValue::Bool(v) => Ok(Value::Bool(*v)),
        DefaultValue::Text(v) => Ok(Value::Text(v.clone())),
        DefaultValue::Blob(v) => Ok(Value::Blob(v.clone())),
        DefaultValue::Date(v) => Ok(Value::Date(*v)),
        DefaultValue::Timestamp(v) => Ok(Value::Timestamp(*v)),
    }
}

fn parse_layout(raw: &str) -> Result<TableLayout, CompileError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "row" => Ok(TableLayout::Row),
        "columnar" | "column" => Ok(TableLayout::Columnar),
        "hybrid" => Ok(TableLayout::Hybrid),
        "lakehouse" | "lake" => Ok(TableLayout::Lakehouse),
        other => Err(CompileError::Validation(format!(
            "unknown table layout `{other}`"
        ))),
    }
}

fn parse_index_kind(raw: &str) -> Result<IndexKind, CompileError> {
    match raw.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "btree" | "b_tree" => Ok(IndexKind::Btree),
        "fulltext" | "full_text" | "text" => Ok(IndexKind::FullText),
        "vector" => Ok(IndexKind::Vector),
        "zonemap" | "zone_map" | "zone" => Ok(IndexKind::ZoneMap),
        other => Err(CompileError::Validation(format!(
            "unknown index kind `{other}`"
        ))),
    }
}

fn parse_tier(raw: &str) -> Result<TierKind, CompileError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "hot" => Ok(TierKind::Hot),
        "warm" => Ok(TierKind::Warm),
        "cold" => Ok(TierKind::Cold),
        other => Err(CompileError::Validation(format!(
            "unknown storage tier `{other}`"
        ))),
    }
}

fn parse_bool_str(raw: &str, owner: &str) -> Result<bool, CompileError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "yes" | "1" => Ok(true),
        "false" | "no" | "0" => Ok(false),
        _ => Err(CompileError::Validation(format!(
            "invalid boolean `{raw}` on {owner}"
        ))),
    }
}

struct TableBuilder<'a> {
    table: &'a str,
    field_indices: BTreeMap<&'a str, usize>,
    columns: Vec<String>,
    descriptors: Vec<IndexDescriptor>,
    descriptor_names: BTreeSet<String>,
    schema_indexes: Vec<axion_schema::IndexDef>,
    schema_index_names: BTreeSet<String>,
}

impl<'a> TableBuilder<'a> {
    fn resolve_columns(&self, columns: &[String], owner: &str) -> Result<Vec<usize>, CompileError> {
        if columns.is_empty() {
            return Err(CompileError::Validation(format!(
                "{owner} on table `{}` must reference at least one column",
                self.table
            )));
        }
        let mut resolved = Vec::with_capacity(columns.len());
        let mut seen = BTreeSet::new();
        for col in columns {
            let Some(&idx) = self.field_indices.get(col.as_str()) else {
                return Err(CompileError::Validation(format!(
                    "{owner} on table `{}` references missing column `{col}`",
                    self.table
                )));
            };
            if !seen.insert(idx) {
                return Err(CompileError::Validation(format!(
                    "{owner} on table `{}` lists column `{col}` twice",
                    self.table
                )));
            }
            resolved.push(idx);
        }
        Ok(resolved)
    }

    fn add_descriptor(&mut self, descriptor: IndexDescriptor) -> Result<(), CompileError> {
        if self.schema_index_names.contains(&descriptor.name)
            || !self.descriptor_names.insert(descriptor.name.clone())
        {
            return Err(CompileError::Validation(format!(
                "duplicate index `{}` on table `{}`",
                descriptor.name, self.table
            )));
        }
        self.descriptors.push(descriptor);
        Ok(())
    }

    fn add_physical_index(
        &mut self,
        name: String,
        columns: Vec<usize>,
        unique: bool,
        parameters: BTreeMap<String, String>,
    ) -> Result<(), CompileError> {
        if !self.schema_index_names.insert(name.clone()) {
            return Err(CompileError::Validation(format!(
                "duplicate index `{name}` on table `{}`",
                self.table
            )));
        }
        let id = u16::try_from(self.schema_indexes.len() + 1)
            .map_err(|_| CompileError::Validation("too many indexes on table".to_string()))?;
        if !self.descriptor_names.insert(name.clone()) {
            return Err(CompileError::Validation(format!(
                "duplicate index `{name}` on table `{}`",
                self.table
            )));
        }
        let column_names: Vec<String> = columns
            .iter()
            .map(|&idx| self.columns[idx].clone())
            .collect();
        let descriptor = IndexDescriptor {
            name: name.clone(),
            kind: IndexKind::Btree,
            columns: column_names,
            unique,
            parameters: parameters.clone(),
        };
        self.descriptors.push(descriptor);
        self.schema_indexes.push(axion_schema::IndexDef {
            id,
            name: name.clone(),
            column_idx: columns[0],
            extra_column_indices: columns[1..].to_vec(),
            unique,
            jsonb_path: None,
            expr_func: None,
            zone_map: false,

            collation: None,
});
        Ok(())
    }

}

fn build_table_entry(
    table: &str,
    model: &ModelDef,
    table_id: u32,
    warnings: &mut Vec<String>,
) -> Result<TableEntry, CompileError> {
    let mut field_indices: BTreeMap<&str, usize> = BTreeMap::new();
    for (idx, field) in model.fields.iter().enumerate() {
        if field_indices.insert(field.name.as_str(), idx).is_some() {
            return Err(CompileError::Validation(format!(
                "duplicate field `{}` on table `{table}`",
                field.name
            )));
        }
    }

    let mut columns = Vec::with_capacity(model.fields.len());
    let mut pk_idx = None;
    for (idx, field) in model.fields.iter().enumerate() {
        if field.primary_key {
            if pk_idx.is_some() {
                return Err(CompileError::Validation(format!(
                    "table `{table}` has more than one primary key field"
                )));
            }
            pk_idx = Some(idx);
        }
        let default = match &field.default {
            Some(value) => Some(default_value(value)?),
            None => None,
        };
        columns.push(ColumnDef {
            name: field.name.clone(),
            col_type: column_type(field.field_type),
            nullable: field.nullable && !field.primary_key,
            primary_key: field.primary_key,
            unique: field.unique || field.primary_key,
            default,
            generated: None,

            collation: TextCollation::Binary,
});
    }
    let pk_idx = pk_idx.ok_or_else(|| {
        CompileError::Validation(format!("table `{table}` must define exactly one @pk field"))
    })?;

    let column_names: Vec<String> = model.fields.iter().map(|f| f.name.clone()).collect();
    let mut builder = TableBuilder {
        table,
        field_indices,
        columns: column_names,
        descriptors: Vec::new(),
        descriptor_names: BTreeSet::new(),
        schema_indexes: Vec::new(),
        schema_index_names: BTreeSet::new(),
    };

    // Mirror TableEngine's automatic unique indexes for non-PK unique columns.
    for (idx, field) in model.fields.iter().enumerate() {
        if field.unique && !field.primary_key {
            builder.add_physical_index(
                format!("__uniq_{table}_{}", field.name),
                vec![idx],
                true,
                BTreeMap::new(),
            )?;
        }
    }
    // Mirror generate_rust's @index physical indexes.
    for (idx, field) in model.fields.iter().enumerate() {
        if field.indexed && !field.unique && !field.primary_key {
            builder.add_physical_index(
                format!("idx_{table}_{}", field.name),
                vec![idx],
                false,
                BTreeMap::new(),
            )?;
        }
    }

    for (idx, field) in model.fields.iter().enumerate() {
        for attr in &field.attributes {
            match attr.name.as_str() {
                "pk" | "unique" | "default" => {}
                "index" if attr.args.is_empty() => {}
                "index" => {
                    let default_name = format!("idx_{table}_{}", field.name);
                    let parsed = parse_index_attr(
                        attr,
                        vec![field.name.clone()],
                        Some(default_name),
                        table,
                    )?;
                    add_index_descriptor(&mut builder, parsed)?;
                }
                "fulltext" | "zonemap" | "zone_map" => {
                    let (kind, suffix) = if attr.name == "fulltext" {
                        (IndexKind::FullText, "fts")
                    } else {
                        (IndexKind::ZoneMap, "zm")
                    };
                    let descriptor = parse_convenience_index(
                        attr,
                        vec![field.name.clone()],
                        format!("idx_{table}_{}_{suffix}", field.name),
                        kind,
                        false,
                    )?;
                    builder.add_descriptor(descriptor)?;
                }
                "vector" => {
                    let descriptor = parse_convenience_index(
                        attr,
                        vec![field.name.clone()],
                        format!("idx_{table}_{}_vec", field.name),
                        IndexKind::Vector,
                        true,
                    )?;
                    if let Some(dim) = descriptor.parameters.get("dim") {
                        let valid = dim.parse::<u64>().map(|n| n > 0).unwrap_or(false);
                        if !valid {
                            return Err(CompileError::Validation(format!(
                                "vector index `{}` on table `{table}` requires a positive integer `dim`",
                                descriptor.name
                            )));
                        }
                    }
                    builder.add_descriptor(descriptor)?;
                }
                other => {
                    return Err(CompileError::Validation(format!(
                        "unknown field attribute `@{other}` on `{table}.{}`",
                        field.name
                    )))
                }
            }
        }
        let _ = idx;
    }

    let mut layout = TableLayout::Row;
    let mut saw_layout = false;
    let mut projections = Vec::new();
    let mut policies = Vec::new();
    let mut replication = None;
    let mut tiering = None;
    let mut retention = None;
    let mut extensions = BTreeMap::new();

    for attr in &model.attributes {
        let mut args = parse_args(attr)?;
        match attr.name.as_str() {
            "layout" => {
                if saw_layout {
                    return Err(CompileError::Validation(format!(
                        "duplicate @layout on table `{table}`"
                    )));
                }
                saw_layout = true;
                let raw = single_value(&args, "layout", "layout", true)?;
                layout = parse_layout(&raw)?;
            }
            "index" => {
                let parsed = parse_index_attr(attr, Vec::new(), None, table)?;
                add_index_descriptor(&mut builder, parsed)?;
            }
            "projection" => {
                let projection = parse_projection(&mut args, table)?;
                projections.push(projection);
            }
            "policy" => {
                let policy = parse_policy(&mut args, table)?;
                policies.push(policy);
            }
            "replication" => {
                if replication.is_some() {
                    return Err(CompileError::Validation(format!(
                        "duplicate @replication on table `{table}`"
                    )));
                }
                replication = Some(parse_replication(&mut args, table)?);
            }
            "tiering" => {
                if tiering.is_some() {
                    return Err(CompileError::Validation(format!(
                        "duplicate @tiering on table `{table}`"
                    )));
                }
                tiering = Some(parse_tiering(&mut args, table)?);
            }
            "retention" => {
                if retention.is_some() {
                    return Err(CompileError::Validation(format!(
                        "duplicate @retention on table `{table}`"
                    )));
                }
                retention = Some(parse_retention(&mut args, table)?);
            }
            "extension" => {
                let (key, value) = parse_key_value_attr(&args, "extension")?;
                if extensions.insert(key.clone(), value).is_some() {
                    return Err(CompileError::Validation(format!(
                        "duplicate extension `{key}` on table `{table}`"
                    )));
                }
            }
            other => {
                return Err(CompileError::Validation(format!(
                    "unknown model directive `@{other}` on table `{table}`"
                )))
            }
        }
    }

    let mut schema_indexes = builder.schema_indexes;
    schema_indexes.sort_by(|a, b| a.name.cmp(&b.name));
    for (idx, index) in schema_indexes.iter_mut().enumerate() {
        index.id = u16::try_from(idx + 1)
            .map_err(|_| CompileError::Validation("too many indexes on table".to_string()))?;
    }
    let next_index_id = u16::try_from(schema_indexes.len() + 1)
        .map_err(|_| CompileError::Validation("too many indexes on table".to_string()))?;

    let schema = TableSchema {
        id: table_id,
        name: table.to_string(),
        columns,
        pk_idx,
        indexes: schema_indexes,
        next_index_id,
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        valid_time: None,
        system_time: None,
    };

    let mut descriptors = builder.descriptors;
    descriptors.sort_by(|a, b| a.name.cmp(&b.name));
    projections.sort_by(|a, b| a.name.cmp(&b.name));
    policies.sort_by(|a, b| a.name.cmp(&b.name));

    if layout != TableLayout::Row {
        warnings.push(format!(
            "table `{table}` requests `{}` layout; verify the runtime profile supports it",
            layout.as_str()
        ));
    }

    Ok(TableEntry {
        schema,
        layout,
        indexes: descriptors,
        projections,
        policies,
        replication,
        tiering,
        retention,
        extensions,
    })
}

struct ParsedIndex {
    descriptor: IndexDescriptor,
    columns: Vec<String>,
    physical: bool,
}

fn parse_index_attr(
    attr: &Attribute,
    default_columns: Vec<String>,
    default_name: Option<String>,
    table: &str,
) -> Result<ParsedIndex, CompileError> {
    let mut args = parse_args(attr)?;
    if let Some(extra) = args.positional.first() {
        return Err(CompileError::Validation(format!(
            "unexpected positional argument `{extra}` in @index on table `{table}`"
        )));
    }
    let name = args.named.remove("name");
    let kind_raw = args.named.remove("kind");
    let columns_raw = args.named.remove("columns");
    let unique_raw = args.named.remove("unique");

    let explicit_columns = columns_raw.is_some();
    let columns = match columns_raw {
        Some(raw) => parse_list(&raw)?,
        None => default_columns,
    };
    if columns.is_empty() {
        return Err(CompileError::Validation(if explicit_columns {
            format!("@index on table `{table}` must reference at least one column")
        } else {
            format!("@index on table `{table}` must specify `columns = [...]`")
        }));
    }
    let kind = match kind_raw {
        Some(raw) => parse_index_kind(&raw)?,
        None => IndexKind::Btree,
    };
    let unique = match unique_raw {
        Some(raw) => parse_bool_str(&raw, "index")?,
        None => false,
    };
    if unique && kind != IndexKind::Btree {
        return Err(CompileError::Validation(format!(
            "unique indexes must be btree on table `{table}`"
        )));
    }
    let name = match name {
        Some(name) => name,
        None => match default_name {
            Some(name) => name,
            None => format!("idx_{table}_{}", columns.join("_")),
        },
    };
    if name.trim().is_empty() {
        return Err(CompileError::Validation(format!(
            "index name on table `{table}` must not be empty"
        )));
    }
    let parameters = args.named;
    Ok(ParsedIndex {
        descriptor: IndexDescriptor {
            name,
            kind,
            columns: columns.clone(),
            unique,
            parameters,
        },
        columns,
        physical: kind == IndexKind::Btree,
    })
}

fn parse_convenience_index(
    attr: &Attribute,
    columns: Vec<String>,
    default_name: String,
    kind: IndexKind,
    allow_positional_dim: bool,
) -> Result<IndexDescriptor, CompileError> {
    let mut args = parse_args(attr)?;
    let mut name = args.named.remove("name").unwrap_or(default_name);
    if name.trim().is_empty() {
        return Err(CompileError::Validation(
            "index name must not be empty".to_string(),
        ));
    }
    if allow_positional_dim && !args.positional.is_empty() {
        if args.positional.len() != 1 || args.named.contains_key("dim") {
            return Err(CompileError::Validation(
                "vector annotation accepts either `@vector(dim)` or `@vector(dim = ...)`"
                    .to_string(),
            ));
        }
        args.named
            .insert("dim".to_string(), args.positional.remove(0));
    } else if !args.positional.is_empty() {
        return Err(CompileError::Validation(format!(
            "@{} takes named options only",
            attr.name
        )));
    }
    let _ = &mut name;
    Ok(IndexDescriptor {
        name,
        kind,
        columns,
        unique: false,
        parameters: args.named,
    })
}

fn add_index_descriptor(
    builder: &mut TableBuilder<'_>,
    parsed: ParsedIndex,
) -> Result<(), CompileError> {
    if parsed.physical {
        let owner = format!("index `{}`", parsed.descriptor.name);
        let resolved = builder.resolve_columns(&parsed.columns, &owner)?;
        builder.add_physical_index(
            parsed.descriptor.name,
            resolved,
            parsed.descriptor.unique,
            parsed.descriptor.parameters,
        )?;
    } else {
        builder.resolve_columns(
            &parsed.columns,
            &format!("index `{}`", parsed.descriptor.name),
        )?;
        builder.add_descriptor(parsed.descriptor)?;
    }
    Ok(())
}

fn parse_projection(
    args: &mut Args,
    table: &str,
) -> Result<ProjectionDescriptor, CompileError> {
    if let Some(extra) = args.positional.first() {
        return Err(CompileError::Validation(format!(
            "unexpected positional argument `{extra}` in @projection on table `{table}`"
        )));
    }
    let name = args.named.remove("name").ok_or_else(|| {
        CompileError::Validation(format!("@projection on table `{table}` requires `name`"))
    })?;
    let columns_raw = args.named.remove("columns").ok_or_else(|| {
        CompileError::Validation(format!("@projection on table `{table}` requires `columns`"))
    })?;
    let columns = parse_list(&columns_raw)?;
    if columns.is_empty() {
        return Err(CompileError::Validation(format!(
            "@projection `{name}` on table `{table}` must include at least one column"
        )));
    }
    let layout = match args.named.remove("layout") {
        Some(raw) => parse_layout(&raw)?,
        None => TableLayout::Columnar,
    };
    let materialized = match args.named.remove("materialized") {
        Some(raw) => parse_bool_str(&raw, "projection")?,
        None => true,
    };
    let filter = args.named.remove("filter");
    if let Some(filter) = &filter {
        if filter.trim().is_empty() {
            return Err(CompileError::Validation(format!(
                "@projection `{name}` on table `{table}` has an empty filter"
            )));
        }
    }
    args.reject_unknown(&format!("@projection on table `{table}`"))?;
    Ok(ProjectionDescriptor {
        name,
        columns,
        layout,
        materialized,
        filter,
    })
}

fn parse_policy(args: &mut Args, table: &str) -> Result<PolicyDescriptor, CompileError> {
    if let Some(extra) = args.positional.first() {
        return Err(CompileError::Validation(format!(
            "unexpected positional argument `{extra}` in @policy on table `{table}`"
        )));
    }
    let name = args.named.remove("name").ok_or_else(|| {
        CompileError::Validation(format!("@policy on table `{table}` requires `name`"))
    })?;
    let kind_raw = args.named.remove("kind").ok_or_else(|| {
        CompileError::Validation(format!("@policy on table `{table}` requires `kind`"))
    })?;
    let kind = match kind_raw.to_ascii_lowercase().as_str() {
        "rls" => PolicyKind::Rls,
        "conflict" => PolicyKind::Conflict,
        "consistency" => PolicyKind::Consistency,
        other => {
            return Err(CompileError::Validation(format!(
                "unknown policy kind `{other}` on table `{table}`"
            )))
        }
    };
    let expression = args.named.remove("expression").ok_or_else(|| {
        CompileError::Validation(format!("@policy on table `{table}` requires `expression`"))
    })?;
    if expression.trim().is_empty() {
        return Err(CompileError::Validation(format!(
            "@policy `{name}` on table `{table}` has an empty expression"
        )));
    }
    args.reject_unknown(&format!("@policy on table `{table}`"))?;
    Ok(PolicyDescriptor {
        name,
        kind,
        expression,
    })
}

fn parse_replication(
    args: &mut Args,
    table: &str,
) -> Result<ReplicationDescriptor, CompileError> {
    if let Some(extra) = args.positional.first() {
        return Err(CompileError::Validation(format!(
            "unexpected positional argument `{extra}` in @replication on table `{table}`"
        )));
    }
    let mode_raw = args.named.remove("mode").ok_or_else(|| {
        CompileError::Validation(format!("@replication on table `{table}` requires `mode`"))
    })?;
    let mode = match mode_raw.to_ascii_lowercase().as_str() {
        "sync" => ReplicationMode::Sync,
        "async" => ReplicationMode::Async,
        other => {
            return Err(CompileError::Validation(format!(
                "unknown replication mode `{other}` on table `{table}`"
            )))
        }
    };
    let factor = match args.named.remove("factor") {
        Some(raw) => raw.parse::<u8>().map_err(|_| {
            CompileError::Validation(format!(
                "invalid replication factor `{raw}` on table `{table}`"
            ))
        })?,
        None => 1,
    };
    if factor == 0 {
        return Err(CompileError::Validation(format!(
            "replication factor on table `{table}` must be at least 1"
        )));
    }
    let read_consistency = match args.named.remove("read_consistency") {
        Some(raw) => match raw.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "strong" => ReadConsistency::Strong,
            "snapshot" => ReadConsistency::Snapshot,
            "follower_read" | "follower" => ReadConsistency::FollowerRead,
            "local" => ReadConsistency::Local,
            other => {
                return Err(CompileError::Validation(format!(
                    "unknown read consistency `{other}` on table `{table}`"
                )))
            }
        },
        None => ReadConsistency::Strong,
    };
    args.reject_unknown(&format!("@replication on table `{table}`"))?;
    Ok(ReplicationDescriptor {
        mode,
        factor,
        read_consistency,
    })
}

fn parse_tiering(args: &mut Args, table: &str) -> Result<TieringDescriptor, CompileError> {
    if let Some(extra) = args.positional.first() {
        return Err(CompileError::Validation(format!(
            "unexpected positional argument `{extra}` in @tiering on table `{table}`"
        )));
    }
    let hot_raw = args.named.remove("hot").ok_or_else(|| {
        CompileError::Validation(format!("@tiering on table `{table}` requires `hot`"))
    })?;
    let hot = parse_tier(&hot_raw)?;
    let warm = match args.named.remove("warm") {
        Some(raw) => Some(parse_tier(&raw)?),
        None => None,
    };
    let cold = match args.named.remove("cold") {
        Some(raw) => Some(parse_tier(&raw)?),
        None => None,
    };
    args.reject_unknown(&format!("@tiering on table `{table}`"))?;
    Ok(TieringDescriptor { hot, warm, cold })
}

fn parse_retention(args: &mut Args, table: &str) -> Result<RetentionDescriptor, CompileError> {
    if let Some(extra) = args.positional.first() {
        return Err(CompileError::Validation(format!(
            "unexpected positional argument `{extra}` in @retention on table `{table}`"
        )));
    }
    let max_rows = match args.named.remove("max_rows") {
        Some(raw) => Some(raw.parse::<u64>().map_err(|_| {
            CompileError::Validation(format!(
                "invalid max_rows `{raw}` on table `{table}`"
            ))
        })?),
        None => None,
    };
    let max_age_secs = match args.named.remove("max_age_secs") {
        Some(raw) => Some(raw.parse::<u64>().map_err(|_| {
            CompileError::Validation(format!(
                "invalid max_age_secs `{raw}` on table `{table}`"
            ))
        })?),
        None => None,
    };
    let erase_on_delete = match args.named.remove("erase_on_delete") {
        Some(raw) => parse_bool_str(&raw, "retention")?,
        None => false,
    };
    if max_rows.is_none() && max_age_secs.is_none() && !erase_on_delete {
        return Err(CompileError::Validation(format!(
            "@retention on table `{table}` must specify at least one option"
        )));
    }
    args.reject_unknown(&format!("@retention on table `{table}`"))?;
    Ok(RetentionDescriptor {
        max_rows,
        max_age_secs,
        erase_on_delete,
    })
}

/// Converts a `TableSchema` (for example from SQL DDL) into a `TableEntry`
/// with matching btree index descriptors.
pub(crate) fn entry_from_schema(schema: TableSchema, layout: TableLayout) -> TableEntry {
    let mut entry = TableEntry::new(schema).with_layout(layout);
    let column_names: Vec<String> = entry
        .schema
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect();
    let mut indexes = Vec::new();
    for index in &entry.schema.indexes {
        let columns: Vec<String> = index
            .all_column_indices()
            .map(|idx| column_names[idx].clone())
            .collect();
        indexes.push(IndexDescriptor {
            name: index.name.clone(),
            kind: IndexKind::Btree,
            columns,
            unique: index.unique,
            parameters: BTreeMap::new(),
        });
    }
    indexes.sort_by(|a, b| a.name.cmp(&b.name));
    entry.indexes = indexes;
    entry
}
