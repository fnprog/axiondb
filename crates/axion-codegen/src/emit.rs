//! Deterministic Rust code generator targeting `axion-schema` and `axion-hal`.

use std::fmt::Write as _;

use crate::ast::{AxionSchema, DefaultValue, FieldDef, FieldType, ModelDef};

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

fn rust_base_type(ft: FieldType) -> &'static str {
    match ft {
        FieldType::Int => "i64",
        FieldType::Float => "f64",
        FieldType::Bool => "bool",
        FieldType::Text => "String",
        FieldType::Blob => "Vec<u8>",
        FieldType::Date => "i32",
        FieldType::Timestamp => "i64",
    }
}

fn rust_arg_type(ft: FieldType) -> &'static str {
    match ft {
        FieldType::Int => "i64",
        FieldType::Float => "f64",
        FieldType::Bool => "bool",
        FieldType::Text => "&str",
        FieldType::Blob => "&[u8]",
        FieldType::Date => "i32",
        FieldType::Timestamp => "i64",
    }
}

fn rust_field_type(f: &FieldDef) -> String {
    let base = rust_base_type(f.field_type);
    if f.nullable {
        format!("Option<{base}>")
    } else {
        base.to_string()
    }
}

fn rust_default_expr(f: &FieldDef) -> String {
    match &f.default {
        None => "None".to_string(),
        Some(value) => {
            let expr = match value {
                DefaultValue::Int(v) => format!("Value::Int({v})"),
                DefaultValue::Float(v) => format!("Value::Float({v})"),
                DefaultValue::Bool(v) => format!("Value::Bool({v})"),
                DefaultValue::Text(v) => format!("Value::Text({v:?}.to_string())"),
                DefaultValue::Blob(v) => format!("Value::Blob(vec!{v:?})"),
                DefaultValue::Date(v) => format!("Value::Date({v})"),
                DefaultValue::Timestamp(v) => format!("Value::Timestamp({v})"),
            };
            format!("Some({expr})")
        }
    }
}

fn schema_col_type(ft: FieldType) -> &'static str {
    match ft {
        FieldType::Int => "ColumnType::Int",
        FieldType::Float => "ColumnType::Float",
        FieldType::Bool => "ColumnType::Bool",
        FieldType::Text => "ColumnType::Text",
        FieldType::Blob => "ColumnType::Blob",
        FieldType::Date => "ColumnType::Date",
        FieldType::Timestamp => "ColumnType::Timestamp",
    }
}

fn value_from_field_expr(f: &FieldDef) -> String {
    if f.nullable {
        let inner = match f.field_type {
            FieldType::Int => "Value::Int(*v)",
            FieldType::Float => "Value::Float(*v)",
            FieldType::Bool => "Value::Bool(*v)",
            FieldType::Text => "Value::Text(v.clone())",
            FieldType::Blob => "Value::Blob(v.clone())",
            FieldType::Date => "Value::Date(*v)",
            FieldType::Timestamp => "Value::Timestamp(*v)",
        };
        format!(
            "match &self.{} {{ Some(v) => {inner}, None => Value::Null }}",
            f.name
        )
    } else {
        match f.field_type {
            FieldType::Int => format!("Value::Int(self.{})", f.name),
            FieldType::Float => format!("Value::Float(self.{})", f.name),
            FieldType::Bool => format!("Value::Bool(self.{})", f.name),
            FieldType::Text => format!("Value::Text(self.{}.clone())", f.name),
            FieldType::Blob => format!("Value::Blob(self.{}.clone())", f.name),
            FieldType::Date => format!("Value::Date(self.{})", f.name),
            FieldType::Timestamp => format!("Value::Timestamp(self.{})", f.name),
        }
    }
}

fn value_from_arg_expr(ft: FieldType, arg_name: &str) -> String {
    match ft {
        FieldType::Int => format!("Value::Int({arg_name})"),
        FieldType::Float => format!("Value::Float({arg_name})"),
        FieldType::Bool => format!("Value::Bool({arg_name})"),
        FieldType::Text => format!("Value::Text({arg_name}.to_string())"),
        FieldType::Blob => format!("Value::Blob({arg_name}.to_vec())"),
        FieldType::Date => format!("Value::Date({arg_name})"),
        FieldType::Timestamp => format!("Value::Timestamp({arg_name})"),
    }
}

fn decode_field_expr(f: &FieldDef, idx: usize) -> String {
    let expected = schema_col_type(f.field_type);
    if f.nullable {
        let some_variant = match f.field_type {
            FieldType::Int => "Value::Int(v) => Some(*v)",
            FieldType::Float => "Value::Float(v) => Some(*v)",
            FieldType::Bool => "Value::Bool(v) => Some(*v)",
            FieldType::Text => "Value::Text(v) => Some(v.clone())",
            FieldType::Blob => "Value::Blob(v) => Some(v.clone())",
            FieldType::Date => "Value::Date(v) => Some(*v)",
            FieldType::Timestamp => "Value::Timestamp(v) => Some(*v)",
        };
        format!(
            "match &vals[{idx}] {{ Value::Null => None, {some_variant}, other => return Err(SchemaError::TypeMismatch {{ expected: {expected}, got: format!(\"{{other:?}}\") }}) }}"
        )
    } else {
        let variant = match f.field_type {
            FieldType::Int => "Value::Int(v) => *v",
            FieldType::Float => "Value::Float(v) => *v",
            FieldType::Bool => "Value::Bool(v) => *v",
            FieldType::Text => "Value::Text(v) => v.clone()",
            FieldType::Blob => "Value::Blob(v) => v.clone()",
            FieldType::Date => "Value::Date(v) => *v",
            FieldType::Timestamp => "Value::Timestamp(v) => *v",
        };
        format!(
            "match &vals[{idx}] {{ {variant}, other => return Err(SchemaError::TypeMismatch {{ expected: {expected}, got: format!(\"{{other:?}}\") }}) }}"
        )
    }
}

/// Emits a self-contained, warning-free Rust database module for `schema`.
pub fn generate_rust(schema: &AxionSchema) -> String {
    let mut out = String::with_capacity(4096);
    writeln!(out, "// Auto-generated by axion-codegen. Do not edit by hand.\n").unwrap();
    writeln!(out, "use axion_hal::Environment;").unwrap();
    writeln!(
        out,
        "use axion_schema::{{ColumnDef, ColumnType, SchemaError, TableEngine, TextCollation, Value}};\n"
    )
    .unwrap();

    for model in &schema.models {
        emit_model_struct(&mut out, model);
    }

    writeln!(out, "#[allow(dead_code)]").unwrap();
    writeln!(out, "pub struct GeneratedDb<E: Environment> {{").unwrap();
    writeln!(out, "    engine: TableEngine<E>,").unwrap();
    writeln!(out, "}}\n").unwrap();

    writeln!(out, "#[allow(dead_code)]").unwrap();
    writeln!(out, "impl<E: Environment> GeneratedDb<E> {{").unwrap();
    emit_open_method(&mut out, schema);
    writeln!(out, "    pub fn engine(&self) -> &TableEngine<E> {{").unwrap();
    writeln!(out, "        &self.engine").unwrap();
    writeln!(out, "    }}\n").unwrap();
    writeln!(out, "    pub fn engine_mut(&mut self) -> &mut TableEngine<E> {{").unwrap();
    writeln!(out, "        &mut self.engine").unwrap();
    writeln!(out, "    }}\n").unwrap();

    for model in &schema.models {
        emit_model_methods(&mut out, model);
    }

    writeln!(out, "}}").unwrap();
    out
}

fn emit_model_struct(out: &mut String, model: &ModelDef) {
    writeln!(out, "#[allow(dead_code)]").unwrap();
    writeln!(out, "#[derive(Debug, Clone, PartialEq)]").unwrap();
    writeln!(out, "pub struct {} {{", model.name).unwrap();
    for f in &model.fields {
        writeln!(out, "    pub {}: {},", f.name, rust_field_type(f)).unwrap();
    }
    writeln!(out, "}}\n").unwrap();

    writeln!(out, "#[allow(dead_code)]").unwrap();
    writeln!(out, "impl {} {{", model.name).unwrap();
    writeln!(out, "    pub fn to_values(&self) -> Vec<Value> {{").unwrap();
    writeln!(out, "        vec![").unwrap();
    for f in &model.fields {
        writeln!(out, "            {},", value_from_field_expr(f)).unwrap();
    }
    writeln!(out, "        ]").unwrap();
    writeln!(out, "    }}\n").unwrap();

    writeln!(
        out,
        "    pub fn from_values(vals: &[Value]) -> Result<Self, SchemaError> {{"
    )
    .unwrap();
    writeln!(out, "        if vals.len() != {} {{", model.fields.len()).unwrap();
    writeln!(
        out,
        "            return Err(SchemaError::ParseError(format!(\"expected {} values for {}, got {{}}\", vals.len())));",
        model.fields.len(),
        model.name
    )
    .unwrap();
    writeln!(out, "        }}").unwrap();
    writeln!(out, "        Ok(Self {{").unwrap();
    for (idx, f) in model.fields.iter().enumerate() {
        writeln!(out, "            {}: {},", f.name, decode_field_expr(f, idx)).unwrap();
    }
    writeln!(out, "        }})").unwrap();
    writeln!(out, "    }}").unwrap();
    writeln!(out, "}}\n").unwrap();
}

fn emit_open_method(out: &mut String, schema: &AxionSchema) {
    writeln!(
        out,
        "    pub fn open(env: &mut E, prefix: &str) -> Result<Self, SchemaError> {{"
    )
    .unwrap();
    writeln!(out, "        let mut engine = TableEngine::open(env, prefix)?;").unwrap();

    for model in &schema.models {
        let table = to_snake_case(&model.name);
        writeln!(out, "        engine.create_table(").unwrap();
        writeln!(out, "            \"{table}\",").unwrap();
        writeln!(out, "            vec![").unwrap();
        for f in &model.fields {
            writeln!(
                out,
                "                ColumnDef {{ name: \"{}\".to_string(), col_type: {}, nullable: {}, primary_key: {}, unique: {}, default: {}, generated: None, collation: TextCollation::Binary }},",
                f.name,
                schema_col_type(f.field_type),
                f.nullable,
                f.primary_key,
                f.unique,
                rust_default_expr(f)
            )
            .unwrap();
        }
        writeln!(out, "            ],").unwrap();
        writeln!(out, "            true,").unwrap();
        writeln!(out, "        )?;").unwrap();

        for f in &model.fields {
            if f.indexed && !f.unique && !f.primary_key {
                writeln!(
                    out,
                    "        engine.create_index(\"{table}\", \"idx_{table}_{}\", \"{}\", false, true)?;",
                    f.name, f.name
                )
                .unwrap();
            }
        }
    }

    writeln!(out, "        Ok(Self {{ engine }})").unwrap();
    writeln!(out, "    }}\n").unwrap();
}

fn emit_model_methods(out: &mut String, model: &ModelDef) {
    let table = to_snake_case(&model.name);
    let pk = model.fields.iter().find(|f| f.primary_key).unwrap();
    let pk_arg_ty = rust_arg_type(pk.field_type);
    let pk_val_expr = value_from_arg_expr(pk.field_type, "pk");

    writeln!(
        out,
        "    pub fn insert_{table}(&mut self, row: &{}) -> Result<(), SchemaError> {{",
        model.name
    )
    .unwrap();
    writeln!(
        out,
        "        self.engine.insert_row(\"{table}\", row.to_values())"
    )
    .unwrap();
    writeln!(out, "    }}\n").unwrap();

    writeln!(
        out,
        "    pub fn get_{table}(&self, pk: {pk_arg_ty}) -> Result<Option<{}>, SchemaError> {{",
        model.name
    )
    .unwrap();
    writeln!(
        out,
        "        match self.engine.get_by_pk(\"{table}\", &{pk_val_expr})? {{"
    )
    .unwrap();
    writeln!(
        out,
        "            Some(vals) => Ok(Some({}::from_values(&vals)?)),",
        model.name
    )
    .unwrap();
    writeln!(out, "            None => Ok(None),").unwrap();
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}\n").unwrap();

    writeln!(
        out,
        "    pub fn list_{table}(&self) -> Result<Vec<{}>, SchemaError> {{",
        model.name
    )
    .unwrap();
    writeln!(
        out,
        "        let raw = self.engine.scan_table(\"{table}\")?;"
    )
    .unwrap();
    writeln!(
        out,
        "        raw.iter().map(|r| {}::from_values(r)).collect()",
        model.name
    )
    .unwrap();
    writeln!(out, "    }}\n").unwrap();

    writeln!(
        out,
        "    pub fn delete_{table}(&mut self, pk: {pk_arg_ty}) -> Result<bool, SchemaError> {{"
    )
    .unwrap();
    writeln!(
        out,
        "        let Some(row) = self.engine.get_by_pk(\"{table}\", &{pk_val_expr})? else {{"
    )
    .unwrap();
    writeln!(out, "            return Ok(false);").unwrap();
    writeln!(out, "        }};").unwrap();
    writeln!(
        out,
        "        self.engine.delete_rows(\"{table}\", &[row])?;"
    )
    .unwrap();
    writeln!(out, "        Ok(true)").unwrap();
    writeln!(out, "    }}\n").unwrap();

    for (col_idx, f) in model.fields.iter().enumerate() {
        if f.primary_key || (!f.unique && !f.indexed) {
            continue;
        }
        let arg_ty = rust_arg_type(f.field_type);
        let val_expr = value_from_arg_expr(f.field_type, "val");

        if f.unique {
            writeln!(
                out,
                "    pub fn find_{table}_by_{}(&self, val: {arg_ty}) -> Result<Option<{}>, SchemaError> {{",
                f.name, model.name
            )
            .unwrap();
            writeln!(out, "        let schema = self.engine.get_table(\"{table}\")?;").unwrap();
            writeln!(
                out,
                "        let idx = schema.index_for_column({col_idx}).ok_or_else(|| SchemaError::CorruptCatalog(\"missing unique index\".to_string()))?;"
            )
            .unwrap();
            writeln!(
                out,
                "        let rows = self.engine.lookup_by_index(\"{table}\", idx.id, &{val_expr})?;"
            )
            .unwrap();
            writeln!(
                out,
                "        match rows.first() {{\n            Some(vals) => Ok(Some({}::from_values(vals)?)),\n            None => Ok(None),\n        }}",
                model.name
            )
            .unwrap();
            writeln!(out, "    }}\n").unwrap();
        } else {
            writeln!(
                out,
                "    pub fn find_{table}_by_{}(&self, val: {arg_ty}) -> Result<Vec<{}>, SchemaError> {{",
                f.name, model.name
            )
            .unwrap();
            writeln!(out, "        let schema = self.engine.get_table(\"{table}\")?;").unwrap();
            writeln!(
                out,
                "        let idx = schema.index_for_column({col_idx}).ok_or_else(|| SchemaError::CorruptCatalog(\"missing index\".to_string()))?;"
            )
            .unwrap();
            writeln!(
                out,
                "        let rows = self.engine.lookup_by_index(\"{table}\", idx.id, &{val_expr})?;"
            )
            .unwrap();
            writeln!(
                out,
                "        rows.iter().map(|r| {}::from_values(r)).collect()",
                model.name
            )
            .unwrap();
            writeln!(out, "    }}\n").unwrap();
        }
    }
}
