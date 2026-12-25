//! Deterministic columnar scalar expressions, arithmetic, and multi-column projections.

use axion_hal::{IoError, IoResult};
use axion_schema::{
    cmp_value, format_array, format_date, format_inet, format_timestamp, format_timestamptz,
    format_uuid, parse_array_text, parse_date, parse_inet, parse_timestamp, parse_timestamptz,
    parse_uuid, ColumnType, Value,
};

use crate::array::{push_offset, ColumnArray, ColumnBatch, NullBitmap};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

impl BinaryOp {
    fn name(self) -> &'static str {
        match self {
            BinaryOp::Add => "add",
            BinaryOp::Sub => "sub",
            BinaryOp::Mul => "mul",
            BinaryOp::Div => "div",
            BinaryOp::Mod => "mod",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFunc {
    Abs,
    Round,
    Lower,
    Upper,
    Length,
    Trim,
    Ltrim,
    Rtrim,
    Concat,
    Substr,
    Coalesce,
}

impl ScalarFunc {
    fn name(self) -> &'static str {
        match self {
            ScalarFunc::Abs => "abs",
            ScalarFunc::Round => "round",
            ScalarFunc::Lower => "lower",
            ScalarFunc::Upper => "upper",
            ScalarFunc::Length => "length",
            ScalarFunc::Trim => "trim",
            ScalarFunc::Ltrim => "ltrim",
            ScalarFunc::Rtrim => "rtrim",
            ScalarFunc::Concat => "concat",
            ScalarFunc::Substr => "substr",
            ScalarFunc::Coalesce => "coalesce",
        }
    }
}

/// Deterministic scalar expression evaluated over Arrow-layout column buffers.
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarExpr {
    Column(usize),
    Literal(Value),
    Binary {
        op: BinaryOp,
        left: Box<ScalarExpr>,
        right: Box<ScalarExpr>,
    },
    Neg(Box<ScalarExpr>),
    Func {
        func: ScalarFunc,
        args: Vec<ScalarExpr>,
    },
    Case {
        operand: Option<Box<ScalarExpr>>,
        whens: Vec<(ScalarExpr, ScalarExpr)>,
        else_expr: Option<Box<ScalarExpr>>,
    },
    Cast {
        expr: Box<ScalarExpr>,
        target: ColumnType,
    },
    /// Boolean comparison; NULL operands yield NULL.
    Compare {
        left: Box<ScalarExpr>,
        op: crate::exec::CompareOp,
        right: Box<ScalarExpr>,
    },
    IsNull {
        expr: Box<ScalarExpr>,
        negated: bool,
    },
    IsBool {
        expr: Box<ScalarExpr>,
        value: bool,
        negated: bool,
    },
    Like {
        expr: Box<ScalarExpr>,
        pattern: Box<ScalarExpr>,
        case_insensitive: bool,
        negated: bool,
    },
    LogicalAnd(Box<ScalarExpr>, Box<ScalarExpr>),
    LogicalOr(Box<ScalarExpr>, Box<ScalarExpr>),
    LogicalNot(Box<ScalarExpr>),
}

impl ScalarExpr {
    pub fn col(idx: usize) -> Self {
        ScalarExpr::Column(idx)
    }

    pub fn lit(value: Value) -> Self {
        ScalarExpr::Literal(value)
    }

    pub fn binary(op: BinaryOp, left: ScalarExpr, right: ScalarExpr) -> Self {
        ScalarExpr::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    pub fn add(left: ScalarExpr, right: ScalarExpr) -> Self {
        Self::binary(BinaryOp::Add, left, right)
    }

    pub fn sub(left: ScalarExpr, right: ScalarExpr) -> Self {
        Self::binary(BinaryOp::Sub, left, right)
    }

    pub fn mul(left: ScalarExpr, right: ScalarExpr) -> Self {
        Self::binary(BinaryOp::Mul, left, right)
    }

    pub fn div(left: ScalarExpr, right: ScalarExpr) -> Self {
        Self::binary(BinaryOp::Div, left, right)
    }

    pub fn neg(expr: ScalarExpr) -> Self {
        ScalarExpr::Neg(Box::new(expr))
    }

    pub fn func(func: ScalarFunc, args: Vec<ScalarExpr>) -> Self {
        ScalarExpr::Func { func, args }
    }

    pub fn case(
        operand: Option<Box<ScalarExpr>>,
        whens: Vec<(ScalarExpr, ScalarExpr)>,
        else_expr: Option<Box<ScalarExpr>>,
    ) -> Self {
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        }
    }

    pub fn cast(expr: ScalarExpr, target: ColumnType) -> Self {
        ScalarExpr::Cast {
            expr: Box::new(expr),
            target,
        }
    }

    pub fn compare(left: ScalarExpr, op: crate::exec::CompareOp, right: ScalarExpr) -> Self {
        ScalarExpr::Compare {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    pub fn is_null(expr: ScalarExpr, negated: bool) -> Self {
        ScalarExpr::IsNull {
            expr: Box::new(expr),
            negated,
        }
    }

    pub fn is_bool(expr: ScalarExpr, value: bool, negated: bool) -> Self {
        ScalarExpr::IsBool {
            expr: Box::new(expr),
            value,
            negated,
        }
    }

    pub fn like(
        expr: ScalarExpr,
        pattern: ScalarExpr,
        case_insensitive: bool,
        negated: bool,
    ) -> Self {
        ScalarExpr::Like {
            expr: Box::new(expr),
            pattern: Box::new(pattern),
            case_insensitive,
            negated,
        }
    }

    pub fn logical_and(left: ScalarExpr, right: ScalarExpr) -> Self {
        ScalarExpr::LogicalAnd(Box::new(left), Box::new(right))
    }

    pub fn logical_or(left: ScalarExpr, right: ScalarExpr) -> Self {
        ScalarExpr::LogicalOr(Box::new(left), Box::new(right))
    }

    pub fn logical_not(expr: ScalarExpr) -> Self {
        ScalarExpr::LogicalNot(Box::new(expr))
    }
}

fn invalid(msg: impl Into<String>) -> IoError {
    IoError::InvalidInput(msg.into())
}

fn value_col_type(value: &Value) -> IoResult<ColumnType> {
    match value {
        Value::Null => Err(invalid("NULL literal requires a type hint")),
        Value::Int(_) => Ok(ColumnType::Int),
        Value::Float(_) => Ok(ColumnType::Float),
        Value::Bool(_) => Ok(ColumnType::Bool),
        Value::Text(_) => Ok(ColumnType::Text),
        Value::Blob(_) => Ok(ColumnType::Blob),
        Value::Date(_) => Ok(ColumnType::Date),
        Value::Timestamp(_) => Ok(ColumnType::Timestamp),
        Value::TimestampTz(_) => Ok(ColumnType::TimestampTz),
        Value::Uuid(_) => Ok(ColumnType::Uuid),
        Value::Jsonb(_) => Ok(ColumnType::Jsonb),
        Value::Array(_) => Ok(ColumnType::Array),
        Value::Inet(_) => Ok(ColumnType::Inet),
    }
}

fn is_numeric(ty: ColumnType) -> bool {
    matches!(ty, ColumnType::Int | ColumnType::Float)
}

fn null_column(col_type: ColumnType, n: usize) -> ColumnArray {
    let validity = NullBitmap::new_all_null(n);
    match col_type {
        ColumnType::Int => ColumnArray::Int64 {
            values: vec![0; n],
            validity,
        },
        ColumnType::Float => ColumnArray::Float64 {
            values: vec![0.0; n],
            validity,
        },
        ColumnType::Bool => ColumnArray::Bool {
            values: vec![false; n],
            validity,
        },
        ColumnType::Text => ColumnArray::Utf8 {
            offsets: vec![0; n + 1],
            data: Vec::new(),
            validity,
        },
        ColumnType::Blob => ColumnArray::Binary {
            offsets: vec![0; n + 1],
            data: Vec::new(),
            validity,
        },
        ColumnType::Date => ColumnArray::Date32 {
            values: vec![0; n],
            validity,
        },
        ColumnType::Timestamp => ColumnArray::Timestamp64 {
            values: vec![0; n],
            validity,
        },
        ColumnType::TimestampTz => ColumnArray::Timestamp64 {
            values: vec![0; n],
            validity,
        },
        ColumnType::Uuid | ColumnType::Jsonb | ColumnType::Array | ColumnType::Inet => ColumnArray::Utf8 {
            offsets: vec![0; n + 1],
            data: Vec::new(),
            validity,
        },
    }
}

fn constant_column(value: &Value, col_type: ColumnType, n: usize) -> IoResult<ColumnArray> {
    if value.is_null() {
        return Ok(null_column(col_type, n));
    }
    let validity = NullBitmap::new_all_valid(n);
    match (value, col_type) {
        (Value::Int(v), ColumnType::Int) => Ok(ColumnArray::Int64 {
            values: vec![*v; n],
            validity,
        }),
        (Value::Float(v), ColumnType::Float) => Ok(ColumnArray::Float64 {
            values: vec![*v; n],
            validity,
        }),
        (Value::Bool(v), ColumnType::Bool) => Ok(ColumnArray::Bool {
            values: vec![*v; n],
            validity,
        }),
        (Value::Text(s), ColumnType::Text) => {
            let len = s.len();
            let mut data = Vec::with_capacity(len.saturating_mul(n));
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0);
            for _ in 0..n {
                data.extend_from_slice(s.as_bytes());
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Utf8 {
                offsets,
                data,
                validity,
            })
        }
        (Value::Blob(bytes), ColumnType::Blob) => {
            let len = bytes.len();
            let mut data = Vec::with_capacity(len.saturating_mul(n));
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0);
            for _ in 0..n {
                data.extend_from_slice(bytes);
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Binary {
                offsets,
                data,
                validity,
            })
        }
        (Value::Date(v), ColumnType::Date) => Ok(ColumnArray::Date32 {
            values: vec![*v; n],
            validity,
        }),
        (Value::Timestamp(v), ColumnType::Timestamp) => Ok(ColumnArray::Timestamp64 {
            values: vec![*v; n],
            validity,
        }),
        (Value::TimestampTz(v), ColumnType::TimestampTz) => Ok(ColumnArray::Timestamp64 {
            values: vec![*v; n],
            validity,
        }),
        (Value::Uuid(bytes), ColumnType::Uuid) => {
            let text = axion_schema::format_uuid(bytes);
            let len = text.len();
            let mut data = Vec::with_capacity(len.saturating_mul(n));
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0);
            for _ in 0..n {
                data.extend_from_slice(text.as_bytes());
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Utf8 {
                offsets,
                data,
                validity,
            })
        }
        (Value::Inet(addr), ColumnType::Inet) => {
            let text = axion_schema::format_inet(addr);
            let len = text.len();
            let mut data = Vec::with_capacity(len.saturating_mul(n));
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0);
            for _ in 0..n {
                data.extend_from_slice(text.as_bytes());
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Utf8 { offsets, data, validity })
        }
        (Value::Array(v), ColumnType::Array) => {
            let text = axion_schema::format_array(v);
            let len = text.len();
            let mut data = Vec::with_capacity(len.saturating_mul(n));
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0);
            for _ in 0..n {
                data.extend_from_slice(text.as_bytes());
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Utf8 { offsets, data, validity })
        }
        (Value::Jsonb(v), ColumnType::Jsonb) => {
            let text = v.to_json_string();
            let len = text.len();
            let mut data = Vec::with_capacity(len.saturating_mul(n));
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0);
            for _ in 0..n {
                data.extend_from_slice(text.as_bytes());
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Utf8 {
                offsets,
                data,
                validity,
            })
        }
        (v, t) => Err(invalid(format!(
            "literal {v:?} does not match column type {t:?}"
        ))),
    }
}

fn validate_selection(batch: &ColumnBatch, selection: Option<&[usize]>) -> IoResult<()> {
    if let Some(rows) = selection {
        for &row in rows {
            if row >= batch.num_rows {
                return Err(invalid(format!(
                    "selection row {row} out of bounds for batch of {} rows",
                    batch.num_rows
                )));
            }
        }
    }
    Ok(())
}

fn infer_type(
    batch: &ColumnBatch,
    expr: &ScalarExpr,
    null_hint: Option<ColumnType>,
) -> IoResult<ColumnType> {
    match expr {
        ScalarExpr::Column(idx) => batch
            .schema
            .get(*idx)
            .map(|(_, ty)| *ty)
            .ok_or_else(|| invalid(format!("column index {idx} out of bounds"))),
        ScalarExpr::Literal(Value::Null) => Ok(null_hint.unwrap_or(ColumnType::Int)),
        ScalarExpr::Literal(v) => value_col_type(v),
        ScalarExpr::Neg(inner) => {
            let ty = infer_type(batch, inner, null_hint.filter(|&t| is_numeric(t)))?;
            if !is_numeric(ty) {
                return Err(invalid(format!("neg requires numeric operand, got {ty:?}")));
            }
            Ok(ty)
        }
        ScalarExpr::Binary { left, right, .. } => {
            let hint = null_hint.filter(|&t| is_numeric(t));
            let left_ty = infer_type(batch, left, hint)?;
            let right_ty = infer_type(batch, right, hint.or(Some(left_ty)))?;
            if !is_numeric(left_ty) || !is_numeric(right_ty) {
                return Err(invalid(format!(
                    "arithmetic requires numeric operands, got {left_ty:?} and {right_ty:?}"
                )));
            }
            Ok(
                if left_ty == ColumnType::Float || right_ty == ColumnType::Float {
                    ColumnType::Float
                } else {
                    ColumnType::Int
                },
            )
        }
        ScalarExpr::Func { func, args } => infer_func_type(batch, *func, args, null_hint),
        ScalarExpr::Cast { target, .. } => Ok(*target),
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(operand) = operand {
                infer_type(batch, operand, null_hint)?;
            }
            let mut chosen: Option<ColumnType> = None;
            for (cond, result) in whens {
                if let Some(operand) = operand {
                    infer_type(batch, cond, infer_type(batch, operand, None).ok())?;
                } else {
                    let ty = infer_type(batch, cond, Some(ColumnType::Bool))?;
                    if ty != ColumnType::Bool {
                        return Err(invalid(format!(
                            "CASE WHEN condition must be Bool, got {ty:?}"
                        )));
                    }
                }
                if !matches!(result, ScalarExpr::Literal(Value::Null)) {
                    let ty = infer_type(batch, result, chosen)?;
                    match chosen {
                        None => chosen = Some(ty),
                        Some(existing) if existing == ty => {}
                        Some(existing) => {
                            return Err(invalid(format!(
                                "CASE result types differ: {existing:?} vs {ty:?}"
                            )))
                        }
                    }
                }
            }
            if let Some(else_expr) = else_expr {
                if !matches!(else_expr.as_ref(), ScalarExpr::Literal(Value::Null)) {
                    let ty = infer_type(batch, else_expr, chosen)?;
                    match chosen {
                        None => chosen = Some(ty),
                        Some(existing) if existing == ty => {}
                        Some(existing) => {
                            return Err(invalid(format!(
                                "CASE result types differ: {existing:?} vs {ty:?}"
                            )))
                        }
                    }
                }
            }
            Ok(chosen.or(null_hint).unwrap_or(ColumnType::Int))
        }
        ScalarExpr::Compare { left, right, .. } => {
            infer_type(batch, left, null_hint)?;
            infer_type(batch, right, null_hint)?;
            Ok(ColumnType::Bool)
        }
        ScalarExpr::IsNull { .. }
        | ScalarExpr::IsBool { .. }
        | ScalarExpr::Like { .. }
        | ScalarExpr::LogicalAnd(_, _)
        | ScalarExpr::LogicalOr(_, _)
        | ScalarExpr::LogicalNot(_) => Ok(ColumnType::Bool),
    }
}

fn expect_arity(func: ScalarFunc, args: &[ScalarExpr], min: usize, max: usize) -> IoResult<()> {
    if args.len() < min || args.len() > max {
        if min == max {
            return Err(invalid(format!(
                "{}() expects {min} argument(s), got {}",
                func.name(),
                args.len()
            )));
        }
        return Err(invalid(format!(
            "{}() expects {min}..={max} arguments, got {}",
            func.name(),
            args.len()
        )));
    }
    Ok(())
}

fn require_type(func: ScalarFunc, ty: ColumnType, expected: &[ColumnType]) -> IoResult<()> {
    if expected.contains(&ty) {
        Ok(())
    } else {
        Err(invalid(format!(
            "{}() requires {expected:?}, got {ty:?}",
            func.name()
        )))
    }
}

fn coalesce_type(
    batch: &ColumnBatch,
    args: &[ScalarExpr],
    null_hint: Option<ColumnType>,
) -> IoResult<ColumnType> {
    if args.is_empty() {
        return Err(invalid("coalesce() expects at least 1 argument"));
    }
    let mut chosen = None;
    for arg in args {
        if matches!(arg, ScalarExpr::Literal(Value::Null)) {
            continue;
        }
        let ty = infer_type(batch, arg, None)?;
        match chosen {
            None => chosen = Some(ty),
            Some(existing) if existing == ty => {}
            Some(existing) => {
                return Err(invalid(format!(
                    "coalesce() argument types differ: {existing:?} vs {ty:?}"
                )))
            }
        }
    }
    let chosen = chosen.or(null_hint).unwrap_or(ColumnType::Int);
    for arg in args {
        let ty = infer_type(batch, arg, Some(chosen))?;
        if ty != chosen {
            return Err(invalid(format!(
                "coalesce() argument type {ty:?} does not match {chosen:?}"
            )));
        }
    }
    Ok(chosen)
}

fn infer_func_type(
    batch: &ColumnBatch,
    func: ScalarFunc,
    args: &[ScalarExpr],
    null_hint: Option<ColumnType>,
) -> IoResult<ColumnType> {
    match func {
        ScalarFunc::Lower | ScalarFunc::Upper => {
            expect_arity(func, args, 1, 1)?;
            let ty = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty, &[ColumnType::Text])?;
            Ok(ColumnType::Text)
        }
        ScalarFunc::Length => {
            expect_arity(func, args, 1, 1)?;
            let ty = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty, &[ColumnType::Text, ColumnType::Blob])?;
            Ok(ColumnType::Int)
        }
        ScalarFunc::Abs => {
            expect_arity(func, args, 1, 1)?;
            let ty = infer_type(batch, &args[0], null_hint.filter(|&t| is_numeric(t)))?;
            require_type(func, ty, &[ColumnType::Int, ColumnType::Float])?;
            Ok(ty)
        }
        ScalarFunc::Round => {
            expect_arity(func, args, 1, 2)?;
            let ty = infer_type(batch, &args[0], null_hint.filter(|&t| is_numeric(t)))?;
            require_type(func, ty, &[ColumnType::Int, ColumnType::Float])?;
            if args.len() == 2 {
                let digits_ty = infer_type(batch, &args[1], Some(ColumnType::Int))?;
                require_type(func, digits_ty, &[ColumnType::Int])?;
            }
            Ok(ty)
        }
        ScalarFunc::Coalesce => coalesce_type(batch, args, null_hint),
        ScalarFunc::Concat => {
            expect_arity(func, args, 1, usize::MAX)?;
            for arg in args {
                let ty = infer_type(batch, arg, Some(ColumnType::Text))?;
                require_type(func, ty, &[ColumnType::Text])?;
            }
            Ok(ColumnType::Text)
        }
        ScalarFunc::Substr => {
            expect_arity(func, args, 2, 3)?;
            let ty0 = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty0, &[ColumnType::Text])?;
            let ty1 = infer_type(batch, &args[1], Some(ColumnType::Int))?;
            require_type(func, ty1, &[ColumnType::Int])?;
            if args.len() == 3 {
                let ty2 = infer_type(batch, &args[2], Some(ColumnType::Int))?;
                require_type(func, ty2, &[ColumnType::Int])?;
            }
            Ok(ColumnType::Text)
        }
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
            expect_arity(func, args, 1, 2)?;
            let ty0 = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty0, &[ColumnType::Text])?;
            if args.len() == 2 {
                let ty1 = infer_type(batch, &args[1], Some(ColumnType::Text))?;
                require_type(func, ty1, &[ColumnType::Text])?;
            }
            Ok(ColumnType::Text)
        }
    }
}

fn text_range(offsets: &[u32], data: &[u8], row: usize) -> IoResult<(usize, usize)> {
    if row + 1 >= offsets.len() {
        return Err(invalid("string offsets shorter than column length"));
    }
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    if start > end || end > data.len() {
        return Err(invalid("invalid UTF-8 offsets in columnar buffer"));
    }
    Ok((start, end))
}

fn eval_inner(
    batch: &ColumnBatch,
    selection: Option<&[usize]>,
    expr: &ScalarExpr,
    null_hint: Option<ColumnType>,
) -> IoResult<ColumnArray> {
    let n = selection.map_or(batch.num_rows, |rows| rows.len());
    match expr {
        ScalarExpr::Column(idx) => {
            let col = batch
                .columns
                .get(*idx)
                .ok_or_else(|| invalid(format!("column index {idx} out of bounds")))?;
            match selection {
                Some(rows) => col.take(rows),
                None => Ok(col.clone()),
            }
        }
        ScalarExpr::Literal(Value::Null) => {
            Ok(null_column(null_hint.unwrap_or(ColumnType::Int), n))
        }
        ScalarExpr::Literal(v) => {
            let ty = value_col_type(v)?;
            constant_column(v, ty, n)
        }
        ScalarExpr::Neg(inner) => {
            let ty = infer_type(batch, inner, null_hint.filter(|&t| is_numeric(t)))?;
            if !is_numeric(ty) {
                return Err(invalid(format!("neg requires numeric operand, got {ty:?}")));
            }
            let arr = eval_inner(batch, selection, inner, Some(ty))?;
            eval_neg(&arr)
        }
        ScalarExpr::Binary { op, left, right } => {
            let hint = null_hint.filter(|&t| is_numeric(t));
            let left_ty = infer_type(batch, left, hint)?;
            let right_ty = infer_type(batch, right, hint.or(Some(left_ty)))?;
            if !is_numeric(left_ty) || !is_numeric(right_ty) {
                return Err(invalid(format!(
                    "arithmetic requires numeric operands, got {left_ty:?} and {right_ty:?}"
                )));
            }
            let out_ty = if left_ty == ColumnType::Float || right_ty == ColumnType::Float {
                ColumnType::Float
            } else {
                ColumnType::Int
            };
            let left_arr = eval_inner(batch, selection, left, Some(out_ty))?;
            let right_arr = eval_inner(batch, selection, right, Some(out_ty))?;
            eval_binary(*op, &left_arr, &right_arr, out_ty)
        }
        ScalarExpr::Func { func, args } => eval_func(batch, selection, *func, args, null_hint),
        ScalarExpr::Cast { expr, target } => {
            let arr = eval_inner(batch, selection, expr, None)?;
            let n = arr.len();
            let mut values = Vec::with_capacity(n);
            for row in 0..n {
                let value = arr.get_value(row);
                values.push(cast_value(&value, *target)?);
            }
            column_from_values(*target, &values)
        }
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        } => {
            let ty = infer_type(batch, expr, null_hint)?;
            let n = selection.map_or(batch.num_rows, |rows| rows.len());
            let operand_arr = match operand {
                Some(operand) => Some(eval_inner(batch, selection, operand, None)?),
                None => None,
            };
            let mut cond_arrays = Vec::with_capacity(whens.len());
            let mut result_arrays = Vec::with_capacity(whens.len());
            for (cond, result) in whens {
                let cond_arr = if let Some(operand_arr) = &operand_arr {
                    let cond_val = eval_inner(batch, selection, cond, None)?;
                    let mut out = Vec::with_capacity(n);
                    for row in 0..n {
                        let a = operand_arr.get_value(row);
                        let b = cond_val.get_value(row);
                        out.push(Value::Bool(
                            !a.is_null() && !b.is_null() && cmp_value(&a, &b) == std::cmp::Ordering::Equal,
                        ));
                    }
                    column_from_values(ColumnType::Bool, &out)?
                } else {
                    let arr = eval_inner(batch, selection, cond, Some(ColumnType::Bool))?;
                    if arr.col_type() != ColumnType::Bool {
                        return Err(invalid(format!(
                            "CASE WHEN condition must be Bool, got {:?}",
                            arr.col_type()
                        )));
                    }
                    arr
                };
                cond_arrays.push(cond_arr);
                result_arrays.push(eval_inner(batch, selection, result, Some(ty))?);
            }
            let else_arr = match else_expr {
                Some(expr) => Some(eval_inner(batch, selection, expr, Some(ty))?),
                None => None,
            };
            let mut values = Vec::with_capacity(n);
            for row in 0..n {
                let mut chosen = else_arr
                    .as_ref()
                    .map(|arr| arr.get_value(row))
                    .unwrap_or(Value::Null);
                for (cond_arr, result_arr) in cond_arrays.iter().zip(&result_arrays) {
                    let matched = matches!(cond_arr.get_value(row), Value::Bool(true));
                    if matched {
                        chosen = result_arr.get_value(row);
                        break;
                    }
                }
                values.push(chosen);
            }
            column_from_values(ty, &values)
        }
        ScalarExpr::Compare { left, op, right } => {
            let l_arr = eval_inner(batch, selection, left, None)?;
            let r_arr = eval_inner(batch, selection, right, None)?;
            let n = l_arr.len();
            let mut values = Vec::with_capacity(n);
            for row in 0..n {
                let l = l_arr.get_value(row);
                let r = r_arr.get_value(row);
                if l.is_null() || r.is_null() {
                    values.push(Value::Null);
                } else {
                    let ord = cmp_value(&l, &r);
                    let matched = match op {
                        crate::exec::CompareOp::Eq => ord == std::cmp::Ordering::Equal,
                        crate::exec::CompareOp::Neq => ord != std::cmp::Ordering::Equal,
                        crate::exec::CompareOp::Lt => ord == std::cmp::Ordering::Less,
                        crate::exec::CompareOp::Le => ord != std::cmp::Ordering::Greater,
                        crate::exec::CompareOp::Gt => ord == std::cmp::Ordering::Greater,
                        crate::exec::CompareOp::Ge => ord != std::cmp::Ordering::Less,
                    };
                    values.push(Value::Bool(matched));
                }
            }
            column_from_values(ColumnType::Bool, &values)
        }
        ScalarExpr::IsNull { expr, negated } => {
            let arr = eval_inner(batch, selection, expr, None)?;
            let values: Vec<Value> = (0..arr.len())
                .map(|row| Value::Bool(arr.get_value(row).is_null() ^ *negated))
                .collect();
            column_from_values(ColumnType::Bool, &values)
        }
        ScalarExpr::IsBool {
            expr,
            value,
            negated,
        } => {
            let arr = eval_inner(batch, selection, expr, None)?;
            let values: Vec<Value> = (0..arr.len())
                .map(|row| {
                    let matched = matches!(arr.get_value(row), Value::Bool(b) if b == *value);
                    Value::Bool(matched ^ *negated)
                })
                .collect();
            column_from_values(ColumnType::Bool, &values)
        }
        ScalarExpr::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => {
            let arr = eval_inner(batch, selection, expr, None)?;
            let pat = eval_inner(batch, selection, pattern, None)?;
            let mut values = Vec::with_capacity(arr.len());
            for row in 0..arr.len() {
                let a = arr.get_value(row);
                let p = pat.get_value(row);
                if a.is_null() || p.is_null() {
                    values.push(Value::Null);
                } else if let (Value::Text(text), Value::Text(pat)) = (a, p) {
                    values.push(Value::Bool(
                        like_match(&text, &pat, *case_insensitive) ^ *negated,
                    ));
                } else {
                    return Err(invalid("LIKE requires Text operands"));
                }
            }
            column_from_values(ColumnType::Bool, &values)
        }
        ScalarExpr::LogicalAnd(left, right) | ScalarExpr::LogicalOr(left, right) => {
            let is_and = matches!(expr, ScalarExpr::LogicalAnd(_, _));
            let l_arr = eval_inner(batch, selection, left, None)?;
            let r_arr = eval_inner(batch, selection, right, None)?;
            let mut values = Vec::with_capacity(l_arr.len());
            for row in 0..l_arr.len() {
                let to_tri = |v: Value| -> IoResult<Option<bool>> {
                    match v {
                        Value::Null => Ok(None),
                        Value::Bool(b) => Ok(Some(b)),
                        other => Err(invalid(format!(
                            "boolean operator requires Bool, got {other:?}"
                        ))),
                    }
                };
                let l = to_tri(l_arr.get_value(row))?;
                let r = to_tri(r_arr.get_value(row))?;
                let result = if is_and {
                    match (l, r) {
                        (Some(false), _) | (_, Some(false)) => Some(false),
                        (Some(true), Some(true)) => Some(true),
                        _ => None,
                    }
                } else {
                    match (l, r) {
                        (Some(true), _) | (_, Some(true)) => Some(true),
                        (Some(false), Some(false)) => Some(false),
                        _ => None,
                    }
                };
                values.push(result.map(Value::Bool).unwrap_or(Value::Null));
            }
            column_from_values(ColumnType::Bool, &values)
        }
        ScalarExpr::LogicalNot(inner) => {
            let arr = eval_inner(batch, selection, inner, None)?;
            let mut values = Vec::with_capacity(arr.len());
            for row in 0..arr.len() {
                values.push(match arr.get_value(row) {
                    Value::Null => Value::Null,
                    Value::Bool(b) => Value::Bool(!b),
                    other => {
                        return Err(invalid(format!(
                            "NOT requires Bool, got {other:?}"
                        )))
                    }
                });
            }
            column_from_values(ColumnType::Bool, &values)
        }
    }
}

/// Evaluates one scalar expression over an optional row selection.
pub fn eval_expr(
    batch: &ColumnBatch,
    selection: Option<&[usize]>,
    expr: &ScalarExpr,
) -> IoResult<ColumnArray> {
    validate_selection(batch, selection)?;
    let ty = infer_type(batch, expr, None)?;
    eval_inner(batch, selection, expr, Some(ty))
}

/// Multi-column projection with default output names (`column` or `expr_<i>`).
pub fn project_batch(batch: &ColumnBatch, exprs: &[ScalarExpr]) -> IoResult<ColumnBatch> {
    let projections: Vec<(String, ScalarExpr)> = exprs
        .iter()
        .enumerate()
        .map(|(i, expr)| {
            let name = match expr {
                ScalarExpr::Column(idx) => batch
                    .schema
                    .get(*idx)
                    .map(|(name, _)| name.clone())
                    .unwrap_or_else(|| format!("expr_{i}")),
                _ => format!("expr_{i}"),
            };
            (name, expr.clone())
        })
        .collect();
    project_batch_named(batch, None, &projections)
}

/// Multi-column projection restricted to `selection` row indices.
pub fn project_batch_selected(
    batch: &ColumnBatch,
    selection: &[usize],
    exprs: &[ScalarExpr],
) -> IoResult<ColumnBatch> {
    let projections: Vec<(String, ScalarExpr)> = exprs
        .iter()
        .enumerate()
        .map(|(i, expr)| {
            let name = match expr {
                ScalarExpr::Column(idx) => batch
                    .schema
                    .get(*idx)
                    .map(|(name, _)| name.clone())
                    .unwrap_or_else(|| format!("expr_{i}")),
                _ => format!("expr_{i}"),
            };
            (name, expr.clone())
        })
        .collect();
    project_batch_named(batch, Some(selection), &projections)
}

/// Multi-column named projection over `batch` (optionally restricted to `selection`).
pub fn project_batch_named(
    batch: &ColumnBatch,
    selection: Option<&[usize]>,
    projections: &[(String, ScalarExpr)],
) -> IoResult<ColumnBatch> {
    validate_selection(batch, selection)?;
    let n = selection.map_or(batch.num_rows, |rows| rows.len());
    let mut schema = Vec::with_capacity(projections.len());
    let mut columns = Vec::with_capacity(projections.len());
    for (name, expr) in projections {
        let ty = infer_type(batch, expr, None)?;
        let arr = eval_inner(batch, selection, expr, Some(ty))?;
        schema.push((name.clone(), ty));
        columns.push(arr);
    }
    Ok(ColumnBatch::new(schema, columns, n))
}

fn eval_neg(arr: &ColumnArray) -> IoResult<ColumnArray> {
    match arr {
        ColumnArray::Int64 { values, validity } => {
            let n = arr.len();
            let mut out = Vec::with_capacity(n);
            let mut out_valid = NullBitmap::new_empty();
            for row in 0..n {
                if validity.is_valid(row) {
                    out_valid.push(true);
                    out.push(
                        values[row]
                            .checked_neg()
                            .ok_or_else(|| invalid("integer overflow in neg"))?,
                    );
                } else {
                    out_valid.push(false);
                    out.push(0);
                }
            }
            Ok(ColumnArray::Int64 {
                values: out,
                validity: out_valid,
            })
        }
        ColumnArray::Float64 { values, validity } => {
            let n = arr.len();
            let mut out = Vec::with_capacity(n);
            let mut out_valid = NullBitmap::new_empty();
            for row in 0..n {
                if validity.is_valid(row) {
                    out_valid.push(true);
                    out.push(-values[row]);
                } else {
                    out_valid.push(false);
                    out.push(0.0);
                }
            }
            Ok(ColumnArray::Float64 {
                values: out,
                validity: out_valid,
            })
        }
        other => Err(invalid(format!(
            "neg requires numeric column, got {:?}",
            other.col_type()
        ))),
    }
}

fn as_f64_at(arr: &ColumnArray, row: usize) -> IoResult<f64> {
    match arr {
        ColumnArray::Int64 { values, .. } => Ok(values[row] as f64),
        ColumnArray::Float64 { values, .. } => Ok(values[row]),
        other => Err(invalid(format!(
            "expected numeric column, got {:?}",
            other.col_type()
        ))),
    }
}

fn eval_binary(
    op: BinaryOp,
    left: &ColumnArray,
    right: &ColumnArray,
    out_ty: ColumnType,
) -> IoResult<ColumnArray> {
    let n = left.len();
    if right.len() != n {
        return Err(invalid("binary expression operand length mismatch"));
    }
    match out_ty {
        ColumnType::Int => {
            let (
                ColumnArray::Int64 {
                    values: lv,
                    validity: lvalid,
                },
                ColumnArray::Int64 {
                    values: rv,
                    validity: rvalid,
                },
            ) = (left, right)
            else {
                return Err(invalid(format!(
                    "integer arithmetic requires Int64 buffers, got {:?} and {:?}",
                    left.col_type(),
                    right.col_type()
                )));
            };
            let mut values = Vec::with_capacity(n);
            let mut validity = NullBitmap::new_empty();
            for row in 0..n {
                let valid = lvalid.is_valid(row) && rvalid.is_valid(row);
                validity.push(valid);
                if !valid {
                    values.push(0);
                    continue;
                }
                let l = lv[row];
                let r = rv[row];
                let value = match op {
                    BinaryOp::Add => l.checked_add(r),
                    BinaryOp::Sub => l.checked_sub(r),
                    BinaryOp::Mul => l.checked_mul(r),
                    BinaryOp::Div => {
                        if r == 0 {
                            return Err(invalid("division by zero in columnar division"));
                        }
                        l.checked_div(r)
                    }
                    BinaryOp::Mod => {
                        if r == 0 {
                            return Err(invalid("division by zero in columnar modulo"));
                        }
                        l.checked_rem(r)
                    }
                }
                .ok_or_else(|| invalid(format!("integer overflow in {}", op.name())))?;
                values.push(value);
            }
            Ok(ColumnArray::Int64 { values, validity })
        }
        ColumnType::Float => {
            let lvalid = left.validity();
            let rvalid = right.validity();
            let mut values = Vec::with_capacity(n);
            let mut validity = NullBitmap::new_empty();
            for row in 0..n {
                let valid = lvalid.is_valid(row) && rvalid.is_valid(row);
                validity.push(valid);
                if !valid {
                    values.push(0.0);
                    continue;
                }
                let l = as_f64_at(left, row)?;
                let r = as_f64_at(right, row)?;
                let value = match op {
                    BinaryOp::Add => l + r,
                    BinaryOp::Sub => l - r,
                    BinaryOp::Mul => l * r,
                    BinaryOp::Div => l / r,
                    BinaryOp::Mod => l % r,
                };
                values.push(value);
            }
            Ok(ColumnArray::Float64 { values, validity })
        }
        other => Err(invalid(format!(
            "arithmetic output type must be Int or Float, got {other:?}"
        ))),
    }
}

fn eval_func(
    batch: &ColumnBatch,
    selection: Option<&[usize]>,
    func: ScalarFunc,
    args: &[ScalarExpr],
    null_hint: Option<ColumnType>,
) -> IoResult<ColumnArray> {
    match func {
        ScalarFunc::Lower | ScalarFunc::Upper => {
            expect_arity(func, args, 1, 1)?;
            let ty = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty, &[ColumnType::Text])?;
            let arr = eval_inner(batch, selection, &args[0], Some(ColumnType::Text))?;
            apply_case(&arr, matches!(func, ScalarFunc::Upper))
        }
        ScalarFunc::Length => {
            expect_arity(func, args, 1, 1)?;
            let ty = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty, &[ColumnType::Text, ColumnType::Blob])?;
            let arr = eval_inner(batch, selection, &args[0], Some(ty))?;
            apply_length(&arr)
        }
        ScalarFunc::Abs => {
            expect_arity(func, args, 1, 1)?;
            let ty = infer_type(batch, &args[0], null_hint.filter(|&t| is_numeric(t)))?;
            require_type(func, ty, &[ColumnType::Int, ColumnType::Float])?;
            let arr = eval_inner(batch, selection, &args[0], Some(ty))?;
            apply_abs(&arr)
        }
        ScalarFunc::Round => {
            expect_arity(func, args, 1, 2)?;
            let ty = infer_type(batch, &args[0], null_hint.filter(|&t| is_numeric(t)))?;
            require_type(func, ty, &[ColumnType::Int, ColumnType::Float])?;
            let value = eval_inner(batch, selection, &args[0], Some(ty))?;
            let digits = if args.len() == 2 {
                let dty = infer_type(batch, &args[1], Some(ColumnType::Int))?;
                require_type(func, dty, &[ColumnType::Int])?;
                Some(eval_inner(
                    batch,
                    selection,
                    &args[1],
                    Some(ColumnType::Int),
                )?)
            } else {
                None
            };
            apply_round(&value, digits.as_ref())
        }
        ScalarFunc::Coalesce => {
            let chosen = coalesce_type(batch, args, null_hint)?;
            let mut arrays = Vec::with_capacity(args.len());
            for arg in args {
                let ty = infer_type(batch, arg, Some(chosen))?;
                if ty != chosen {
                    return Err(invalid(format!(
                        "coalesce() argument type {ty:?} does not match {chosen:?}"
                    )));
                }
                arrays.push(eval_inner(batch, selection, arg, Some(chosen))?);
            }
            coalesce_arrays(&arrays)
        }
        ScalarFunc::Concat => {
            expect_arity(func, args, 1, usize::MAX)?;
            let mut arrays = Vec::with_capacity(args.len());
            for arg in args {
                let ty = infer_type(batch, arg, Some(ColumnType::Text))?;
                require_type(func, ty, &[ColumnType::Text])?;
                arrays.push(eval_inner(batch, selection, arg, Some(ColumnType::Text))?);
            }
            concat_arrays(&arrays)
        }
        ScalarFunc::Substr => {
            expect_arity(func, args, 2, 3)?;
            let ty0 = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty0, &[ColumnType::Text])?;
            let ty1 = infer_type(batch, &args[1], Some(ColumnType::Int))?;
            require_type(func, ty1, &[ColumnType::Int])?;
            let text = eval_inner(batch, selection, &args[0], Some(ColumnType::Text))?;
            let start = eval_inner(batch, selection, &args[1], Some(ColumnType::Int))?;
            let len = if args.len() == 3 {
                let ty2 = infer_type(batch, &args[2], Some(ColumnType::Int))?;
                require_type(func, ty2, &[ColumnType::Int])?;
                Some(eval_inner(
                    batch,
                    selection,
                    &args[2],
                    Some(ColumnType::Int),
                )?)
            } else {
                None
            };
            apply_substr(&text, &start, len.as_ref())
        }
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
            expect_arity(func, args, 1, 2)?;
            let ty0 = infer_type(batch, &args[0], Some(ColumnType::Text))?;
            require_type(func, ty0, &[ColumnType::Text])?;
            let text = eval_inner(batch, selection, &args[0], Some(ColumnType::Text))?;
            let chars = if args.len() == 2 {
                let ty1 = infer_type(batch, &args[1], Some(ColumnType::Text))?;
                require_type(func, ty1, &[ColumnType::Text])?;
                Some(eval_inner(
                    batch,
                    selection,
                    &args[1],
                    Some(ColumnType::Text),
                )?)
            } else {
                None
            };
            let (do_left, do_right) = match func {
                ScalarFunc::Trim => (true, true),
                ScalarFunc::Ltrim => (true, false),
                ScalarFunc::Rtrim => (false, true),
                _ => unreachable!(),
            };
            apply_trim(&text, chars.as_ref(), do_left, do_right)
        }
    }
}

fn utf8_parts(arr: &ColumnArray) -> IoResult<(&[u32], &[u8], &NullBitmap)> {
    match arr {
        ColumnArray::Utf8 {
            offsets,
            data,
            validity,
        } => Ok((offsets, data, validity)),
        other => Err(invalid(format!(
            "expected Utf8 column, got {:?}",
            other.col_type()
        ))),
    }
}

fn int_parts(arr: &ColumnArray) -> IoResult<(&[i64], &NullBitmap)> {
    match arr {
        ColumnArray::Int64 { values, validity } => Ok((values, validity)),
        other => Err(invalid(format!(
            "expected Int64 column, got {:?}",
            other.col_type()
        ))),
    }
}

fn apply_case(arr: &ColumnArray, upper: bool) -> IoResult<ColumnArray> {
    let (offsets, data, validity) = utf8_parts(arr)?;
    let n = arr.len();
    let mut out_off = Vec::with_capacity(n + 1);
    out_off.push(0);
    let mut out_data = Vec::new();
    let mut out_valid = NullBitmap::new_empty();
    for row in 0..n {
        if validity.is_valid(row) {
            out_valid.push(true);
            let (start, end) = text_range(offsets, data, row)?;
            let text = std::str::from_utf8(&data[start..end])
                .map_err(|e| invalid(format!("invalid UTF-8 in lower/upper: {e}")))?;
            if upper {
                out_data.extend_from_slice(text.to_uppercase().as_bytes());
            } else {
                out_data.extend_from_slice(text.to_lowercase().as_bytes());
            }
        } else {
            out_valid.push(false);
        }
        push_offset(&mut out_off, out_data.len())?;
    }
    Ok(ColumnArray::Utf8 {
        offsets: out_off,
        data: out_data,
        validity: out_valid,
    })
}

fn apply_length(arr: &ColumnArray) -> IoResult<ColumnArray> {
    let n = arr.len();
    let mut values = Vec::with_capacity(n);
    let mut validity = NullBitmap::new_empty();
    match arr {
        ColumnArray::Utf8 {
            offsets,
            data,
            validity: src_valid,
        } => {
            for row in 0..n {
                if src_valid.is_valid(row) {
                    validity.push(true);
                    let (start, end) = text_range(offsets, data, row)?;
                    let text = std::str::from_utf8(&data[start..end])
                        .map_err(|e| invalid(format!("invalid UTF-8 in length: {e}")))?;
                    values.push(text.chars().count() as i64);
                } else {
                    validity.push(false);
                    values.push(0);
                }
            }
        }
        ColumnArray::Binary {
            offsets,
            data,
            validity: src_valid,
        } => {
            for row in 0..n {
                if src_valid.is_valid(row) {
                    validity.push(true);
                    let (start, end) = text_range(offsets, data, row)?;
                    values.push((end - start) as i64);
                } else {
                    validity.push(false);
                    values.push(0);
                }
            }
        }
        other => {
            return Err(invalid(format!(
                "length() requires Text or Blob, got {:?}",
                other.col_type()
            )))
        }
    }
    Ok(ColumnArray::Int64 { values, validity })
}

fn apply_abs(arr: &ColumnArray) -> IoResult<ColumnArray> {
    let n = arr.len();
    match arr {
        ColumnArray::Int64 { values, validity } => {
            let mut out = Vec::with_capacity(n);
            let mut out_valid = NullBitmap::new_empty();
            for row in 0..n {
                if validity.is_valid(row) {
                    out_valid.push(true);
                    out.push(
                        values[row]
                            .checked_abs()
                            .ok_or_else(|| invalid("abs() integer overflow"))?,
                    );
                } else {
                    out_valid.push(false);
                    out.push(0);
                }
            }
            Ok(ColumnArray::Int64 {
                values: out,
                validity: out_valid,
            })
        }
        ColumnArray::Float64 { values, validity } => {
            let mut out = Vec::with_capacity(n);
            let mut out_valid = NullBitmap::new_empty();
            for row in 0..n {
                if validity.is_valid(row) {
                    out_valid.push(true);
                    out.push(values[row].abs());
                } else {
                    out_valid.push(false);
                    out.push(0.0);
                }
            }
            Ok(ColumnArray::Float64 {
                values: out,
                validity: out_valid,
            })
        }
        other => Err(invalid(format!(
            "abs() requires numeric column, got {:?}",
            other.col_type()
        ))),
    }
}

fn apply_round(value: &ColumnArray, digits: Option<&ColumnArray>) -> IoResult<ColumnArray> {
    let n = value.len();
    let digits_arr = match digits {
        Some(arr) => {
            if arr.len() != n {
                return Err(invalid("round() operand length mismatch"));
            }
            Some(int_parts(arr)?)
        }
        None => None,
    };
    match value {
        ColumnArray::Int64 { values, validity } => {
            let mut out = Vec::with_capacity(n);
            let mut out_valid = NullBitmap::new_empty();
            for row in 0..n {
                let d_valid = digits_arr.as_ref().map_or(true, |(_, v)| v.is_valid(row));
                if validity.is_valid(row) && d_valid {
                    let d = match digits_arr {
                        Some((dv, _)) => dv[row] as i32,
                        None => 0,
                    };
                    let v = values[row];
                    let rounded = if d >= 0 {
                        v
                    } else {
                        if d == i32::MIN {
                            return Err(invalid("round() digits out of range"));
                        }
                        let factor = 10f64.powi(-d);
                        ((v as f64 / factor).round() * factor) as i64
                    };
                    out_valid.push(true);
                    out.push(rounded);
                } else {
                    out_valid.push(false);
                    out.push(0);
                }
            }
            Ok(ColumnArray::Int64 {
                values: out,
                validity: out_valid,
            })
        }
        ColumnArray::Float64 { values, validity } => {
            let mut out = Vec::with_capacity(n);
            let mut out_valid = NullBitmap::new_empty();
            for row in 0..n {
                let d_valid = digits_arr.as_ref().map_or(true, |(_, v)| v.is_valid(row));
                if validity.is_valid(row) && d_valid {
                    let d = match digits_arr {
                        Some((dv, _)) => dv[row] as i32,
                        None => 0,
                    };
                    let factor = 10f64.powi(d);
                    out_valid.push(true);
                    out.push((values[row] * factor).round() / factor);
                } else {
                    out_valid.push(false);
                    out.push(0.0);
                }
            }
            Ok(ColumnArray::Float64 {
                values: out,
                validity: out_valid,
            })
        }
        other => Err(invalid(format!(
            "round() requires numeric column, got {:?}",
            other.col_type()
        ))),
    }
}

fn coalesce_arrays(args: &[ColumnArray]) -> IoResult<ColumnArray> {
    if args.is_empty() {
        return Err(invalid("coalesce() expects at least 1 argument"));
    }
    let n = args[0].len();
    let ty = args[0].col_type();
    for arg in args {
        if arg.len() != n {
            return Err(invalid("coalesce() argument length mismatch"));
        }
        if arg.col_type() != ty {
            return Err(invalid("coalesce() argument type mismatch"));
        }
    }
    match ty {
        ColumnType::Int => {
            let parts = args.iter().map(int_parts).collect::<IoResult<Vec<_>>>()?;
            let mut values = Vec::with_capacity(n);
            let mut validity = NullBitmap::new_empty();
            for row in 0..n {
                match parts
                    .iter()
                    .find(|(_, valid)| valid.is_valid(row))
                    .map(|(vals, _)| vals[row])
                {
                    Some(v) => {
                        validity.push(true);
                        values.push(v);
                    }
                    None => {
                        validity.push(false);
                        values.push(0);
                    }
                }
            }
            Ok(ColumnArray::Int64 { values, validity })
        }
        ColumnType::Float => {
            let parts = args
                .iter()
                .map(|a| match a {
                    ColumnArray::Float64 { values, validity } => Ok((values.as_slice(), validity)),
                    _ => Err(invalid("coalesce() Float column mismatch")),
                })
                .collect::<IoResult<Vec<_>>>()?;
            let mut values = Vec::with_capacity(n);
            let mut validity = NullBitmap::new_empty();
            for row in 0..n {
                match parts
                    .iter()
                    .find(|(_, valid)| valid.is_valid(row))
                    .map(|(vals, _)| vals[row])
                {
                    Some(v) => {
                        validity.push(true);
                        values.push(v);
                    }
                    None => {
                        validity.push(false);
                        values.push(0.0);
                    }
                }
            }
            Ok(ColumnArray::Float64 { values, validity })
        }
        ColumnType::Bool => {
            let parts = args
                .iter()
                .map(|a| match a {
                    ColumnArray::Bool { values, validity } => Ok((values.as_slice(), validity)),
                    _ => Err(invalid("coalesce() Bool column mismatch")),
                })
                .collect::<IoResult<Vec<_>>>()?;
            let mut values = Vec::with_capacity(n);
            let mut validity = NullBitmap::new_empty();
            for row in 0..n {
                match parts
                    .iter()
                    .find(|(_, valid)| valid.is_valid(row))
                    .map(|(vals, _)| vals[row])
                {
                    Some(v) => {
                        validity.push(true);
                        values.push(v);
                    }
                    None => {
                        validity.push(false);
                        values.push(false);
                    }
                }
            }
            Ok(ColumnArray::Bool { values, validity })
        }
        ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => {
            let parts = args.iter().map(utf8_parts).collect::<IoResult<Vec<_>>>()?;
            build_coalesced_bytes(&parts, n, true)
        }
        ColumnType::Blob => {
            let parts = args
                .iter()
                .map(binary_parts)
                .collect::<IoResult<Vec<_>>>()?;
            build_coalesced_bytes(&parts, n, false)
        }
        ColumnType::Date => {
            let parts = args
                .iter()
                .map(|a| match a {
                    ColumnArray::Date32 { values, validity } => Ok((values.as_slice(), validity)),
                    _ => Err(invalid("coalesce() Date column mismatch")),
                })
                .collect::<IoResult<Vec<_>>>()?;
            let mut values = Vec::with_capacity(n);
            let mut validity = NullBitmap::new_empty();
            for row in 0..n {
                match parts
                    .iter()
                    .find(|(_, valid)| valid.is_valid(row))
                    .map(|(vals, _)| vals[row])
                {
                    Some(v) => {
                        validity.push(true);
                        values.push(v);
                    }
                    None => {
                        validity.push(false);
                        values.push(0);
                    }
                }
            }
            Ok(ColumnArray::Date32 { values, validity })
        }
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            let parts = args
                .iter()
                .map(|a| match a {
                    ColumnArray::Timestamp64 { values, validity } => {
                        Ok((values.as_slice(), validity))
                    }
                    _ => Err(invalid("coalesce() Timestamp column mismatch")),
                })
                .collect::<IoResult<Vec<_>>>()?;
            let mut values = Vec::with_capacity(n);
            let mut validity = NullBitmap::new_empty();
            for row in 0..n {
                match parts
                    .iter()
                    .find(|(_, valid)| valid.is_valid(row))
                    .map(|(vals, _)| vals[row])
                {
                    Some(v) => {
                        validity.push(true);
                        values.push(v);
                    }
                    None => {
                        validity.push(false);
                        values.push(0);
                    }
                }
            }
            Ok(ColumnArray::Timestamp64 { values, validity })
        }
    }
}

fn binary_parts(arr: &ColumnArray) -> IoResult<(&[u32], &[u8], &NullBitmap)> {
    match arr {
        ColumnArray::Binary {
            offsets,
            data,
            validity,
        } => Ok((offsets, data, validity)),
        other => Err(invalid(format!(
            "expected Binary column, got {:?}",
            other.col_type()
        ))),
    }
}

fn build_coalesced_bytes(
    parts: &[(&[u32], &[u8], &NullBitmap)],
    n: usize,
    is_utf8: bool,
) -> IoResult<ColumnArray> {
    let mut offsets = Vec::with_capacity(n + 1);
    offsets.push(0);
    let mut data = Vec::new();
    let mut validity = NullBitmap::new_empty();
    for row in 0..n {
        let chosen = parts.iter().find(|(_, _, valid)| valid.is_valid(row));
        match chosen {
            Some((offs, src_data, _)) => {
                validity.push(true);
                let (start, end) = text_range(offs, src_data, row)?;
                data.extend_from_slice(&src_data[start..end]);
            }
            None => validity.push(false),
        }
        push_offset(&mut offsets, data.len())?;
    }
    if is_utf8 {
        Ok(ColumnArray::Utf8 {
            offsets,
            data,
            validity,
        })
    } else {
        Ok(ColumnArray::Binary {
            offsets,
            data,
            validity,
        })
    }
}

fn concat_arrays(args: &[ColumnArray]) -> IoResult<ColumnArray> {
    if args.is_empty() {
        return Err(invalid("concat() expects at least 1 argument"));
    }
    let n = args[0].len();
    let mut parts = Vec::with_capacity(args.len());
    for arg in args {
        if arg.len() != n {
            return Err(invalid("concat() argument length mismatch"));
        }
        parts.push(utf8_parts(arg)?);
    }
    let mut offsets = Vec::with_capacity(n + 1);
    offsets.push(0);
    let mut data = Vec::new();
    for row in 0..n {
        for (offs, src_data, valid) in &parts {
            if valid.is_valid(row) {
                let (start, end) = text_range(offs, src_data, row)?;
                data.extend_from_slice(&src_data[start..end]);
            }
        }
        push_offset(&mut offsets, data.len())?;
    }
    Ok(ColumnArray::Utf8 {
        offsets,
        data,
        validity: NullBitmap::new_all_valid(n),
    })
}

fn apply_substr(
    text: &ColumnArray,
    start: &ColumnArray,
    len: Option<&ColumnArray>,
) -> IoResult<ColumnArray> {
    let n = text.len();
    let (t_off, t_data, t_valid) = utf8_parts(text)?;
    let (s_vals, s_valid) = int_parts(start)?;
    if start.len() != n || len.is_some_and(|l| l.len() != n) {
        return Err(invalid("substr() operand length mismatch"));
    }
    let len_parts = match len {
        Some(arr) => Some(int_parts(arr)?),
        None => None,
    };
    let mut out_off = Vec::with_capacity(n + 1);
    out_off.push(0);
    let mut out_data = Vec::new();
    let mut out_valid = NullBitmap::new_empty();
    for row in 0..n {
        let l_valid = len_parts.as_ref().map_or(true, |(_, v)| v.is_valid(row));
        if !t_valid.is_valid(row) || !s_valid.is_valid(row) || !l_valid {
            out_valid.push(false);
            push_offset(&mut out_off, out_data.len())?;
            continue;
        }
        let (ts, te) = text_range(t_off, t_data, row)?;
        let src = std::str::from_utf8(&t_data[ts..te])
            .map_err(|e| invalid(format!("invalid UTF-8 in substr: {e}")))?;
        let start_raw = s_vals[row];
        let start_idx = if start_raw <= 1 {
            0
        } else {
            (start_raw - 1) as usize
        };
        let chars: Vec<char> = src.chars().collect();
        let length = match len_parts {
            Some((lv, _)) => {
                let l = lv[row];
                if l < 0 {
                    return Err(invalid("substr length must be non-negative"));
                }
                Some(l as usize)
            }
            None => None,
        };
        let slice: String = if start_idx >= chars.len() {
            String::new()
        } else {
            let end = length
                .map(|l| start_idx.saturating_add(l).min(chars.len()))
                .unwrap_or(chars.len());
            chars[start_idx..end].iter().collect()
        };
        out_valid.push(true);
        out_data.extend_from_slice(slice.as_bytes());
        push_offset(&mut out_off, out_data.len())?;
    }
    Ok(ColumnArray::Utf8 {
        offsets: out_off,
        data: out_data,
        validity: out_valid,
    })
}

fn apply_trim(
    text: &ColumnArray,
    chars: Option<&ColumnArray>,
    do_left: bool,
    do_right: bool,
) -> IoResult<ColumnArray> {
    let n = text.len();
    let (t_off, t_data, t_valid) = utf8_parts(text)?;
    let chars_parts = match chars {
        Some(arr) => {
            if arr.len() != n {
                return Err(invalid("trim() operand length mismatch"));
            }
            Some(utf8_parts(arr)?)
        }
        None => None,
    };
    let mut out_off = Vec::with_capacity(n + 1);
    out_off.push(0);
    let mut out_data = Vec::new();
    let mut out_valid = NullBitmap::new_empty();
    for row in 0..n {
        let c_valid = chars_parts
            .as_ref()
            .map_or(true, |(_, _, v)| v.is_valid(row));
        if !t_valid.is_valid(row) || !c_valid {
            out_valid.push(false);
            push_offset(&mut out_off, out_data.len())?;
            continue;
        }
        let (ts, te) = text_range(t_off, t_data, row)?;
        let src = std::str::from_utf8(&t_data[ts..te])
            .map_err(|e| invalid(format!("invalid UTF-8 in trim: {e}")))?;
        let char_set: Option<Vec<char>> = match chars_parts {
            Some((coff, cdata, _)) => {
                let (cs, ce) = text_range(coff, cdata, row)?;
                let raw = std::str::from_utf8(&cdata[cs..ce])
                    .map_err(|e| invalid(format!("invalid UTF-8 in trim chars: {e}")))?;
                Some(raw.chars().collect())
            }
            None => None,
        };
        let should_trim = |ch: char| match &char_set {
            Some(set) => set.contains(&ch),
            None => ch.is_whitespace(),
        };
        let start_byte = if do_left {
            src.char_indices()
                .find(|(_, c)| !should_trim(*c))
                .map(|(i, _)| i)
                .unwrap_or(src.len())
        } else {
            0
        };
        let end_byte = if do_right && start_byte < src.len() {
            let mut last_end = start_byte;
            for (i, c) in src[start_byte..].char_indices() {
                if !should_trim(c) {
                    last_end = start_byte + i + c.len_utf8();
                }
            }
            last_end
        } else {
            src.len()
        };
        out_valid.push(true);
        if start_byte < end_byte {
            out_data.extend_from_slice(&src.as_bytes()[start_byte..end_byte]);
        }
        push_offset(&mut out_off, out_data.len())?;
    }
    Ok(ColumnArray::Utf8 {
        offsets: out_off,
        data: out_data,
        validity: out_valid,
    })
}

/// Infers the output column type of a scalar expression against a schema.
pub fn infer_expr_type(
    schema: &[(String, ColumnType)],
    expr: &ScalarExpr,
) -> IoResult<ColumnType> {
    let columns: Vec<ColumnArray> = schema
        .iter()
        .map(|(_, ty)| null_column(*ty, 0))
        .collect();
    let batch = ColumnBatch::new(schema.to_vec(), columns, 0);
    infer_type(&batch, expr, None)
}

/// Builds a typed `ColumnArray` from already-cast row values.
fn column_from_values(ty: ColumnType, values: &[Value]) -> IoResult<ColumnArray> {
    let mut validity = NullBitmap::new_empty();
    let bad = |v: &Value| invalid(format!("value {v:?} does not match cast target {ty:?}"));
    match ty {
        ColumnType::Int => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                if v.is_null() {
                    validity.push(false);
                    out.push(0);
                } else if let Value::Int(x) = v {
                    validity.push(true);
                    out.push(*x);
                } else {
                    return Err(bad(v));
                }
            }
            Ok(ColumnArray::Int64 {
                values: out,
                validity,
            })
        }
        ColumnType::Float => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                if v.is_null() {
                    validity.push(false);
                    out.push(0.0);
                } else if let Value::Float(x) = v {
                    validity.push(true);
                    out.push(*x);
                } else {
                    return Err(bad(v));
                }
            }
            Ok(ColumnArray::Float64 {
                values: out,
                validity,
            })
        }
        ColumnType::Bool => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                if v.is_null() {
                    validity.push(false);
                    out.push(false);
                } else if let Value::Bool(x) = v {
                    validity.push(true);
                    out.push(*x);
                } else {
                    return Err(bad(v));
                }
            }
            Ok(ColumnArray::Bool {
                values: out,
                validity,
            })
        }
        ColumnType::Text
        | ColumnType::Jsonb
        | ColumnType::Uuid
        | ColumnType::Array
        | ColumnType::Inet => {
            let mut offsets = vec![0u32];
            let mut data = Vec::new();
            for v in values {
                if v.is_null() {
                    validity.push(false);
                } else {
                    validity.push(true);
                    let text = match v {
                        Value::Text(s) => s.clone(),
                        Value::Jsonb(j) => j.to_json_string(),
                        Value::Uuid(bytes) => format_uuid(bytes),
                        Value::Array(items) => format_array(items),
                        Value::Inet(addr) => format_inet(addr),
                        other => return Err(bad(other)),
                    };
                    data.extend_from_slice(text.as_bytes());
                }
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Utf8 {
                offsets,
                data,
                validity,
            })
        }
        ColumnType::Blob => {
            let mut offsets = vec![0u32];
            let mut data = Vec::new();
            for v in values {
                if v.is_null() {
                    validity.push(false);
                } else if let Value::Blob(bytes) = v {
                    validity.push(true);
                    data.extend_from_slice(bytes);
                } else {
                    return Err(bad(v));
                }
                push_offset(&mut offsets, data.len())?;
            }
            Ok(ColumnArray::Binary {
                offsets,
                data,
                validity,
            })
        }
        ColumnType::Date => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                if v.is_null() {
                    validity.push(false);
                    out.push(0);
                } else if let Value::Date(x) = v {
                    validity.push(true);
                    out.push(*x);
                } else {
                    return Err(bad(v));
                }
            }
            Ok(ColumnArray::Date32 {
                values: out,
                validity,
            })
        }
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                if v.is_null() {
                    validity.push(false);
                    out.push(0);
                } else {
                    let raw = match v {
                        Value::Timestamp(x) | Value::TimestampTz(x) => *x,
                        _ => return Err(bad(v)),
                    };
                    validity.push(true);
                    out.push(raw);
                }
            }
            Ok(ColumnArray::Timestamp64 {
                values: out,
                validity,
            })
        }
    }
}

/// Deterministic SQL cast semantics matching the row SQL engine's `cast_value`.
fn cast_value(value: &Value, target: ColumnType) -> IoResult<Value> {
    let mismatch = || invalid(format!("cannot cast {value:?} to {target:?}"));
    if value.is_null() {
        return Ok(Value::Null);
    }
    match target {
        ColumnType::Int => match value {
            Value::Int(v) => Ok(Value::Int(*v)),
            Value::Float(v) => {
                if !v.is_finite() || *v < i64::MIN as f64 || *v >= i64::MAX as f64 {
                    return Err(mismatch());
                }
                Ok(Value::Int(v.trunc() as i64))
            }
            Value::Bool(v) => Ok(Value::Int(i64::from(*v))),
            Value::Text(s) => s
                .trim()
                .parse::<i64>()
                .map(Value::Int)
                .map_err(|_| mismatch()),
            _ => Err(mismatch()),
        },
        ColumnType::Float => match value {
            Value::Int(v) => Ok(Value::Float(*v as f64)),
            Value::Float(v) => Ok(Value::Float(*v)),
            Value::Bool(v) => Ok(Value::Float(if *v { 1.0 } else { 0.0 })),
            Value::Text(s) => s
                .trim()
                .parse::<f64>()
                .map(Value::Float)
                .map_err(|_| mismatch()),
            _ => Err(mismatch()),
        },
        ColumnType::Bool => match value {
            Value::Bool(v) => Ok(Value::Bool(*v)),
            Value::Int(v) => Ok(Value::Bool(*v != 0)),
            Value::Float(v) => Ok(Value::Bool(*v != 0.0)),
            Value::Text(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "1" => Ok(Value::Bool(true)),
                "false" | "f" | "0" => Ok(Value::Bool(false)),
                _ => Err(mismatch()),
            },
            _ => Err(mismatch()),
        },
        ColumnType::Text => match value {
            Value::Text(s) => Ok(Value::Text(s.clone())),
            Value::Int(v) => Ok(Value::Text(v.to_string())),
            Value::Float(v) => {
                let norm = if *v == 0.0 { 0.0 } else { *v };
                Ok(Value::Text(norm.to_string()))
            }
            Value::Bool(v) => Ok(Value::Text(if *v { "true" } else { "false" }.to_string())),
            Value::Date(days) => Ok(Value::Text(format_date(*days))),
            Value::Timestamp(micros) => Ok(Value::Text(format_timestamp(*micros))),
            Value::TimestampTz(micros) => Ok(Value::Text(format_timestamptz(*micros))),
            Value::Uuid(bytes) => Ok(Value::Text(format_uuid(bytes))),
            Value::Jsonb(v) => Ok(Value::Text(v.to_json_string())),
            Value::Array(items) => Ok(Value::Text(format_array(items))),
            Value::Inet(addr) => Ok(Value::Text(format_inet(addr))),
            Value::Blob(_) => Err(mismatch()),
            Value::Null => Ok(Value::Null),
        },
        ColumnType::Date => match value {
            Value::Date(days) => Ok(Value::Date(*days)),
            Value::Timestamp(micros) => {
                Ok(Value::Date(micros.div_euclid(86_400_000_000) as i32))
            }
            Value::Text(s) => parse_date(s).map(Value::Date).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Timestamp => match value {
            Value::Timestamp(micros) | Value::TimestampTz(micros) => {
                Ok(Value::Timestamp(*micros))
            }
            Value::Date(days) => Ok(Value::Timestamp((*days as i64) * 86_400_000_000)),
            Value::Text(s) => parse_timestamp(s)
                .map(Value::Timestamp)
                .ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::TimestampTz => match value {
            Value::TimestampTz(micros) => Ok(Value::TimestampTz(*micros)),
            Value::Timestamp(micros) => Ok(Value::TimestampTz(*micros)),
            Value::Date(days) => Ok(Value::TimestampTz((*days as i64) * 86_400_000_000)),
            Value::Text(s) => parse_timestamptz(s)
                .map(Value::TimestampTz)
                .ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Uuid => match value {
            Value::Uuid(bytes) => Ok(Value::Uuid(*bytes)),
            Value::Text(s) => parse_uuid(s).map(Value::Uuid).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Inet => match value {
            Value::Inet(addr) => Ok(Value::Inet(*addr)),
            Value::Text(s) => parse_inet(s).map(Value::Inet).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Array => match value {
            Value::Array(items) => Ok(Value::Array(items.clone())),
            Value::Text(s) => parse_array_text(s)
                .map(|items| {
                    Value::Array(
                        items
                            .into_iter()
                            .map(|item| {
                                if item.eq_ignore_ascii_case("null") {
                                    Value::Null
                                } else {
                                    Value::Text(item)
                                }
                            })
                            .collect(),
                    )
                })
                .ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Blob => match value {
            Value::Blob(bytes) => Ok(Value::Blob(bytes.clone())),
            Value::Text(s) => Ok(Value::Blob(s.as_bytes().to_vec())),
            _ => Err(mismatch()),
        },
        ColumnType::Jsonb => match value {
            Value::Jsonb(v) => Ok(Value::Jsonb(v.clone())),
            Value::Text(_) => value
                .coerce_for_column(ColumnType::Jsonb)
                .map_err(|_| mismatch()),
            _ => Err(mismatch()),
        },
    }
}

/// SQL LIKE matcher (`%` any sequence, `_` any char, `\\` escapes).
pub fn like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    #[derive(Clone, Copy)]
    enum Tok {
        AnySeq,
        AnyChar,
        Lit(char),
    }
    let mut chars = pattern.chars();
    let mut tokens = Vec::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => tokens.push(Tok::Lit(chars.next().unwrap_or('\\'))),
            '%' => tokens.push(Tok::AnySeq),
            '_' => tokens.push(Tok::AnyChar),
            other => tokens.push(Tok::Lit(other)),
        }
    }
    let eq = |a: char, b: char| {
        if case_insensitive {
            a.to_lowercase().eq(b.to_lowercase())
        } else {
            a == b
        }
    };
    let text: Vec<char> = text.chars().collect();
    let mut ti = 0usize;
    let mut pi = 0usize;
    let mut star: Option<(usize, usize)> = None;
    while ti < text.len() {
        if pi < tokens.len() {
            match tokens[pi] {
                Tok::AnySeq => {
                    star = Some((pi, ti));
                    pi += 1;
                    continue;
                }
                Tok::AnyChar => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                Tok::Lit(expected) if eq(text[ti], expected) => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some((star_pi, star_ti)) = star {
            let next_ti = star_ti + 1;
            star = Some((star_pi, next_ti));
            ti = next_ti;
            pi = star_pi + 1;
        } else {
            return false;
        }
    }
    while pi < tokens.len() && matches!(tokens[pi], Tok::AnySeq) {
        pi += 1;
    }
    pi == tokens.len()
}
