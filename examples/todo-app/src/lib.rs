//! Sample Todo application built on AxionDB (`axion-codegen` + `axion-schema` + `axion-columnar`).

pub mod generated_db;

use std::collections::BTreeMap;

use axion_columnar::{group_by_aggregate, AggFunc, TableColumnarExport};
use axion_hal::Environment;
use axion_schema::{SchemaError, Value};
use axion_storage::CheckpointStats;

pub use generated_db::{GeneratedDb, TodoItem, TodoUser};

pub struct TodoService<E: Environment> {
    db: GeneratedDb<E>,
}

impl<E: Environment> TodoService<E> {
    pub fn open(env: &mut E, prefix: &str) -> Result<Self, SchemaError> {
        let db = GeneratedDb::open(env, prefix)?;
        Ok(Self { db })
    }

    pub fn db(&self) -> &GeneratedDb<E> {
        &self.db
    }

    pub fn db_mut(&mut self) -> &mut GeneratedDb<E> {
        &mut self.db
    }

    pub fn register_user(&mut self, id: i64, email: &str, name: &str) -> Result<TodoUser, SchemaError> {
        let user = TodoUser {
            id,
            email: email.to_string(),
            name: name.to_string(),
        };
        self.db.insert_todo_user(&user)?;
        Ok(user)
    }

    pub fn find_user_by_email(&self, email: &str) -> Result<Option<TodoUser>, SchemaError> {
        self.db.find_todo_user_by_email(email)
    }

    pub fn create_todo(
        &mut self,
        id: i64,
        owner_id: i64,
        title: &str,
        priority: i64,
        notes: Option<&str>,
    ) -> Result<TodoItem, SchemaError> {
        // Verify owner exists before inserting item.
        if self.db.get_todo_user(owner_id)?.is_none() {
            return Err(SchemaError::ParseError(format!(
                "owner user {owner_id} does not exist"
            )));
        }
        let item = TodoItem {
            id,
            owner_id,
            title: title.to_string(),
            priority,
            done: false,
            notes: notes.map(str::to_string),
        };
        self.db.insert_todo_item(&item)?;
        Ok(item)
    }

    pub fn get_todo(&self, id: i64) -> Result<Option<TodoItem>, SchemaError> {
        self.db.get_todo_item(id)
    }

    pub fn complete_todo(&mut self, id: i64) -> Result<bool, SchemaError> {
        let Some(old_row) = self.db.engine().get_by_pk("todo_item", &Value::Int(id))? else {
            return Ok(false);
        };
        let mut new_row = old_row.clone();
        new_row[4] = Value::Bool(true);
        self.db
            .engine_mut()
            .update_rows_by_pk("todo_item", vec![(old_row, new_row)])?;
        Ok(true)
    }

    pub fn list_user_todos(&self, owner_id: i64) -> Result<Vec<TodoItem>, SchemaError> {
        self.db.find_todo_item_by_owner_id(owner_id)
    }

    pub fn list_pending_todos(&self) -> Result<Vec<TodoItem>, SchemaError> {
        self.db.find_todo_item_by_done(false)
    }

    pub fn delete_todo(&mut self, id: i64) -> Result<bool, SchemaError> {
        self.db.delete_todo_item(id)
    }

    /// Runs a vectorized columnar `GROUP BY owner_id` aggregation returning `(count, total_priority)` per owner.
    pub fn owner_analytics(&self) -> Result<BTreeMap<i64, (i64, i64)>, SchemaError> {
        let batch = self
            .db
            .engine()
            .export_table_batch("todo_item", Some(&["owner_id", "priority"]))?;
        let grouped = group_by_aggregate(&batch, 0, None, &[AggFunc::Count, AggFunc::Sum(1)]);

        let mut out = BTreeMap::new();
        for (owner_val, vals) in grouped {
            if let (Value::Int(owner), Value::Int(count), Value::Int(sum_prio)) =
                (owner_val, &vals[0], &vals[1])
            {
                out.insert(owner, (*count, *sum_prio));
            }
        }
        Ok(out)
    }

    pub fn checkpoint(&mut self, env: &mut E) -> Result<CheckpointStats, SchemaError> {
        self.db.engine_mut().checkpoint(env)
    }
}
