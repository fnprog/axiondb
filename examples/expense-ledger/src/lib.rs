//! Personal/business expense ledger using the AxionDB SQL engine.

use axion_hal::Environment;
use axion_schema::{QueryResult, ScanPlan, SchemaError, TableEngine, Value};

pub struct ExpenseLedger<E: Environment> {
    engine: TableEngine<E>,
}

impl<E: Environment> ExpenseLedger<E> {
    pub fn open(env: &mut E, prefix: &str) -> Result<Self, SchemaError> {
        let mut engine = TableEngine::open(env, prefix)?;
        engine.execute_sql(
            "CREATE TABLE IF NOT EXISTS accounts (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                currency TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS expenses (
                id INT PRIMARY KEY,
                account_id INT NOT NULL,
                category TEXT NOT NULL,
                amount INT NOT NULL,
                spent_on TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_expenses_spent_on ON expenses (spent_on);
            CREATE INDEX IF NOT EXISTS idx_expenses_account ON expenses (account_id);",
        )?;
        Ok(Self { engine })
    }

    pub fn record_expense(
        &mut self,
        id: i64,
        account_id: i64,
        category: &str,
        amount: i64,
        spent_on: &str,
    ) -> Result<(), SchemaError> {
        let category = category.replace('\'', "''");
        let spent_on = spent_on.replace('\'', "''");
        self.engine.execute_sql(&format!(
            "INSERT INTO expenses VALUES ({id}, {account_id}, '{category}', {amount}, '{spent_on}');"
        ))?;
        Ok(())
    }

    pub fn open_account(
        &mut self,
        id: i64,
        name: &str,
        currency: &str,
    ) -> Result<(), SchemaError> {
        let name = name.replace('\'', "''");
        let currency = currency.replace('\'', "''");
        self.engine.execute_sql(&format!(
            "INSERT INTO accounts VALUES ({id}, '{name}', '{currency}');"
        ))?;
        Ok(())
    }

    /// Account/category spending report with running totals and window sums.
    pub fn spending_report(&mut self) -> Result<Vec<Vec<Value>>, SchemaError> {
        let results = self.engine.execute_sql(
            "SELECT a.name, e.category, e.amount,
                    SUM(e.amount) OVER (PARTITION BY e.category) AS category_total,
                    ROW_NUMBER() OVER (PARTITION BY a.name ORDER BY e.spent_on ASC, e.id ASC) AS seq
             FROM expenses e JOIN accounts a ON e.account_id = a.id
             ORDER BY a.name ASC, e.id ASC;",
        )?;
        rows_of(&results)
    }

    /// Categories exceeding a budget, using a correlated subquery and CTE.
    pub fn over_budget(&mut self, limit: i64) -> Result<Vec<Vec<Value>>, SchemaError> {
        let results = self.engine.execute_sql(&format!(
            "WITH totals AS (
                SELECT id, category, SUM(amount) OVER (PARTITION BY category) AS total
                FROM expenses
             )
             SELECT category, total FROM totals
             WHERE total > {limit}
               AND id = (SELECT id FROM expenses WHERE category = totals.category ORDER BY id ASC LIMIT 1)
             ORDER BY total DESC;"
        ))?;
        rows_of(&results)
    }

    /// Indexed date-range scan (cost-based planner should pick the index).
    pub fn expenses_between(
        &mut self,
        from: &str,
        to: &str,
    ) -> Result<(Vec<Vec<Value>>, ScanPlan), SchemaError> {
        let from = from.replace('\'', "''");
        let to = to.replace('\'', "''");
        let results = self.engine.execute_sql(&format!(
            "SELECT id, amount FROM expenses WHERE spent_on >= '{from}' AND spent_on <= '{to}' ORDER BY id ASC;"
        ))?;
        match &results[0] {
            QueryResult::Rows { rows, plan, .. } => Ok((rows.clone(), plan.clone())),
            other => panic!("unexpected result: {other:?}"),
        }
    }
}

fn rows_of(results: &[QueryResult]) -> Result<Vec<Vec<Value>>, SchemaError> {
    match results.first() {
        Some(QueryResult::Rows { rows, .. }) => Ok(rows.clone()),
        _ => Err(SchemaError::ParseError(
            "expected SELECT rows".to_string(),
        )),
    }
}
