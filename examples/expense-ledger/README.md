# Expense Ledger Example

SQL-backed personal/business expense ledger exercising AxionDB's `TableEngine`:
- indexed date-range planner (`IndexRangeScan` on `idx_expenses_spent_on`)
- joins, window functions (`SUM(...) OVER`, `ROW_NUMBER() OVER`), CTEs, and correlated subqueries
- persistence across simulated crash/reopen

Run tests: `cargo test -p expense-ledger`
Run demo: `cargo run -p expense-ledger`
