use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ScanPlan, Value};
use expense_ledger::ExpenseLedger;

#[test]
fn expense_ledger_reports_planner_ranges_and_persistence() {
    let mut env = SimEnv::new(701, FaultConfig::lossless());
    {
        let mut ledger = ExpenseLedger::open(&mut env, "ledger").unwrap();
        ledger.open_account(1, "Checking", "USD").unwrap();
        ledger.open_account(2, "Card", "USD").unwrap();
        ledger.record_expense(1, 1, "rent", 1800, "2026-01-01").unwrap();
        ledger.record_expense(2, 2, "food", 120, "2026-01-03").unwrap();
        ledger.record_expense(3, 2, "food", 80, "2026-01-12").unwrap();
        ledger.record_expense(4, 2, "travel", 450, "2026-01-08").unwrap();

        let report = ledger.spending_report().unwrap();
        assert_eq!(report.len(), 4);
        let food_row = report
            .iter()
            .find(|row| row[1] == Value::Text("food".into()))
            .unwrap();
        assert_eq!(food_row[3], Value::Int(200));
        assert_eq!(report[0][0], Value::Text("Card".into()));

        let over = ledger.over_budget(200).unwrap();
        assert_eq!(over.len(), 2);

        let (rows, plan) = ledger.expenses_between("2026-01-03", "2026-01-08").unwrap();
        assert_eq!(plan, ScanPlan::IndexRangeScan("idx_expenses_spent_on".into()));
        assert_eq!(rows.len(), 2);
    }
    env.crash();
    // Account index/plan metadata and rows survive crash/reopen.
    let mut ledger = ExpenseLedger::open(&mut env, "ledger").unwrap();
    let (rows, plan) = ledger.expenses_between("2026-01-03", "2026-01-08").unwrap();
    assert_eq!(plan, ScanPlan::IndexRangeScan("idx_expenses_spent_on".into()));
    assert_eq!(rows.len(), 2);
}
