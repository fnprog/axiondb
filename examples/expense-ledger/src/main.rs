use axion_hal::{FaultConfig, SimEnv};
use expense_ledger::ExpenseLedger;

fn main() {
    let mut env = SimEnv::new(42, FaultConfig::lossless());
    let mut ledger = ExpenseLedger::open(&mut env, "expense_ledger").unwrap();
    ledger.open_account(1, "Checking", "USD").unwrap();
    ledger.open_account(2, "Card", "USD").unwrap();
    ledger.record_expense(1, 1, "rent", 1800, "2026-01-01").unwrap();
    ledger.record_expense(2, 2, "food", 120, "2026-01-03").unwrap();
    ledger.record_expense(3, 2, "travel", 450, "2026-01-08").unwrap();
    ledger.record_expense(4, 1, "food", 80, "2026-01-12").unwrap();

    let report = ledger.spending_report().unwrap();
    let (range_rows, plan) = ledger.expenses_between("2026-01-03", "2026-01-08").unwrap();
    println!("report rows: {report:?}");
    println!("date range rows: {range_rows:?} plan: {plan:?}");
    println!("over budget (>200): {:?}", ledger.over_budget(200).unwrap());
}
