use std::path::PathBuf;
use std::time::Instant;

use axion_hal::OsEnv;
use todo_app::TodoService;

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn main() {
    let bench_mode = std::env::args().any(|a| a == "--bench");
    let dir = std::env::temp_dir().join(format!("axion_todo_demo_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let _guard = TempDirGuard(dir.clone());

    let mut env = OsEnv::new(dir).expect("failed to init OsEnv");
    let mut app = TodoService::open(&mut env, "todo").expect("failed to open TodoService");

    if bench_mode {
        let users = 20i64;
        let items = 1_000i64;

        let t_ins = Instant::now();
        for u in 1..=users {
            app.register_user(u, &format!("u{u}@axion.dev"), &format!("User {u}"))
                .unwrap();
        }
        for i in 1..=items {
            let owner = 1 + (i % users);
            app.create_todo(i, owner, &format!("Task #{i}"), (i % 5) + 1, None)
                .unwrap();
        }
        let ins_ms = t_ins.elapsed().as_secs_f64() * 1000.0;

        let t_idx = Instant::now();
        for i in 0..1_000i64 {
            let owner = 1 + (i % users);
            let res = app.list_user_todos(owner).unwrap();
            assert_eq!(res.len(), (items / users) as usize);
        }
        let idx_ms = t_idx.elapsed().as_secs_f64() * 1000.0;

        let t_col = Instant::now();
        let summary = app.owner_analytics().unwrap();
        let col_ms = t_col.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(summary.len(), users as usize);

        println!(
            "TodoApp OsEnv Benchmark\n\
             \tinserts (1020 rows synced): {:.1} ops/s ({:.2} ms)\n\
             \tindex_queries (1000x50 rows): {:.1} q/s ({:.2} ms)\n\
             \tcolumnar_group_by (1000 rows): {:.2} ms",
            ((users + items) as f64) / (ins_ms / 1000.0),
            ins_ms,
            1000.0 / (idx_ms / 1000.0),
            idx_ms,
            col_ms
        );
        return;
    }

    app.register_user(1, "alice@axion.dev", "Alice").unwrap();
    app.register_user(2, "bob@axion.dev", "Bob").unwrap();
    app.create_todo(101, 1, "Build AxionDB", 5, Some("Phase 3 complete"))
        .unwrap();
    app.create_todo(102, 1, "Run security audit", 4, None)
        .unwrap();
    app.create_todo(103, 2, "Benchmark queries", 3, None)
        .unwrap();
    app.complete_todo(101).unwrap();

    println!("Pending todos: {:?}", app.list_pending_todos().unwrap());
    println!("Owner analytics: {:?}", app.owner_analytics().unwrap());
}
