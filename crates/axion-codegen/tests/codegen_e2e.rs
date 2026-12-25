mod generated_ledger;

use axion_codegen::{generate_rust, parse_schema};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::SchemaError;
use generated_ledger::{Account, GeneratedDb, User};

#[test]
fn test_generated_code_matches_generator() {
    let schema_src = include_str!("../../../examples/ledger.axion");
    let schema = parse_schema(schema_src).expect("valid ledger.axion schema");
    let generated = generate_rust(&schema).replace("\r\n", "\n");
    let fixture = include_str!("generated_ledger.rs").replace("\r\n", "\n");
    assert_eq!(generated, fixture);
}

#[test]
fn test_schema_validation_errors() {
    assert!(parse_schema("model Bad { id: int }").is_err()); // missing @pk
    assert!(parse_schema("model Bad { id: int? @pk }").is_err()); // nullable @pk
    assert!(parse_schema("model Bad { id: int @pk\n id: text }").is_err()); // duplicate field
}

#[test]
fn test_generated_typed_db_crud_and_crash_recovery() {
    let mut env = SimEnv::new(404, FaultConfig::lossless());
    let mut db = GeneratedDb::open(&mut env, "typed_ledger").unwrap();

    let alice = User {
        id: 1,
        email: "alice@axion.dev".to_string(),
        name: "Alice".to_string(),
        age: Some(31),
    };
    let bob = User {
        id: 2,
        email: "bob@axion.dev".to_string(),
        name: "Bob".to_string(),
        age: None,
    };
    db.insert_user(&alice).unwrap();
    db.insert_user(&bob).unwrap();

    // Duplicate unique email rejected with SQLSTATE 23505
    let dup = User {
        id: 3,
        email: "alice@axion.dev".to_string(),
        name: "Dup".to_string(),
        age: None,
    };
    assert_eq!(
        db.insert_user(&dup).unwrap_err().sqlstate(),
        "23505"
    );

    let a1 = Account {
        id: 10,
        owner_id: 1,
        code: "CHK-001".to_string(),
        balance: 5000,
        active: true,
    };
    let a2 = Account {
        id: 11,
        owner_id: 1,
        code: "SAV-001".to_string(),
        balance: 15000,
        active: true,
    };
    db.insert_account(&a1).unwrap();
    db.insert_account(&a2).unwrap();

    assert_eq!(db.get_user(1).unwrap(), Some(alice.clone()));
    assert_eq!(
        db.find_user_by_email("bob@axion.dev").unwrap(),
        Some(bob.clone())
    );
    assert_eq!(db.find_account_by_owner_id(1).unwrap(), vec![a1.clone(), a2.clone()]);
    assert_eq!(
        db.find_account_by_code("SAV-001").unwrap(),
        Some(a2.clone())
    );

    assert!(db.delete_account(10).unwrap());
    assert!(!db.delete_account(10).unwrap());
    assert_eq!(db.find_account_by_owner_id(1).unwrap(), vec![a2.clone()]);
    drop(db);

    // Crash and reopen typed database cleanly.
    env.crash();
    let reopened = GeneratedDb::open(&mut env, "typed_ledger").unwrap();
    assert_eq!(reopened.get_user(2).unwrap(), Some(bob));
    assert_eq!(reopened.list_account().unwrap(), vec![a2]);
    let err: SchemaError = reopened.engine().get_table("nonexistent").unwrap_err();
    assert_eq!(err.sqlstate(), "42P01");
}

#[test]
fn test_defaults_and_annotations_roundtrip_in_codegen() {
    let schema = parse_schema(
        r#"
        @schema_version(2)
        model Item {
            @layout(hybrid)
            id: int @pk
            qty: int @default(5) @index
            label: text? @default('hello')
            active: bool @default(true)
        }
        "#,
    )
    .expect("extended schema parses");
    assert_eq!(schema.directives.len(), 1);
    assert_eq!(schema.directives[0].name, "schema_version");
    assert_eq!(schema.models[0].attributes.len(), 1);
    assert_eq!(
        schema.models[0].fields[1].default,
        Some(axion_codegen::DefaultValue::Int(5))
    );
    let generated = generate_rust(&schema);
    assert!(generated.contains("default: Some(Value::Int(5))"));
    assert!(generated.contains("default: Some(Value::Text(\"hello\".to_string()))"));
    assert!(generated.contains("default: Some(Value::Bool(true))"));
    assert!(generated.contains("engine.create_index(\"item\", \"idx_item_qty\""));
}
