//! Embedded JSONB document store over [`axion_storage::LsmStore`].
//!
//! Collections are created implicitly on first insert. Each document is a JSON object
//! stored under a length-prefixed `(collection, _id)` key; `_id` is auto-generated as a
//! deterministic 24-hex-character counter when omitted. Secondary indexes on dotted
//! field paths are maintained atomically with document writes via [`WriteBatch`].

use std::collections::BTreeMap;
use std::fmt;

use axion_hal::{Environment, IoError};
use axion_json::{decode_jsonb, encode_jsonb, JsonError, JsonValue};
use axion_storage::{
    CheckpointStats, IsolationLevel, LsmConfig, LsmStore, StorageEngine, SyncPolicy, WriteBatch,
};

#[derive(Debug)]
pub enum DocError {
    Io(IoError),
    Json(JsonError),
    InvalidDocument(String),
    DuplicateId(String),
    NotFound(String),
}

impl fmt::Display for DocError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DocError::Io(e) => write!(f, "storage error: {e}"),
            DocError::Json(e) => write!(f, "json error: {e}"),
            DocError::InvalidDocument(msg) => write!(f, "invalid document: {msg}"),
            DocError::DuplicateId(id) => write!(f, "document already exists: {id}"),
            DocError::NotFound(id) => write!(f, "document not found: {id}"),
        }
    }
}

impl std::error::Error for DocError {}

impl From<IoError> for DocError {
    fn from(e: IoError) -> Self {
        DocError::Io(e)
    }
}

impl From<JsonError> for DocError {
    fn from(e: JsonError) -> Self {
        DocError::Json(e)
    }
}

pub type DocResult<T> = Result<T, DocError>;

const TAG_COLLECTION: u8 = b'C';
const TAG_DOCUMENT: u8 = b'D';
const TAG_COUNTER: u8 = b'M';
const TAG_INDEX_ENTRY: u8 = b'I';
const TAG_INDEX_DEF: u8 = b'X';

fn push_component(out: &mut Vec<u8>, part: &str) -> DocResult<()> {
    let bytes = part.as_bytes();
    let len = u16::try_from(bytes.len())
        .map_err(|_| DocError::InvalidDocument("name exceeds 65535 bytes".to_string()))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn read_component(bytes: &[u8], pos: &mut usize) -> DocResult<String> {
    if *pos + 2 > bytes.len() {
        return Err(DocError::InvalidDocument("truncated key component".to_string()));
    }
    let len = u16::from_be_bytes(bytes[*pos..*pos + 2].try_into().unwrap()) as usize;
    *pos += 2;
    if *pos + len > bytes.len() {
        return Err(DocError::InvalidDocument("truncated key component".to_string()));
    }
    let s = std::str::from_utf8(&bytes[*pos..*pos + len])
        .map_err(|_| DocError::InvalidDocument("non-UTF-8 key component".to_string()))?
        .to_string();
    *pos += len;
    Ok(s)
}

/// Lexicographic successor of a byte prefix, used for half-open range scans.
fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.last_mut() {
        if *last < 0xFF {
            *last += 1;
            return end;
        }
        end.pop();
    }
    end
}

fn validate_collection(collection: &str) -> DocResult<()> {
    if collection.is_empty() {
        return Err(DocError::InvalidDocument(
            "collection name must not be empty".to_string(),
        ));
    }
    Ok(())
}

fn collection_key(collection: &str) -> DocResult<Vec<u8>> {
    let mut key = vec![TAG_COLLECTION];
    push_component(&mut key, collection)?;
    Ok(key)
}

fn document_prefix(collection: &str) -> DocResult<Vec<u8>> {
    let mut key = vec![TAG_DOCUMENT];
    push_component(&mut key, collection)?;
    Ok(key)
}

fn document_key(collection: &str, id: &str) -> DocResult<Vec<u8>> {
    let mut key = document_prefix(collection)?;
    key.extend_from_slice(id.as_bytes());
    Ok(key)
}

fn counter_key(collection: &str) -> DocResult<Vec<u8>> {
    let mut key = vec![TAG_COUNTER];
    push_component(&mut key, collection)?;
    Ok(key)
}

fn index_def_key(collection: &str, path: &str) -> DocResult<Vec<u8>> {
    let mut key = vec![TAG_INDEX_DEF];
    push_component(&mut key, collection)?;
    push_component(&mut key, path)?;
    Ok(key)
}

fn index_entry_prefix(collection: &str, path: &str) -> DocResult<Vec<u8>> {
    let mut key = vec![TAG_INDEX_ENTRY];
    push_component(&mut key, collection)?;
    push_component(&mut key, path)?;
    Ok(key)
}

fn index_entry_key(collection: &str, path: &str, value: &JsonValue, id: &str) -> DocResult<Vec<u8>> {
    let mut key = index_entry_prefix(collection, path)?;
    key.extend_from_slice(&encode_jsonb(value)?);
    key.extend_from_slice(id.as_bytes());
    Ok(key)
}

fn matches_filters(doc: &JsonValue, filters: &[(&str, JsonValue)]) -> bool {
    filters
        .iter()
        .all(|(path, expected)| doc.get_path(path) == Some(expected))
}

/// Embedded JSONB document store backed by [`LsmStore`].
pub struct DocStore<E: Environment> {
    store: LsmStore<E>,
}

impl<E: Environment> DocStore<E> {
    /// Opens a store with `SyncPolicy::Always` (fsync per committed write).
    pub fn open(env: &mut E, prefix: &str) -> DocResult<Self> {
        let config = LsmConfig {
            sync_policy: SyncPolicy::Always,
            ..LsmConfig::default()
        };
        Self::open_with_config(env, prefix, config)
    }

    pub fn open_with_config(env: &mut E, prefix: &str, config: LsmConfig) -> DocResult<Self> {
        Ok(Self {
            store: LsmStore::open_with_config(env, prefix, config)?,
        })
    }

    /// Inserts a JSON object. Uses its string `_id` if present, otherwise generates a
    /// deterministic 24-hex-character ID and returns it.
    pub fn insert(&mut self, collection: &str, doc: JsonValue) -> DocResult<String> {
        validate_collection(collection)?;
        let mut object = match doc {
            JsonValue::Object(map) => map,
            _ => {
                return Err(DocError::InvalidDocument(
                    "document must be a JSON object".to_string(),
                ))
            }
        };
        let explicit_id = match object.get("_id") {
            Some(JsonValue::String(id)) if !id.is_empty() => Some(id.clone()),
            Some(_) => {
                return Err(DocError::InvalidDocument(
                    "_id must be a non-empty string".to_string(),
                ))
            }
            None => None,
        };
        let (id, next_counter) = match explicit_id {
            Some(id) => (id, None),
            None => {
                let current = self.read_counter(collection)?;
                let next = current
                    .checked_add(1)
                    .ok_or_else(|| DocError::InvalidDocument("auto ID counter overflow".to_string()))?;
                (format!("{next:024x}"), Some(next))
            }
        };
        object.insert("_id".to_string(), JsonValue::String(id.clone()));
        let doc = JsonValue::Object(object);
        let key = document_key(collection, &id)?;
        if self.store.get(&key)?.is_some() {
            return Err(DocError::DuplicateId(id));
        }
        let encoded = encode_jsonb(&doc)?;
        let mut batch = WriteBatch::new();
        batch.put(collection_key(collection)?, Vec::new());
        batch.put(key, encoded);
        if let Some(next) = next_counter {
            batch.put(counter_key(collection)?, next.to_be_bytes().to_vec());
        }
        self.stage_index_puts(collection, &id, &doc, &mut batch)?;
        self.store.apply_batch(&batch)?;
        Ok(id)
    }

    pub fn get(&self, collection: &str, id: &str) -> DocResult<Option<JsonValue>> {
        validate_collection(collection)?;
        let raw = self.store.get(&document_key(collection, id)?)?;
        match raw {
            Some(bytes) => Ok(Some(decode_jsonb(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Replaces an existing document by ID, preserving index entries.
    pub fn replace(&mut self, collection: &str, id: &str, doc: JsonValue) -> DocResult<()> {
        validate_collection(collection)?;
        if id.is_empty() {
            return Err(DocError::InvalidDocument(
                "document id must not be empty".to_string(),
            ));
        }
        let mut object = match doc {
            JsonValue::Object(map) => map,
            _ => {
                return Err(DocError::InvalidDocument(
                    "document must be a JSON object".to_string(),
                ))
            }
        };
        match object.get("_id") {
            Some(JsonValue::String(existing)) if existing == id => {}
            Some(_) => {
                return Err(DocError::InvalidDocument(
                    "document _id must match the replaced id".to_string(),
                ))
            }
            None => {
                object.insert("_id".to_string(), JsonValue::String(id.to_string()));
            }
        }
        let new_doc = JsonValue::Object(object);
        let key = document_key(collection, id)?;
        let old_raw = self
            .store
            .get(&key)?
            .ok_or_else(|| DocError::NotFound(id.to_string()))?;
        let old_doc = decode_jsonb(&old_raw)?;
        let encoded = encode_jsonb(&new_doc)?;
        let mut batch = WriteBatch::new();
        self.stage_index_deletes(collection, id, &old_doc, &mut batch)?;
        batch.put(key, encoded);
        self.stage_index_puts(collection, id, &new_doc, &mut batch)?;
        self.store.apply_batch(&batch)?;
        Ok(())
    }

    /// Deletes a document and its index entries. Returns whether it existed.
    pub fn delete(&mut self, collection: &str, id: &str) -> DocResult<bool> {
        validate_collection(collection)?;
        let key = document_key(collection, id)?;
        let Some(old_raw) = self.store.get(&key)? else {
            return Ok(false);
        };
        let old_doc = decode_jsonb(&old_raw)?;
        let mut batch = WriteBatch::new();
        self.stage_index_deletes(collection, id, &old_doc, &mut batch)?;
        batch.delete(key);
        self.store.apply_batch(&batch)?;
        Ok(true)
    }

    /// Returns all documents matching every `(dotted_path, value)` equality filter,
    /// ordered by `_id`. Uses the first matching indexed path when one exists.
    pub fn find(&self, collection: &str, filters: &[(&str, JsonValue)]) -> DocResult<Vec<JsonValue>> {
        validate_collection(collection)?;
        let indexed_fields = self.index_fields(collection)?;
        let indexed = filters
            .iter()
            .find(|(field, _)| indexed_fields.iter().any(|p| p == field));
        let mut results = Vec::new();
        if let Some((field, value)) = indexed {
            let mut prefix = index_entry_prefix(collection, field)?;
            prefix.extend_from_slice(&encode_jsonb(value)?);
            let start = prefix.clone();
            let end = prefix_end(&prefix);
            for (key, _) in self.store.scan(&start, &end)? {
                let id = std::str::from_utf8(&key[prefix.len()..])
                    .map_err(|_| DocError::InvalidDocument("non-UTF-8 document id".to_string()))?;
                if let Some(doc) = self.get(collection, id)? {
                    if matches_filters(&doc, filters) {
                        results.push(doc);
                    }
                }
            }
        } else {
            for (_, doc) in self.scan_docs(collection)? {
                if matches_filters(&doc, filters) {
                    results.push(doc);
                }
            }
        }
        Ok(results)
    }

    /// Creates an index on a dotted field path and backfills existing documents.
    /// Idempotent when the index already exists. Missing fields are not indexed.
    pub fn create_index(&mut self, collection: &str, path: &str) -> DocResult<()> {
        validate_collection(collection)?;
        if path.is_empty() {
            return Err(DocError::InvalidDocument(
                "index path must not be empty".to_string(),
            ));
        }
        let def_key = index_def_key(collection, path)?;
        if self.store.get(&def_key)?.is_some() {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        batch.put(def_key, Vec::new());
        for (id, doc) in self.scan_docs(collection)? {
            if let Some(value) = doc.get_path(path) {
                batch.put(index_entry_key(collection, path, value, &id)?, Vec::new());
            }
        }
        self.store.apply_batch(&batch)?;
        Ok(())
    }

    pub fn drop_index(&mut self, collection: &str, path: &str) -> DocResult<bool> {
        validate_collection(collection)?;
        let def_key = index_def_key(collection, path)?;
        if self.store.get(&def_key)?.is_none() {
            return Ok(false);
        }
        let prefix = index_entry_prefix(collection, path)?;
        let mut batch = WriteBatch::new();
        batch.delete_range(prefix.clone(), prefix_end(&prefix));
        batch.delete(def_key);
        self.store.apply_batch(&batch)?;
        Ok(true)
    }

    pub fn list_indexes(&self, collection: &str) -> DocResult<Vec<String>> {
        validate_collection(collection)?;
        self.index_fields(collection)
    }

    pub fn list_collections(&self) -> DocResult<Vec<String>> {
        let prefix = vec![TAG_COLLECTION];
        let end = prefix_end(&prefix);
        let mut names = Vec::new();
        for (key, _) in self.store.scan(&prefix, &end)? {
            let mut pos = 1;
            names.push(read_component(&key, &mut pos)?);
        }
        names.sort();
        Ok(names)
    }

    pub fn begin_transaction(&mut self) -> DocResult<()> {
        self.store.begin_transaction()?;
        Ok(())
    }

    pub fn begin_transaction_with_isolation(&mut self, isolation: IsolationLevel) -> DocResult<()> {
        let session = self.store.active_session();
        self.store.begin_transaction_for(session, isolation)?;
        Ok(())
    }

    pub fn commit_transaction(&mut self) -> DocResult<()> {
        self.store.commit_transaction()?;
        Ok(())
    }

    pub fn rollback_transaction(&mut self) {
        self.store.rollback_transaction();
    }

    pub fn flush(&mut self) -> DocResult<()> {
        self.store.flush()?;
        Ok(())
    }

    pub fn checkpoint(&mut self, env: &mut E) -> DocResult<CheckpointStats> {
        Ok(self.store.checkpoint(env)?)
    }

    fn read_counter(&self, collection: &str) -> DocResult<u64> {
        let Some(bytes) = self.store.get(&counter_key(collection)?)? else {
            return Ok(0);
        };
        let raw: [u8; 8] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| DocError::InvalidDocument("corrupt auto ID counter".to_string()))?;
        Ok(u64::from_be_bytes(raw))
    }

    fn index_fields(&self, collection: &str) -> DocResult<Vec<String>> {
        let mut prefix = vec![TAG_INDEX_DEF];
        push_component(&mut prefix, collection)?;
        let end = prefix_end(&prefix);
        let mut fields = Vec::new();
        for (key, _) in self.store.scan(&prefix, &end)? {
            let mut pos = prefix.len();
            fields.push(read_component(&key, &mut pos)?);
        }
        fields.sort();
        Ok(fields)
    }

    fn scan_docs(&self, collection: &str) -> DocResult<Vec<(String, JsonValue)>> {
        let prefix = document_prefix(collection)?;
        let end = prefix_end(&prefix);
        let mut docs = Vec::new();
        for (key, raw) in self.store.scan(&prefix, &end)? {
            let id = std::str::from_utf8(&key[prefix.len()..])
                .map_err(|_| DocError::InvalidDocument("non-UTF-8 document id".to_string()))?
                .to_string();
            docs.push((id, decode_jsonb(&raw)?));
        }
        Ok(docs)
    }

    fn stage_index_puts(
        &self,
        collection: &str,
        id: &str,
        doc: &JsonValue,
        batch: &mut WriteBatch,
    ) -> DocResult<()> {
        for path in self.index_fields(collection)? {
            if let Some(value) = doc.get_path(&path) {
                batch.put(index_entry_key(collection, &path, value, id)?, Vec::new());
            }
        }
        Ok(())
    }

    fn stage_index_deletes(
        &self,
        collection: &str,
        id: &str,
        doc: &JsonValue,
        batch: &mut WriteBatch,
    ) -> DocResult<()> {
        for path in self.index_fields(collection)? {
            if let Some(value) = doc.get_path(&path) {
                batch.delete(index_entry_key(collection, &path, value, id)?);
            }
        }
        Ok(())
    }
}

/// Convenience for building a document object from key/value pairs.
pub fn document(fields: impl IntoIterator<Item = (impl Into<String>, JsonValue)>) -> JsonValue {
    JsonValue::Object(
        fields
            .into_iter()
            .map(|(k, v)| (k.into(), v))
            .collect::<BTreeMap<_, _>>(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::{FaultConfig, SimEnv};
    use axion_json::parse;

    fn open(env: &mut SimEnv) -> DocStore<SimEnv> {
        DocStore::open(env, "docs").unwrap()
    }

    fn doc(json: &str) -> JsonValue {
        parse(json).unwrap()
    }

    #[test]
    fn insert_auto_id_and_reopen() {
        let mut env = SimEnv::new(7, FaultConfig::lossless());
        let first_id;
        {
            let mut store = open(&mut env);
            first_id = store.insert("users", doc(r#"{"name":"ana"}"#)).unwrap();
            assert_eq!(first_id, format!("{:024x}", 1));
            assert_eq!(first_id.len(), 24);
            let second_id = store.insert("users", doc(r#"{"name":"ben"}"#)).unwrap();
            assert_eq!(second_id, format!("{:024x}", 2));
            let stored = store.get("users", &first_id).unwrap().unwrap();
            assert_eq!(stored.get("_id").unwrap().as_str(), Some(first_id.as_str()));
            assert_eq!(store.list_collections().unwrap(), vec!["users".to_string()]);
        }
        // Reopen from WAL and continue the counter.
        let mut store = open(&mut env);
        let stored = store.get("users", &first_id).unwrap().unwrap();
        assert_eq!(stored.get("name").unwrap().as_str(), Some("ana"));
        let third_id = store.insert("users", doc(r#"{"name":"cara"}"#)).unwrap();
        assert_eq!(third_id, format!("{:024x}", 3));
    }

    #[test]
    fn explicit_ids_duplicates_and_validation() {
        let mut env = SimEnv::new(8, FaultConfig::lossless());
        let mut store = open(&mut env);
        assert_eq!(
            store
                .insert("users", doc(r#"{"_id":"custom","name":"ana"}"#))
                .unwrap(),
            "custom"
        );
        assert!(matches!(
            store.insert("users", doc(r#"{"_id":"custom"}"#)),
            Err(DocError::DuplicateId(_))
        ));
        assert!(matches!(
            store.insert("users", doc(r#"{"_id":5}"#)),
            Err(DocError::InvalidDocument(_))
        ));
        assert!(matches!(
            store.insert("users", doc(r#"[1,2]"#)),
            Err(DocError::InvalidDocument(_))
        ));
    }

    #[test]
    fn index_and_find_across_update_delete_reopen() {
        let mut env = SimEnv::new(9, FaultConfig::lossless());
        let ana_id;
        {
            let mut store = open(&mut env);
            ana_id = store
                .insert(
                    "users",
                    doc(r#"{"name":"ana","profile":{"city":"Paris"},"age":30}"#),
                )
                .unwrap();
            store
                .insert("users", doc(r#"{"name":"ben","profile":{"city":"Rome"},"age":30}"#))
                .unwrap();
            store
                .insert("users", doc(r#"{"name":"cara","age":41}"#))
                .unwrap();

            assert_eq!(store.find("users", &[]).unwrap().len(), 3);
            assert_eq!(store.find("users", &[("age", 30i64.into())]).unwrap().len(), 2);
            assert_eq!(
                store
                    .find("users", &[("profile.city", "Paris".into())])
                    .unwrap()
                    .len(),
                1
            );

            store.create_index("users", "age").unwrap();
            store.create_index("users", "profile.city").unwrap();
            // Idempotent.
            store.create_index("users", "age").unwrap();
            assert_eq!(
                store.list_indexes("users").unwrap(),
                vec!["age".to_string(), "profile.city".to_string()]
            );
            assert_eq!(store.find("users", &[("age", 30i64.into())]).unwrap().len(), 2);
            assert_eq!(
                store
                    .find("users", &[("profile.city", "Rome".into())])
                    .unwrap()
                    .len(),
                1
            );

            // Replace changes indexed value.
            store
                .replace(
                    "users",
                    &ana_id,
                    doc(r#"{"name":"ana","profile":{"city":"Lisbon"},"age":31}"#),
                )
                .unwrap();
            assert_eq!(store.find("users", &[("age", 30i64.into())]).unwrap().len(), 1);
            assert_eq!(store.find("users", &[("age", 31i64.into())]).unwrap().len(), 1);
            assert_eq!(
                store
                    .find("users", &[("profile.city", "Paris".into())])
                    .unwrap()
                    .len(),
                0
            );
            assert_eq!(
                store
                    .find("users", &[("profile.city", "Lisbon".into())])
                    .unwrap()
                    .len(),
                1
            );
            // Compound filter still checked in memory.
            assert_eq!(
                store
                    .find("users", &[("age", 31i64.into()), ("name", "ben".into())])
                    .unwrap()
                    .len(),
                0
            );

            // Delete removes index entries.
            assert!(store.delete("users", &ana_id).unwrap());
            assert!(!store.delete("users", &ana_id).unwrap());
            assert_eq!(store.find("users", &[("age", 31i64.into())]).unwrap().len(), 0);
            assert!(store.get("users", &ana_id).unwrap().is_none());
        }
        // Reopen: docs, indexes, and index entries all survived.
        let mut store = open(&mut env);
        assert_eq!(store.find("users", &[]).unwrap().len(), 2);
        assert_eq!(store.find("users", &[("age", 30i64.into())]).unwrap().len(), 1);
        assert_eq!(
            store
                .find("users", &[("profile.city", "Rome".into())])
                .unwrap()
                .len(),
            1
        );
        store.create_index("users", "name").unwrap();
        assert_eq!(store.find("users", &[("name", "ben".into())]).unwrap().len(), 1);
        assert!(store.drop_index("users", "name").unwrap());
        assert!(!store.drop_index("users", "name").unwrap());
        assert_eq!(
            store.list_indexes("users").unwrap(),
            vec!["age".to_string(), "profile.city".to_string()]
        );
        assert_eq!(store.find("users", &[("name", "ben".into())]).unwrap().len(), 1);
    }

    #[test]
    fn transactions_commit_and_rollback() {
        let mut env = SimEnv::new(10, FaultConfig::lossless());
        let mut store = open(&mut env);
        let id = store.insert("items", doc(r#"{"sku":"a"}"#)).unwrap();

        store.begin_transaction().unwrap();
        store.replace("items", &id, doc(r#"{"sku":"b"}"#)).unwrap();
        store.insert("items", doc(r#"{"sku":"c"}"#)).unwrap();
        store.rollback_transaction();
        assert_eq!(
            store.get("items", &id).unwrap().unwrap().get("sku").unwrap().as_str(),
            Some("a")
        );
        assert_eq!(store.find("items", &[]).unwrap().len(), 1);

        store.begin_transaction().unwrap();
        store.replace("items", &id, doc(r#"{"sku":"z"}"#)).unwrap();
        store.commit_transaction().unwrap();
        assert_eq!(
            store.get("items", &id).unwrap().unwrap().get("sku").unwrap().as_str(),
            Some("z")
        );
    }

    #[test]
    fn values_are_canonical_jsonb() {
        let mut env = SimEnv::new(11, FaultConfig::lossless());
        let mut store = open(&mut env);
        let id = store
            .insert("cfg", doc(r#"{"_id":"x","z":1,"a":{"y":-0.0,"x":[true,null]}}"#))
            .unwrap();
        assert_eq!(
            store.get("cfg", &id).unwrap().unwrap(),
            doc(r#"{"_id":"x","a":{"x":[true,null],"y":0.0},"z":1}"#)
        );
    }
}
