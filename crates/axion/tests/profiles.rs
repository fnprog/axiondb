use axion::manifest::AxionManifest;
use axion::{
    capability_registry, resolve_capabilities, resolve_profile, AxionError, Capabilities,
    CapabilityId, CapabilityStatus, Profile,
};

#[test]
fn registry_is_complete_and_ordered() {
    let registry = capability_registry();
    assert_eq!(registry.len(), CapabilityId::ALL.len());
    for (desc, id) in registry.iter().zip(CapabilityId::ALL) {
        assert_eq!(desc.id, id);
        assert_eq!(desc.version, "1");
        assert!(!desc.description.is_empty());
        assert_eq!(desc.id.as_str(), desc.id.as_str().to_ascii_lowercase());
    }
    let embedded = CapabilityId::Embedded.descriptor();
    assert_eq!(embedded.status, CapabilityStatus::Stable);
    assert!(embedded.compiled);
    assert!(embedded.dependencies.is_empty());
    assert_eq!(embedded.feature_gate, None);

    let server = CapabilityId::Server.descriptor();
    assert_eq!(server.feature_gate, Some("server"));
    assert!(server.dependencies.contains(&CapabilityId::SqlHttp));
    assert!(server.dependencies.contains(&CapabilityId::Embedded));
}

#[test]
fn parsing_profiles_and_dependency_closure() {
    for blank in ["", "   ", ","] {
        let profile = Profile::parse(blank).expect("blank defaults to embedded");
        assert_eq!(profile.source(), "embedded");
        assert!(profile.capabilities().contains(CapabilityId::Embedded));
        assert_eq!(profile.capabilities().requested().count(), 1);
    }

    let profile = Profile::parse("server, sync").expect("parse");
    let caps = profile.capabilities();
    assert!(caps.contains(CapabilityId::Server));
    assert!(caps.contains(CapabilityId::SqlHttp));
    assert!(caps.contains(CapabilityId::Sync));
    assert!(caps.contains(CapabilityId::Embedded));
    assert_eq!(caps.requested().count(), 2);

    let full = Profile::parse("full").unwrap();
    for id in CapabilityId::ALL {
        assert!(full.capabilities().contains(id), "full must include {id:?}");
    }

    assert!(matches!(
        Profile::parse("server,nope"),
        Err(AxionError::UnknownCapability(name)) if name == "nope"
    ));

    // Cargo feature names are not profile capability tokens.
    for feature_name in ["compiler", "hybrid-lakehouse"] {
        assert!(
            matches!(
                Profile::parse(feature_name),
                Err(AxionError::UnknownCapability(name)) if name == feature_name
            ),
            "{feature_name} must not silently parse as a capability"
        );
    }
}

#[test]
fn validation_tracks_compiled_features() {
    // Embedded is always available.
    Profile::parse_validated("embedded").expect("embedded compiled");
    assert!(Capabilities::embedded().validate().is_ok());

    // Every capability validates iff its Cargo feature combination is compiled.
    for id in CapabilityId::ALL {
        let caps = Capabilities::parse(id.as_str()).expect("parse capability");
        let expected_compiled = match id {
            CapabilityId::Embedded => true,
            CapabilityId::SqlHttp => cfg!(feature = "sql-http"),
            CapabilityId::Server => cfg!(feature = "server"),
            CapabilityId::Analytics => cfg!(feature = "analytics"),
            CapabilityId::Search => cfg!(feature = "search"),
            CapabilityId::Sync => cfg!(feature = "sync"),
            CapabilityId::Ha => cfg!(feature = "ha"),
            CapabilityId::Graph => cfg!(feature = "graph"),
            CapabilityId::Hybrid => cfg!(feature = "hybrid"),
            CapabilityId::Doc => cfg!(feature = "doc"),
            CapabilityId::Lakehouse => cfg!(feature = "analytics"),
            CapabilityId::Cluster => cfg!(feature = "cluster"),
        };
        assert_eq!(id.compiled(), expected_compiled);
        let result = caps.validate();
        if expected_compiled {
            assert!(result.is_ok(), "{id:?} should validate");
        } else {
            match result {
                Err(AxionError::UnsupportedCapability {
                    capability,
                    feature_gate,
                }) => {
                    assert_eq!(capability, id.as_str());
                    assert!(feature_gate.is_some());
                }
                other => panic!("expected UnsupportedCapability for {id:?}, got {other:?}"),
            }
        }
    }
}

#[cfg(not(feature = "search"))]
#[test]
fn missing_search_feature_fails_closed() {
    let err = Profile::parse_validated("search").unwrap_err();
    assert!(matches!(
        err,
        AxionError::UnsupportedCapability { ref capability, feature_gate: Some("search") }
            if capability == "search"
    ));
}

#[cfg(feature = "search")]
#[test]
fn search_feature_enables_search_profile() {
    let profile = Profile::parse_validated("search").expect("search compiled");
    assert!(profile.capabilities().contains(CapabilityId::Search));
    let db = axion::Axion::open_memory_with_profile(11, "search").expect("open with search");
    assert_eq!(
        db.capabilities()
            .descriptors()
            .iter()
            .find(|d| d.id == CapabilityId::Search)
            .map(|d| d.compiled),
        Some(true)
    );
    assert!(db.manifest().unwrap().capabilities.contains("search"));
}

#[test]
fn manifest_capability_validation() {
    let embedded = Capabilities::embedded();
    let mut manifest = AxionManifest::new();
    manifest.capabilities.insert("embedded".to_string());
    embedded
        .validate_manifest(&manifest)
        .expect("embedded manifest");

    manifest.capabilities.insert("search".to_string());
    let result = embedded.validate_manifest(&manifest);
    if cfg!(feature = "search") {
        // Compiled, but the embedded profile did not enable it.
        assert!(matches!(
            result,
            Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "search"
        ));
    } else {
        assert!(matches!(
            result,
            Err(AxionError::UnsupportedCapability { ref capability, .. }) if capability == "search"
        ));
    }

    let mut unknown = AxionManifest::new();
    unknown.capabilities.insert("future-capability".to_string());
    assert!(matches!(
        embedded.validate_manifest(&unknown),
        Err(AxionError::UnknownCapability(ref cap)) if cap == "future-capability"
    ));
}

#[test]
fn profile_resolution_precedence_and_default() {
    let profile = resolve_profile(Some("analytics"), Some("server"), Some("sync")).unwrap();
    assert!(profile.capabilities().contains(CapabilityId::Analytics));
    assert!(!profile.capabilities().contains(CapabilityId::Server));

    let profile = resolve_profile(None, Some("server"), Some("sync")).unwrap();
    assert!(profile.capabilities().contains(CapabilityId::Server));
    assert!(!profile.capabilities().contains(CapabilityId::Sync));

    let profile = resolve_profile(None, None, Some("sync")).unwrap();
    assert!(profile.capabilities().contains(CapabilityId::Sync));

    let profile = resolve_profile(Some("  "), Some(""), None).unwrap();
    assert_eq!(profile.source(), "embedded");
    assert!(profile.capabilities().contains(CapabilityId::Embedded));

    let caps = resolve_capabilities(Some("embedded"), Some("server"), None).unwrap();
    assert!(caps.contains(CapabilityId::Embedded));
    assert!(!caps.contains(CapabilityId::Server));
}

#[test]
fn trait_prototypes_are_object_safe_or_implementable() {
    use axion::contracts::{ReplicationLog, StorageTier, TableProvider};
    use axion::manifest::{TableLayout, TableSchema, TierKind};
    use axion::schema::Value;

    struct Stub(TableSchema);
    impl TableProvider for Stub {
        fn schema(&self) -> &TableSchema {
            &self.0
        }
        fn get_by_pk(&self, _pk: &Value) -> Result<Option<Vec<Value>>, AxionError> {
            Ok(None)
        }
        fn scan_rows(
            &self,
            _snapshot_lsn: Option<u64>,
            _projection: Option<&[String]>,
            _limit: Option<usize>,
        ) -> Result<Vec<Vec<Value>>, AxionError> {
            Ok(Vec::new())
        }
    }
    struct Tier;
    impl StorageTier for Tier {
        fn kind(&self) -> TierKind {
            TierKind::Hot
        }
        fn materialize(&mut self, _snapshot_lsn: u64) -> Result<(), AxionError> {
            Ok(())
        }
    }
    struct Log(Vec<(u64, Vec<u8>)>);
    impl ReplicationLog for Log {
        type Entry = Vec<u8>;
        fn append(&mut self, entry: Self::Entry) -> Result<u64, AxionError> {
            let lsn = self.0.last().map_or(1, |(lsn, _)| lsn + 1);
            self.0.push((lsn, entry));
            Ok(lsn)
        }
        fn entries_after(
            &self,
            after_lsn: u64,
            limit: usize,
        ) -> Result<Vec<Self::Entry>, AxionError> {
            Ok(self
                .0
                .iter()
                .filter(|(lsn, _)| *lsn > after_lsn)
                .take(limit)
                .map(|(_, entry)| entry.clone())
                .collect())
        }
        fn commit_lsn(&self) -> u64 {
            self.0.last().map_or(0, |(lsn, _)| *lsn)
        }
    }

    let mut tier = Tier;
    assert_eq!(StorageTier::kind(&tier), TierKind::Hot);
    assert!(!tier.is_synchronous());
    tier.materialize(1).unwrap();
    let mut log = Log(Vec::new());
    log.append(vec![1]).unwrap();
    assert_eq!(log.commit_lsn(), 1);
    assert_eq!(log.entries_after(0, 10).unwrap(), vec![vec![1]]);

    // Ensure the stub also satisfies the row-layout default.
    let schema = TableSchema {
        id: 1,
        name: "t".to_string(),
        columns: Vec::new(),
        pk_idx: 0,
        indexes: Vec::new(),
        next_index_id: 1,
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        valid_time: None,
        system_time: None,
    };
    assert_eq!(Stub(schema).layout(), TableLayout::Row);
}

#[cfg(not(feature = "graph"))]
#[test]
fn missing_graph_feature_fails_closed() {
    let err = Profile::parse_validated("graph").unwrap_err();
    assert!(matches!(
        err,
        AxionError::UnsupportedCapability { ref capability, feature_gate: Some("graph") }
            if capability == "graph"
    ));
}

#[cfg(feature = "graph")]
#[test]
fn graph_capability_resolves_embedded_and_validates_manifest() {
    let profile = Profile::parse_validated("graph").expect("graph compiled");
    assert!(profile.capabilities().contains(CapabilityId::Graph));
    assert!(profile.capabilities().contains(CapabilityId::Embedded));

    let mut manifest = AxionManifest::new();
    manifest.capabilities.insert("graph".to_string());
    profile.capabilities().validate_manifest(&manifest).unwrap();

    let embedded = Capabilities::embedded();
    assert!(matches!(
        embedded.validate_manifest(&manifest),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
}

#[cfg(not(feature = "hybrid"))]
#[test]
fn missing_hybrid_feature_fails_closed() {
    let err = Profile::parse_validated("hybrid").unwrap_err();
    assert!(matches!(
        err,
        AxionError::UnsupportedCapability { ref capability, feature_gate: Some("hybrid") }
            if capability == "hybrid"
    ));
}

#[cfg(feature = "hybrid")]
#[test]
fn hybrid_capability_resolves_embedded_and_validates_manifest() {
    let profile = Profile::parse_validated("hybrid").expect("hybrid compiled");
    assert!(profile.capabilities().contains(CapabilityId::Hybrid));
    assert!(profile.capabilities().contains(CapabilityId::Embedded));
    assert_eq!(
        CapabilityId::Hybrid.descriptor().status,
        CapabilityStatus::Experimental
    );

    let mut manifest = AxionManifest::new();
    manifest.capabilities.insert("hybrid".to_string());
    profile.capabilities().validate_manifest(&manifest).unwrap();

    let embedded = Capabilities::embedded();
    assert!(matches!(
        embedded.validate_manifest(&manifest),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "hybrid"
    ));
}
