use harness_api::ModelInfo;
use harness_api::ModelRef;
use identity::ServerId;

use super::check_model;
use super::write_pin;
use super::ModelUnavailable;
use super::PinRecord;
use super::PinScope;
use super::RecentModels;
use super::RECENT_MODEL_LIMIT;
use crate::session_choice::SessionPreference;

fn model(id: &str, variant: Option<&str>) -> ModelRef {
    ModelRef {
        id: id.into(),
        provider_id: "p".into(),
        variant: variant.map(Into::into),
    }
}

fn pin(id: &str) -> Option<SessionPreference> {
    Some(SessionPreference {
        model: Some(model(id, None)),
        agent: None,
    })
}

fn catalog() -> Vec<ModelInfo> {
    let wire: Vec<protocol_v2::ModelInfo> = serde_json::from_value(serde_json::json!([
        {"providerID": "p", "modelID": "a", "enabled": true, "variants": [{"id": "high"}]},
        {"providerID": "p", "modelID": "b", "enabled": true},
        {"providerID": "p", "modelID": "off", "enabled": false}
    ]))
    .expect("catalog");
    wire.iter().map(backend_opencode::model_info).collect()
}

/// Two processes share a store; each write is a read-modify-write.
struct Shared(Option<String>);

impl Shared {
    fn pin(&mut self, value: Option<SessionPreference>) {
        if let Some(next) = write_pin(self.0.as_deref(), value) {
            self.0 = Some(next);
        }
    }

    fn record(&self) -> PinRecord {
        self.0
            .as_deref()
            .and_then(PinRecord::decode)
            .unwrap_or_default()
    }
}

#[test]
fn a_pin_at_the_revision_ceiling_refuses_to_wrap() {
    let stored = serde_json::to_string(&PinRecord {
        revision: u64::MAX,
        value: pin("a"),
    })
    .expect("stored");
    assert_eq!(write_pin(Some(&stored), pin("b")), None);
    assert_eq!(write_pin(Some(&stored), None), None);
    // Recents at the ceiling saturate instead of wrapping either.
    let mut recents = RecentModels::default();
    let server = ServerId::new();
    recents.remember(server, model("a", None), u64::MAX);
    recents.remember(server, model("b", None), u64::MAX);
    assert_eq!(recents.for_server(server).count(), 2);
}

#[test]
fn a_stale_copy_cannot_bring_back_a_cleared_pin() {
    let mut store = Shared(None);
    store.pin(pin("a"));
    // The second process read the pin before the first cleared it.
    let stale = store.record();
    store.pin(None);
    let cleared = store.record();
    assert_eq!(cleared.pinned(), None);
    assert_eq!(stale.clone().merge(cleared.clone()).pinned(), None);
    assert_eq!(cleared.clone().merge(stale).pinned(), None);
    // Clearing again writes nothing, so it cannot race a later pin.
    assert_eq!(write_pin(store.0.as_deref(), None), None);
    // A new explicit pin is newer than the tombstone.
    store.pin(pin("b"));
    assert_eq!(store.record().revision, cleared.revision + 1);
    assert_eq!(
        store.record().pinned().and_then(|p| p.model.as_ref()),
        Some(&model("b", None))
    );
}

#[test]
fn an_equal_revision_clear_wins_a_merge() {
    let kept = PinRecord {
        revision: 3,
        value: pin("a"),
    };
    let cleared = PinRecord {
        revision: 3,
        value: None,
    };
    assert_eq!(kept.clone().merge(cleared.clone()).pinned(), None);
    assert_eq!(cleared.merge(kept).pinned(), None);
}

#[test]
fn a_pin_from_before_revisions_is_kept_until_rewritten() {
    let legacy = SessionPreference {
        model: Some(model("a", Some("high"))),
        agent: Some("build".into()),
    }
    .encode()
    .expect("encode");
    let record = PinRecord::decode(&legacy).expect("legacy");
    assert_eq!(record.revision, 0);
    assert_eq!(
        record.pinned().and_then(|p| p.agent.as_deref()),
        Some("build")
    );
    let empty = SessionPreference::default().encode().expect("encode");
    assert_eq!(PinRecord::decode(&empty).expect("empty").pinned(), None);
    let rewritten = write_pin(Some(&legacy), None).expect("clear");
    assert_eq!(PinRecord::decode(&rewritten).expect("record").revision, 1);
    assert!(PinRecord::decode("not json").is_none());
}

#[test]
fn the_same_location_on_two_servers_is_two_scopes() {
    let first = PinScope::Project {
        server: ServerId::new(),
        location: "/srv/app".into(),
    };
    let second = PinScope::Project {
        server: ServerId::new(),
        location: "/srv/app".into(),
    };
    assert_ne!(first.key(), second.key());
    assert_ne!(first.key(), PinScope::Application.key());
    assert_eq!(PinScope::Application.key(), "choice/application");
}

#[test]
fn prompts_need_the_model_and_variant_in_a_loaded_catalog() {
    let models = catalog();
    assert_eq!(
        check_model(&model("a", Some("high")), Some(&models)),
        Ok(())
    );
    assert_eq!(check_model(&model("b", None), Some(&models)), Ok(()));
    assert_eq!(
        check_model(&model("a", None), None),
        Err(ModelUnavailable::CatalogNotLoaded)
    );
    assert_eq!(
        check_model(&model("gone", None), Some(&models)),
        Err(ModelUnavailable::Unknown)
    );
    assert_eq!(
        check_model(&model("off", None), Some(&models)),
        Err(ModelUnavailable::Disabled)
    );
    // A variant chosen for one model does not carry over to one without it.
    assert_eq!(
        check_model(&model("b", Some("high")), Some(&models)),
        Err(ModelUnavailable::UnknownVariant("high".into()))
    );
}

#[test]
fn recents_from_two_processes_merge_without_loss() {
    let server = ServerId::new();
    let other = ServerId::new();
    let mut first = RecentModels::default();
    let mut second = RecentModels::default();
    first.remember(server, model("a", None), 10);
    second.remember(server, model("b", None), 20);
    second.remember(other, model("c", None), 5);
    first.remember(server, model("a", Some("high")), 30);

    let mut stored: Option<String> = None;
    stored = first.merge_into_stored(stored.as_deref());
    stored = second.merge_into_stored(stored.as_deref());
    let merged = RecentModels::decode(stored.as_deref().expect("stored")).expect("decode");
    let ids: Vec<_> = merged
        .for_server(server)
        .map(|m| (m.id.as_str(), m.variant.as_deref()))
        .collect();
    assert_eq!(ids, [("a", Some("high")), ("b", None), ("a", None)]);
    assert_eq!(merged.for_server(other).count(), 1);

    // Writing an older copy again changes nothing.
    let again = first.merge_into_stored(stored.as_deref());
    assert_eq!(RecentModels::decode(&again.expect("again")), Some(merged));
}

#[test]
fn recents_are_bounded_deduplicated_and_filtered_by_catalog() {
    let server = ServerId::new();
    let mut recents = RecentModels::default();
    for index in 0..RECENT_MODEL_LIMIT + 3 {
        recents.remember(server, model(&format!("m{index}"), None), 1);
    }
    assert_eq!(recents.for_server(server).count(), RECENT_MODEL_LIMIT);
    let mut recents = RecentModels::default();
    recents.remember(server, model("a", Some("high")), 1);
    recents.remember(server, model("b", Some("high")), 1);
    recents.remember(server, model("gone", None), 1);
    recents.remember(server, model("a", Some("high")), 1);
    assert_eq!(recents.for_server(server).count(), 3);
    let models = catalog();
    assert_eq!(
        recents.available(server, Some(&models)),
        [model("a", Some("high"))]
    );
    assert!(recents.available(server, None).is_empty());
}

#[test]
fn an_equal_revision_merge_converges_in_either_order() {
    let first = PinRecord {
        revision: 3,
        value: pin("a"),
    };
    let second = PinRecord {
        revision: 3,
        value: pin("b"),
    };
    assert_eq!(
        first.clone().merge(second.clone()),
        second.merge(first),
        "equal-revision pins must converge whichever copy merges second"
    );
}

#[test]
fn a_decoded_recent_list_is_sorted_and_bounded() {
    let server = ServerId::new();
    // More than the limit, deliberately out of order.
    let mut entries: Vec<serde_json::Value> = Vec::new();
    for index in 0..RECENT_MODEL_LIMIT + 5 {
        entries.push(serde_json::json!({
            "model": model(&format!("m{index}"), None),
            "used_at": index as u64,
        }));
    }
    entries.reverse();
    let stored = serde_json::json!({ server.to_string(): entries }).to_string();
    let decoded = RecentModels::decode(&stored).expect("decode");
    let ids: Vec<_> = decoded.for_server(server).map(|m| m.id.as_str()).collect();
    assert_eq!(ids.len(), RECENT_MODEL_LIMIT);
    assert_eq!(ids[0], format!("m{}", RECENT_MODEL_LIMIT + 4));
    assert_eq!(ids[ids.len() - 1], "m5");
}

#[test]
fn stored_recents_from_earlier_releases_keep_their_order() {
    let server = ServerId::new();
    let legacy = serde_json::json!({
        server.to_string(): [model("one", None), model("two", None)],
        "not-a-server": [model("x", None)],
    })
    .to_string();
    let decoded = RecentModels::decode(&legacy).expect("legacy");
    let ids: Vec<_> = decoded.for_server(server).map(|m| m.id.as_str()).collect();
    assert_eq!(ids, ["one", "two"]);
    assert!(RecentModels::decode("{not json").is_none());
    // An unreadable stored list is replaced, not merged.
    let mut mine = RecentModels::default();
    mine.remember(server, model("a", None), 1);
    let replaced = mine.merge_into_stored(Some("{not json")).expect("replaced");
    assert_eq!(RecentModels::decode(&replaced), Some(mine));
}
