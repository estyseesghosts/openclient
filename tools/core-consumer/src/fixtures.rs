//! Deterministic fake-server fixtures for the conformance scenarios.
//!
//! Every fixture deliberately uses the same upstream identifiers where the
//! scenario is about isolation: two servers can both report `ses_shared`, the
//! same project, the same model and the same permission id. Distinct titles and
//! transcript bodies are the only difference, so a leaked identity is visible.

use std::collections::HashMap;

use fake_opencode::server::FakeConfig;
use serde_json::json;
use serde_json::Value;

pub(crate) const SHARED: &str = "ses_shared";
pub(crate) const SECOND: &str = "ses_second";
pub(crate) const THIRD: &str = "ses_third";
pub(crate) const LONG: &str = "ses_long";
pub(crate) const OTHER: &str = "ses_other";
pub(crate) const PASSWORD: &str = "consumer-password";

/// Builds one session summary with the pinned v2 shape.
pub(crate) fn session(id: &str, title: &str, location: &str) -> Value {
    json!({
        "id": id,
        "projectID": "prj_shared",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "cost": 0.0,
        "tokens": {
            "input": 0, "output": 0, "reasoning": 0,
            "cache": {"read": 0, "write": 0}
        },
        "time": {"created": 1.0, "updated": 2.0},
        "title": title,
        "location": {"directory": location},
        "outcome": "succeeded"
    })
}

/// One assistant answer in the fake wire shape.
pub(crate) fn answer(text: &str) -> Value {
    json!({
        "type": "assistant",
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "content": [{"type": "text", "text": text}]
    })
}

fn catalogs(config: &mut FakeConfig) {
    config.models = vec![
        json!({
            "id": "model",
            "modelID": "model",
            "providerID": "provider",
            "name": "Model",
            "type": "chat",
            "enabled": true,
            "variants": [{"id": "fast"}, {"id": "deep"}],
            "limit": {"context": 100000, "output": 8192}
        }),
        json!({
            "id": "other",
            "modelID": "other",
            "providerID": "provider",
            "name": "Other Model",
            "type": "chat",
            "enabled": true
        }),
    ];
    config.agents = vec![
        json!({
            "id": "build",
            "name": "Build",
            "mode": "primary",
            "hidden": false,
            "request": {"settings": {}},
            "permissions": []
        }),
        json!({
            "id": "plan",
            "name": "Plan",
            "mode": "primary",
            "hidden": false,
            "request": {"settings": {}},
            "permissions": []
        }),
    ];
}

fn two_sessions(name: &str) -> FakeConfig {
    let mut messages = HashMap::new();
    messages.insert(
        SHARED.to_owned(),
        vec![
            json!({
                "id": "msg_user",
                "type": "user",
                "time": {"created": 1.0},
                "text": "hello"
            }),
            {
                let mut item = answer(&format!("{name} transcript answer"));
                item["id"] = json!("msg_assistant");
                item["time"] = json!({"created": 2.0});
                item
            },
        ],
    );
    messages.insert(
        SECOND.to_owned(),
        vec![{
            let mut item = answer(&format!("{name} second answer"));
            item["id"] = json!("msg_second");
            item["time"] = json!({"created": 2.0});
            item
        }],
    );

    let mut config = FakeConfig {
        version: "2.3.0".into(),
        password: Some(PASSWORD.into()),
        sessions: vec![
            session(SHARED, &format!("{name} shared"), "/srv/repo"),
            session(SECOND, &format!("{name} second"), "/srv/repo"),
        ],
        messages,
        forms: HashMap::from([(
            SHARED.to_owned(),
            vec![json!({
                "id": "form_shared",
                "sessionID": SHARED,
                "title": "Name the next step",
                "fields": [
                    {"key": "note", "type": "string", "title": "Note", "required": true}
                ]
            })],
        )]),
        ..FakeConfig::default()
    };
    catalogs(&mut config);
    config
}

/// Two servers that publish identical upstream identifiers.
pub(crate) fn pair(name: &str) -> FakeConfig {
    two_sessions(name)
}

/// One server with three independent sessions. Only the first is initially
/// selected, so the other two must be controllable without being displayed.
pub(crate) fn three_sessions() -> FakeConfig {
    let mut messages = HashMap::new();
    for (id, text) in [
        (SHARED, "first answer"),
        (SECOND, "second answer"),
        (THIRD, "third answer"),
    ] {
        messages.insert(
            id.to_owned(),
            vec![{
                let mut item = answer(text);
                item["id"] = json!(format!("msg_{id}"));
                item["time"] = json!({"created": 2.0});
                item
            }],
        );
    }
    let mut config = FakeConfig {
        version: "2.3.0".into(),
        password: Some(PASSWORD.into()),
        sessions: vec![
            session(SHARED, "first", "/srv/repo"),
            session(SECOND, "second", "/srv/repo"),
            session(THIRD, "third", "/srv/repo"),
        ],
        messages,
        ..FakeConfig::default()
    };
    catalogs(&mut config);
    config
}

/// One session with a short transcript. Used for lifecycle and catalog tests
/// where the fixture must not depend on history paging.
pub(crate) fn single() -> FakeConfig {
    let mut config = two_sessions("single");
    config.sessions.truncate(1);
    config.messages.retain(|id, _| id == SHARED);
    config
}

/// A substantial conversation with reasoning, grouped tools, long tool output,
/// a running shell and an attachment descriptor. A second small session proves
/// that opening one transcript does not require another to be materialized.
pub(crate) fn long_conversation() -> FakeConfig {
    let mut long = Vec::with_capacity(270);
    for index in 0..130 {
        let created = (index * 2 + 1) as f64;
        let mut user = json!({
            "id": format!("msg_long_user_{index}"),
            "type": "user",
            "time": {"created": created},
            "text": format!("Question {index}: keep the long conversation correct.")
        });
        if index == 0 {
            user["files"] = json!([{
                "uri": "file:///srv/long/spec.md",
                "name": "spec.md",
                "mime": "text/markdown"
            }]);
        }
        long.push(user);
        long.push(json!({
            "id": format!("msg_long_assistant_{index}"),
            "type": "assistant",
            "time": {"created": created + 1.0},
            "agent": "build",
            "model": {"id": "model", "providerID": "provider"},
            "content": [
                {
                    "type": "reasoning",
                    "text": format!("Reasoning {index}: inspect the long fixture before answering.")
                },
                {
                    "type": "text",
                    "text": format!("Answer {index}: the deterministic long fixture keeps its identity.")
                },
                {
                    "type": "tool",
                    "id": format!("call_long_{index}"),
                    "name": "read",
                    "executed": true,
                    "time": {"created": created + 0.1, "completed": created + 0.2},
                    "state": {
                        "status": "completed",
                        "input": {"filePath": format!("crates/long/src/part_{index}.rs")},
                        "content": [{
                            "type": "text",
                            "text": format!("long tool output {index}: {}", "x".repeat(3000))
                        }]
                    }
                }
            ]
        }));
    }
    long.push(json!({
        "id": "msg_long_grouped",
        "type": "assistant",
        "time": {"created": 499.0},
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "content": [
            {
                "type": "tool",
                "id": "call_group_a",
                "name": "read",
                "executed": true,
                "time": {"created": 499.1, "completed": 499.2},
                "state": {
                    "status": "completed",
                    "input": {"filePath": "crates/long/src/a.rs"},
                    "content": [{"type": "text", "text": "group a"}]
                }
            },
            {
                "type": "tool",
                "id": "call_group_b",
                "name": "read",
                "executed": true,
                "time": {"created": 499.3, "completed": 499.4},
                "state": {
                    "status": "completed",
                    "input": {"filePath": "crates/long/src/b.rs"},
                    "content": [{"type": "text", "text": "group b"}]
                }
            },
            {
                "type": "tool",
                "id": "call_group_c",
                "name": "grep",
                "executed": true,
                "time": {"created": 499.5, "completed": 499.6},
                "state": {
                    "status": "completed",
                    "input": {"pattern": "fn main", "path": "crates/long"},
                    "content": [{"type": "text", "text": "group c"}]
                }
            }
        ]
    }));
    long.push(json!({
        "id": "msg_long_shell",
        "type": "shell",
        "time": {"created": 500.0},
        "shellID": "sh_long",
        "command": "cargo test --workspace",
        "status": "running",
        "output": {"output": "running 1 test\n", "cursor": 15, "size": 15, "truncated": false}
    }));
    long.push(json!({
        "id": "msg_long_tail",
        "type": "assistant",
        "time": {"created": 501.0},
        "agent": "build",
        "model": {"id": "model", "providerID": "provider"},
        "content": [{"type": "text", "text": "tail answer"}]
    }));

    let mut messages = HashMap::new();
    messages.insert(LONG.to_owned(), long);
    messages.insert(
        OTHER.to_owned(),
        vec![{
            let mut item = answer("the other session answer");
            item["id"] = json!("msg_other");
            item["time"] = json!({"created": 2.0});
            item
        }],
    );

    let mut shell_outputs = HashMap::new();
    shell_outputs.insert(
        "sh_long".to_owned(),
        "running 1 test\n\
         test long::tests::roundtrip ... ok\n\
         test result: ok. 1 passed\n"
            .to_owned(),
    );

    let mut config = FakeConfig {
        version: "2.3.0".into(),
        password: Some(PASSWORD.into()),
        sessions: vec![
            session(LONG, "Long session", "/srv/long"),
            session(OTHER, "Other session", "/srv/long"),
        ],
        messages,
        shell_outputs,
        ..FakeConfig::default()
    };
    catalogs(&mut config);
    config
}
