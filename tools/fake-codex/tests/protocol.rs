//! Wire-level tests that drive the fake `codex app-server` child directly.
//!
//! These assert on the exact lines the fake writes, because several fidelity
//! bugs live below the backend adapter: a missing reply, an error code nobody
//! upstream ever sees, or a completion that lands before the answer it
//! belongs to.

use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::process::Child;
use std::process::ChildStdin;
use std::process::Command;
use std::process::Stdio;
use std::sync::mpsc;
use std::time::Duration;

/// One fake child process and the lines it writes, oldest first.
struct Fake {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::Receiver<String>,
}

impl Fake {
    fn spawn(environment: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_fake-codex"))
            .arg("app-server")
            // Pin the middle of generated ids so they are predictable.
            .env("FAKE_CODEX_RUN", "run1")
            .envs(environment.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("the fake starts");
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let (sender, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            stdin,
            lines,
        }
    }

    fn send(&mut self, line: &str) {
        writeln!(self.stdin, "{line}").expect("the fake takes the line");
        self.stdin.flush().expect("the line is flushed");
    }

    fn next(&self) -> String {
        self.lines
            .recv_timeout(Duration::from_secs(5))
            .expect("the fake answers in time")
    }

    /// Reads until a line contains `marker` and returns every line read,
    /// the matching one last.
    fn until(&self, marker: &str) -> Vec<String> {
        let mut seen = Vec::new();
        loop {
            let line = self.next();
            let matched = line.contains(marker);
            seen.push(line);
            if matched {
                return seen;
            }
        }
    }

    /// Starts a thread and returns its generated id.
    fn thread(&mut self) -> String {
        self.send(r#"{"id":1,"method":"thread/start","params":{"cwd":"/work"}}"#);
        let reply = self.until("\"id\":1").pop().expect("the start reply");
        extract_id(&reply)
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }
}

/// The first quoted `id` value in a line.
fn extract_id(line: &str) -> String {
    let start = line.find("\"id\":\"").expect("a quoted id in the line") + "\"id\":\"".len();
    let end = line[start..].find('"').expect("the id closes") + start;
    line[start..end].to_owned()
}

#[test]
fn turn_start_on_an_unknown_thread_replies_with_thread_not_found() {
    let mut fake = Fake::spawn(&[]);
    fake.send(
        r#"{"id":7,"method":"turn/start","params":{"threadId":"missing","input":[{"type":"text","text":"hi"}]}}"#,
    );
    let reply = fake.until("\"id\":7").pop().expect("the start reply");
    assert!(
        reply.contains("\"code\":-32600") && reply.contains("thread not found"),
        "an unknown thread is refused like every sibling method: {reply}"
    );
}

#[test]
fn goal_methods_refuse_an_unknown_thread_and_name_a_missing_goal() {
    let mut fake = Fake::spawn(&[]);
    let refused = |fake: &Fake, id: u32, message: &str| {
        let reply = fake
            .until(&format!("\"id\":{id}"))
            .pop()
            .expect("the goal reply");
        assert!(
            reply.contains("\"code\":-32600") && reply.contains(message),
            "expected {message}: {reply}"
        );
    };
    fake.send(r#"{"id":2,"method":"thread/goal/get","params":{"threadId":"missing"}}"#);
    refused(&fake, 2, "thread not found");
    fake.send(
        r#"{"id":3,"method":"thread/goal/set","params":{"threadId":"missing","origin":"user","objective":"orphan"}}"#,
    );
    refused(&fake, 3, "thread not found");
    fake.send(
        r#"{"id":4,"method":"thread/goal/clear","params":{"threadId":"missing","origin":"user"}}"#,
    );
    refused(&fake, 4, "thread not found");

    let thread = fake.thread();
    // A status-only set on a thread with no goal names the goal, not the thread.
    fake.send(&format!(
        r#"{{"id":6,"method":"thread/goal/set","params":{{"threadId":"{thread}","origin":"user","status":"paused"}}}}"#
    ));
    refused(&fake, 6, "goal not found");

    fake.send(&format!(
        r#"{{"id":7,"method":"thread/goal/set","params":{{"threadId":"{thread}","origin":"user","objective":"ship it","tokenBudget":500}}}}"#
    ));
    let set = fake.until("\"id\":7").pop().expect("the set reply");
    assert!(set.contains("ship it"), "the goal is set: {set}");
    fake.send(&format!(
        r#"{{"id":8,"method":"thread/goal/get","params":{{"threadId":"{thread}"}}}}"#
    ));
    let get = fake.until("\"id\":8").pop().expect("the get reply");
    assert!(get.contains("ship it"), "the goal reads back: {get}");
    fake.send(&format!(
        r#"{{"id":9,"method":"thread/goal/clear","params":{{"threadId":"{thread}","origin":"user"}}}}"#
    ));
    let cleared = fake.until("\"id\":9").pop().expect("the clear reply");
    assert!(
        cleared.contains("\"cleared\":true"),
        "the goal clears: {cleared}"
    );
}

#[test]
fn review_start_replies_with_the_started_turn_before_completing_it() {
    let mut fake = Fake::spawn(&[]);
    let thread = fake.thread();
    fake.send(&format!(
        r#"{{"id":2,"method":"review/start","params":{{"threadId":"{thread}","delivery":"inline","target":{{"type":"uncommittedChanges"}}}}}}"#
    ));
    // A real review is asynchronous: the answer naming the in-progress turn
    // reaches the client ahead of turn/completed, so the backend's
    // active-marking path runs before the turn finishes.
    let mut reply: Option<String> = None;
    let mut completed = false;
    for _ in 0..16 {
        let line = fake.next();
        if line.contains("\"id\":2") && line.contains("\"result\"") {
            reply = Some(line.clone());
        }
        if line.contains("turn/completed") {
            completed = true;
            break;
        }
    }
    let reply = reply.expect("the review reply lands before turn/completed");
    assert!(completed, "the review turn completes afterwards");
    assert!(
        reply.contains("\"status\":\"inProgress\"")
            && reply.contains(&format!("\"reviewThreadId\":\"{thread}\"")),
        "the reply carries the started turn: {reply}"
    );
    fake.send(&format!(
        r#"{{"id":3,"method":"thread/turns/list","params":{{"threadId":"{thread}"}}}}"#
    ));
    let listed = fake.until("\"id\":3").pop().expect("the turns reply");
    assert!(
        listed.contains("\"status\":\"completed\""),
        "the finished review turn is recorded: {listed}"
    );
}

#[test]
fn turns_list_on_an_empty_thread_is_an_empty_page_by_default() {
    let mut fake = Fake::spawn(&[]);
    let thread = fake.thread();
    fake.send(&format!(
        r#"{{"id":2,"method":"thread/turns/list","params":{{"threadId":"{thread}"}}}}"#
    ));
    let page = fake.until("\"id\":2").pop().expect("the empty page");
    assert!(
        page.contains("\"data\":[]") && !page.contains("-32601"),
        "an empty thread lists as an empty page: {page}"
    );

    // A thread with a finished turn still lists it.
    fake.send(&format!(
        r#"{{"id":3,"method":"turn/start","params":{{"threadId":"{thread}","input":[{{"type":"text","text":"hello"}}]}}}}"#
    ));
    fake.until("turn/completed");
    fake.send(&format!(
        r#"{{"id":4,"method":"thread/turns/list","params":{{"threadId":"{thread}"}}}}"#
    ));
    let page = fake.until("\"id\":4").pop().expect("the filled page");
    assert!(
        page.contains("echo: hello") && page.contains("\"status\":\"completed\""),
        "the finished turn is listed: {page}"
    );
}

#[test]
fn turns_list_unsupported_knob_restores_the_legacy_refusal() {
    let mut fake = Fake::spawn(&[("FAKE_CODEX_TURNS_LIST_UNSUPPORTED", "1")]);
    let thread = fake.thread();
    fake.send(&format!(
        r#"{{"id":2,"method":"thread/turns/list","params":{{"threadId":"{thread}"}}}}"#
    ));
    let page = fake.until("\"id\":2").pop().expect("the legacy refusal");
    assert!(
        page.contains("\"code\":-32601"),
        "the knob pins the old behavior: {page}"
    );
}

#[test]
fn turns_list_unmaterialized_knob_pins_the_codex_0179_refusal() {
    let mut fake = Fake::spawn(&[("FAKE_CODEX_TURNS_LIST_UNMATERIALIZED", "1")]);
    let thread = fake.thread();
    fake.send(&format!(
        r#"{{"id":2,"method":"thread/turns/list","params":{{"threadId":"{thread}"}}}}"#
    ));
    let page = fake
        .until("\"id\":2")
        .pop()
        .expect("the materialization refusal");
    assert!(
        page.contains("\"code\":-32600")
            && page.contains(&format!("thread {thread} is not materialized yet")),
        "the knob pins Codex 0.179's refusal before the first user message: {page}"
    );
}

#[test]
fn deleting_an_unknown_thread_is_refused() {
    let mut fake = Fake::spawn(&[]);
    fake.send(r#"{"id":2,"method":"thread/delete","params":{"threadId":"missing"}}"#);
    let reply = fake.until("\"id\":2").pop().expect("the delete reply");
    assert!(
        reply.contains("\"code\":-32600") && reply.contains("thread not found"),
        "deleting a missing thread is refused like its siblings: {reply}"
    );

    let thread = fake.thread();
    fake.send(&format!(
        r#"{{"id":3,"method":"thread/delete","params":{{"threadId":"{thread}"}}}}"#
    ));
    let reply = fake.until("\"id\":3").pop().expect("the delete reply");
    assert!(
        reply.contains("\"result\":{}"),
        "an existing thread deletes: {reply}"
    );
    fake.send(&format!(
        r#"{{"id":4,"method":"thread/read","params":{{"threadId":"{thread}"}}}}"#
    ));
    let reply = fake.until("\"id\":4").pop().expect("the read reply");
    assert!(
        reply.contains("\"code\":-32600"),
        "the deleted thread is gone: {reply}"
    );
}

#[test]
fn an_ask_approval_carries_a_distinctive_string_id() {
    let mut fake = Fake::spawn(&[]);
    let thread = fake.thread();
    fake.send(&format!(
        r#"{{"id":2,"method":"turn/start","params":{{"threadId":"{thread}","input":[{{"type":"text","text":"ASK"}}]}}}}"#
    ));
    let request = fake
        .until("requestApproval")
        .pop()
        .expect("the approval request");
    assert!(
        request.contains("\"id\":\"approval-") && !request.contains("\"id\":0"),
        "the approval id cannot collide with a numeric client id: {request}"
    );
    let approval = extract_id(&request);
    fake.send(&format!(
        r#"{{"id":"{approval}","result":{{"decision":"decline"}}}}"#
    ));
    fake.until("turn/completed");
}
