//! Pending approvals and questions, and the person's answers to them.

use harness_api as domain;
use harness_api::BackendError;
use harness_api::ErrorKind;
use harness_api::Pending;
use identity::FormId;
use identity::OperationTarget;
use identity::PermissionId;
use identity::SessionKey;
use serde_json::json;
use serde_json::Map;
use serde_json::Value;
use tokio::sync::oneshot;

use crate::connection::refuse;
use crate::connection::CodexConnection;
use crate::connection::BUDGET;
use crate::state::Ask;

impl CodexConnection {
    /// Sends a person's answer to a held request.
    async fn answer(
        &self,
        thread: &str,
        id: &str,
        answer: impl FnOnce(&Ask) -> Option<Value>,
    ) -> Result<(), BackendError> {
        let gone = || BackendError::new(ErrorKind::NotFound, "the request is no longer open");
        let rpc = &self.live().await?.rpc;
        let (rpc_id, result, resolved) = {
            let mut inner = self.shared.lock();
            let open = inner
                .requests
                .get_mut(id)
                .filter(|open| open.thread == thread)
                .ok_or_else(gone)?;
            if open.resolution.is_some() {
                return Err(BackendError::new(
                    ErrorKind::Unknown,
                    "an earlier reply is awaiting Codex confirmation",
                ));
            }
            let result = answer(&open.ask).ok_or_else(|| refuse("the reply does not fit"))?;
            let (resolution, resolved) = oneshot::channel();
            open.resolution = Some(resolution);
            (open.rpc.clone(), result, resolved)
        };
        let unknown = || {
            BackendError::new(
                ErrorKind::Unknown,
                "Codex did not confirm that the request was resolved",
            )
        };
        tokio::time::timeout(BUDGET, async {
            rpc.respond(&rpc_id, result).await.map_err(|_| unknown())?;
            resolved.await.map_err(|_| unknown())
        })
        .await
        .map_err(|_| unknown())?
    }
}

pub(crate) fn decision(reply: domain::PermissionReply, ask: &Ask) -> Option<Value> {
    use domain::PermissionReply as Reply;
    match ask {
        Ask::Approval(request, reject) => {
            let word = match reply {
                Reply::Once => "accept",
                Reply::Always => "acceptForSession",
                Reply::Reject => reject,
                // Plan approvals are not Codex decisions.
                Reply::ApproveAuto | Reply::ApproveAsk => return None,
            };
            // A decision Codex did not offer is never sent.
            request
                .decisions
                .contains(&reply)
                .then(|| json!({ "decision": word }))
        }
        Ask::Grant(_, requested) => Some(match reply {
            Reply::Once => json!({ "permissions": requested, "scope": "turn" }),
            Reply::Always => json!({ "permissions": requested, "scope": "session" }),
            Reply::Reject => json!({ "permissions": {}, "scope": "turn" }),
            // Plan approvals are not Codex decisions.
            Reply::ApproveAuto | Reply::ApproveAsk => return None,
        }),
        Ask::Questions(_) | Ask::Elicitation(_) => None,
    }
}

fn answer_value(value: &domain::AnswerValue) -> Value {
    match value {
        domain::AnswerValue::Text(text) => json!(text),
        domain::AnswerValue::Number(number) => json!(number),
        domain::AnswerValue::Integer(number) => json!(number),
        domain::AnswerValue::Boolean(value) => json!(value),
        domain::AnswerValue::List(values) => json!(values),
    }
}

fn form_result(answer: &domain::FormAnswer, ask: &Ask) -> Option<Value> {
    match ask {
        Ask::Questions(_) => {
            let answers: Map<String, Value> = answer
                .iter()
                .map(|(key, value)| {
                    let values = match value {
                        domain::AnswerValue::List(values) => json!(values),
                        domain::AnswerValue::Text(text) => json!([text]),
                        other => json!([answer_value(other).to_string()]),
                    };
                    (key.clone(), json!({ "answers": values }))
                })
                .collect();
            Some(json!({ "answers": answers }))
        }
        Ask::Elicitation(_) => {
            let content: Map<String, Value> = answer
                .iter()
                .map(|(key, value)| (key.clone(), answer_value(value)))
                .collect();
            Some(json!({ "action": "accept", "content": content }))
        }
        Ask::Approval(..) | Ask::Grant(..) => None,
    }
}

impl domain::InteractionBackend for CodexConnection {
    fn permissions<'a>(
        &'a self,
        session: &'a SessionKey,
    ) -> Pending<'a, Vec<domain::PermissionRequest>> {
        Box::pin(async move {
            let thread = self.own(session)?;
            Ok(self
                .shared
                .lock()
                .requests
                .values()
                .filter(|open| open.thread == thread)
                .filter_map(|open| match &open.ask {
                    Ask::Approval(request, _) | Ask::Grant(request, _) => Some(request.clone()),
                    Ask::Questions(_) | Ask::Elicitation(_) => None,
                })
                .collect())
        })
    }

    fn reply_permission<'a>(
        &'a self,
        target: &'a OperationTarget,
        request: &'a PermissionId,
        reply: domain::PermissionReply,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            self.answer(&thread, request.as_str(), |ask| decision(reply, ask))
                .await
        })
    }

    fn forms<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<domain::FormInfo>> {
        Box::pin(async move {
            let thread = self.own(session)?;
            Ok(self
                .shared
                .lock()
                .requests
                .values()
                .filter(|open| open.thread == thread)
                .filter_map(|open| match &open.ask {
                    Ask::Questions(form) | Ask::Elicitation(form) => Some(form.clone()),
                    Ask::Approval(..) | Ask::Grant(..) => None,
                })
                .collect())
        })
    }

    fn reply_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        answer: &'a domain::FormAnswer,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            self.answer(&thread, form.as_str(), |ask| form_result(answer, ask))
                .await
        })
    }

    fn cancel_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        _message: Option<&'a str>,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            self.answer(&thread, form.as_str(), |ask| match ask {
                Ask::Questions(_) => Some(json!({ "answers": {} })),
                Ask::Elicitation(_) => Some(json!({ "action": "cancel" })),
                Ask::Approval(..) | Ask::Grant(..) => None,
            })
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::decision;
    use crate::state::Ask;
    use harness_api::PermissionReply;
    use harness_api::PermissionRequest;
    use identity::PermissionId;
    use identity::SessionId;
    use serde_json::json;

    fn approval(decisions: Vec<PermissionReply>, reject: &'static str) -> Ask {
        let request = PermissionRequest {
            id: PermissionId::try_new("codex-1-1").expect("permission id"),
            session_id: SessionId::try_new("thread").expect("session id"),
            action: "shell".to_owned(),
            resources: Vec::new(),
            save: Vec::new(),
            message: None,
            decisions,
            remember_scope: Some(harness_api::PermissionScope::Session),
        };
        Ask::Approval(request, reject)
    }

    #[test]
    fn decisions_map_to_the_words_codex_offered() {
        let ask = approval(
            vec![
                PermissionReply::Once,
                PermissionReply::Always,
                PermissionReply::Reject,
            ],
            "cancel",
        );
        assert_eq!(
            decision(PermissionReply::Once, &ask),
            Some(json!({"decision": "accept"}))
        );
        assert_eq!(
            decision(PermissionReply::Always, &ask),
            Some(json!({"decision": "acceptForSession"}))
        );
        assert_eq!(
            decision(PermissionReply::Reject, &ask),
            Some(json!({"decision": "cancel"}))
        );
    }

    #[test]
    fn a_decision_codex_did_not_offer_is_never_sent() {
        let ask = approval(vec![PermissionReply::Reject], "decline");
        assert_eq!(decision(PermissionReply::Always, &ask), None);
        assert_eq!(decision(PermissionReply::Once, &ask), None);
        assert_eq!(decision(PermissionReply::ApproveAuto, &ask), None);
    }
}
