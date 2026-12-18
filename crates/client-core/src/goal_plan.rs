//! Acceptance criteria and a task plan kept on this device.
//!
//! This is separate from the server's native goal. Nothing here is sent to the
//! server, read out of assistant prose on its own, or allowed to change a task
//! except by an explicit user action.

use harness_api::GoalModel;
use identity::SessionKey;
use serde::Deserialize;
use serde::Serialize;

/// Version of the stored document.
pub const GOAL_PLAN_SCHEMA: u32 = 1;

/// Whether a native goal surface (the server's own goal command and
/// status) may be shown for a harness with this goal model. The local
/// plan in this module is kept on the device and stays available either
/// way; only the server-owned surface hides when the model is None.
#[must_use]
pub const fn native_goal_available(model: GoalModel) -> bool {
    model.is_supported()
}

/// Progress of one task, set only by the user.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskStatus {
    /// Not started.
    #[default]
    Todo,
    /// Being worked on.
    InProgress,
    /// Waiting on something.
    Blocked,
    /// Finished.
    Done,
    /// Dropped.
    Cancelled,
}

impl TaskStatus {
    /// Todo, in progress, done, then todo again; other states return to todo.
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Todo => Self::InProgress,
            Self::InProgress => Self::Done,
            Self::Done | Self::Blocked | Self::Cancelled => Self::Todo,
        }
    }
}

/// One task with a stable identity.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PlanTask {
    /// Identity that survives rewrites of the plan.
    pub id: String,
    /// What to do.
    pub title: String,
    /// Progress.
    #[serde(default)]
    pub status: TaskStatus,
    /// Tasks this one waits for.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// User-supplied notes showing the work was done.
    #[serde(default)]
    pub evidence: Vec<String>,
}

/// The stored goal, criteria and plan of one session.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GoalPlan {
    schema: u32,
    server: String,
    session: String,
    /// Project the session belonged to at the last edit.
    pub project: String,
    /// A local goal note. The native goal is the server's and is not here.
    #[serde(default)]
    pub goal: Option<String>,
    /// Acceptance criteria written by the user.
    #[serde(default)]
    pub criteria: Vec<String>,
    /// The accepted plan.
    #[serde(default)]
    pub tasks: Vec<PlanTask>,
    /// An agent's plan waiting for the user to accept or reject it.
    #[serde(default)]
    pub proposal: Option<Vec<PlanTask>>,
}

/// One explicit user change.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlanEdit {
    /// Replace the criteria.
    SetCriteria(Vec<String>),
    /// Replace the accepted plan with user-written steps.
    SetPlan(Vec<String>),
    /// Hold steps as a proposal.
    Propose(Vec<String>),
    /// Make the proposal the plan.
    Accept,
    /// Drop the proposal.
    Reject,
    /// Remove the plan and any proposal.
    ClearPlan,
    /// Advance one task's status.
    CycleTask(String),
}

/// Why a stored document or an edit was refused.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlanError {
    /// Written by a newer build; leave it alone.
    NewerSchema,
    /// Not a plan document.
    Malformed,
    /// Belongs to another server or session.
    WrongOwner,
    /// Two tasks share an identity.
    DuplicateTask,
    /// A task waits on itself, directly or through others.
    Cycle,
    /// A dependency names no task.
    MissingDependency,
    /// There is no proposal to accept or reject.
    NoProposal,
    /// No task has that identity.
    NoTask,
    /// No steps were found.
    NoSteps,
}

impl std::fmt::Display for PlanError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::NewerSchema => "The saved plan was written by a newer Sandcat.",
            Self::Malformed => "The saved plan could not be read.",
            Self::WrongOwner => "The saved plan belongs to another session.",
            Self::DuplicateTask => "Two tasks have the same identity.",
            Self::Cycle => "Tasks depend on each other in a circle.",
            Self::MissingDependency => "A task depends on one that does not exist.",
            Self::NoProposal => "There is no proposed plan.",
            Self::NoTask => "That task no longer exists.",
            Self::NoSteps => "No steps were found.",
        })
    }
}

impl std::error::Error for PlanError {}

/// List items (`- x`, `1. x`, `1) x`), or failing that `;` separated steps.
#[must_use]
pub fn parse_steps(source: &str) -> Vec<String> {
    fn item(line: &str) -> Option<&str> {
        let line = line.trim();
        let rest = line
            .strip_prefix("- ")
            .or_else(|| line.strip_prefix("* "))
            .or_else(|| line.strip_prefix("+ "))
            .or_else(|| {
                let digits = line.trim_start_matches(|c: char| c.is_ascii_digit());
                (digits.len() < line.len())
                    .then(|| {
                        digits
                            .strip_prefix(". ")
                            .or_else(|| digits.strip_prefix(") "))
                    })
                    .flatten()
            })?;
        let rest = rest.trim();
        let rest = ["[ ] ", "[x] ", "[X] "]
            .iter()
            .find_map(|mark| rest.strip_prefix(mark))
            .unwrap_or(rest);
        Some(rest.trim()).filter(|rest| !rest.is_empty())
    }
    let listed: Vec<String> = source.lines().filter_map(item).map(str::to_owned).collect();
    if !listed.is_empty() {
        return listed;
    }
    source
        .split([';', '\n'])
        .map(str::trim)
        .filter(|step| !step.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Builds tasks, keeping the identity and progress of unchanged titles. A new
/// task never reuses an identity, so dependencies cannot move to another task.
fn rewrite(old: &[PlanTask], steps: &[String]) -> Result<Vec<PlanTask>, PlanError> {
    let mut unused: Vec<&PlanTask> = old.iter().collect();
    let mut next = 1usize;
    let tasks: Vec<PlanTask> = steps
        .iter()
        .map(|title| {
            if let Some(index) = unused.iter().position(|task| &task.title == title) {
                return unused.remove(index).clone();
            }
            while old.iter().any(|task| task.id == format!("t{next}")) {
                next += 1;
            }
            let id = format!("t{next}");
            next += 1;
            PlanTask {
                id,
                title: title.clone(),
                status: TaskStatus::Todo,
                depends_on: Vec::new(),
                evidence: Vec::new(),
            }
        })
        .collect();
    let ids: Vec<String> = tasks.iter().map(|task| task.id.clone()).collect();
    // A kept task whose dependency was renamed away must not silently
    // become unblocked: the rewrite is refused and the plan is untouched.
    if tasks
        .iter()
        .flat_map(|task| &task.depends_on)
        .any(|id| !ids.contains(id))
    {
        return Err(PlanError::MissingDependency);
    }
    Ok(tasks)
}

/// Rejects duplicate identities, dangling dependencies and cycles.
fn check(tasks: &[PlanTask]) -> Result<(), PlanError> {
    for (index, task) in tasks.iter().enumerate() {
        if tasks[..index].iter().any(|other| other.id == task.id) {
            return Err(PlanError::DuplicateTask);
        }
        if task
            .depends_on
            .iter()
            .any(|id| !tasks.iter().any(|other| &other.id == id))
        {
            return Err(PlanError::MissingDependency);
        }
    }
    // Repeatedly settle tasks whose dependencies are settled.
    let mut settled: Vec<&str> = Vec::new();
    while settled.len() < tasks.len() {
        let ready: Vec<&str> = tasks
            .iter()
            .filter(|task| !settled.contains(&task.id.as_str()))
            .filter(|task| {
                task.depends_on
                    .iter()
                    .all(|id| settled.contains(&id.as_str()))
            })
            .map(|task| task.id.as_str())
            .collect();
        if ready.is_empty() {
            return Err(PlanError::Cycle);
        }
        settled.extend(ready);
    }
    Ok(())
}

impl GoalPlan {
    /// An empty document owned by one qualified session.
    #[must_use]
    pub fn new(owner: &SessionKey, project: impl Into<String>) -> Self {
        Self {
            schema: GOAL_PLAN_SCHEMA,
            server: owner.server().to_string(),
            session: owner.session().as_str().to_owned(),
            project: project.into(),
            goal: None,
            criteria: Vec::new(),
            tasks: Vec::new(),
            proposal: None,
        }
    }

    /// Reads a stored document, checking its version, owner and tasks.
    ///
    /// # Errors
    ///
    /// Returns [`PlanError::Malformed`] if `body` is not valid plan JSON, [`PlanError::NewerSchema`] if its version is newer than this client reads, [`PlanError::WrongOwner`] if it belongs to another session, or a task-graph error from its checks: [`PlanError::DuplicateTask`], [`PlanError::MissingDependency`], or [`PlanError::Cycle`].
    pub fn decode(owner: &SessionKey, body: &str) -> Result<Self, PlanError> {
        #[derive(Deserialize)]
        struct Version {
            schema: u32,
        }
        let version: Version = serde_json::from_str(body).map_err(|_| PlanError::Malformed)?;
        if version.schema > GOAL_PLAN_SCHEMA {
            return Err(PlanError::NewerSchema);
        }
        let plan: Self = serde_json::from_str(body).map_err(|_| PlanError::Malformed)?;
        if plan.server != owner.server().to_string() || plan.session != owner.session().as_str() {
            return Err(PlanError::WrongOwner);
        }
        check(&plan.tasks)?;
        check(plan.proposal.as_deref().unwrap_or_default())?;
        Ok(plan)
    }

    /// The stored form.
    ///
    /// # Errors
    ///
    /// Returns [`PlanError::Malformed`] if the plan cannot be serialized.
    pub fn encode(&self) -> Result<String, PlanError> {
        serde_json::to_string(self).map_err(|_| PlanError::Malformed)
    }

    /// Applies one change, leaving the document untouched when refused.
    ///
    /// # Errors
    ///
    /// Returns [`PlanError::NoSteps`] for an edit with no steps, [`PlanError::NoProposal`] when accepting or discarding without a proposal, [`PlanError::NoTask`] when a task the edit names is not in the plan, or a task-graph error from rewriting the tasks.
    pub fn apply(&mut self, edit: &PlanEdit) -> Result<(), PlanError> {
        match edit {
            PlanEdit::SetCriteria(criteria) => {
                self.criteria = criteria
                    .iter()
                    .map(|entry| entry.trim().to_owned())
                    .filter(|entry| !entry.is_empty())
                    .collect();
            }
            PlanEdit::SetPlan(steps) => {
                if steps.is_empty() {
                    return Err(PlanError::NoSteps);
                }
                self.tasks = rewrite(&self.tasks, steps)?;
            }
            PlanEdit::Propose(steps) => {
                if steps.is_empty() {
                    return Err(PlanError::NoSteps);
                }
                self.proposal = Some(rewrite(&[], steps)?);
            }
            PlanEdit::Accept => {
                self.tasks = self.proposal.take().ok_or(PlanError::NoProposal)?;
            }
            PlanEdit::Reject => {
                self.proposal.take().ok_or(PlanError::NoProposal)?;
            }
            PlanEdit::ClearPlan => {
                self.tasks.clear();
                self.proposal = None;
            }
            PlanEdit::CycleTask(id) => {
                let task = self
                    .tasks
                    .iter_mut()
                    .find(|task| &task.id == id)
                    .ok_or(PlanError::NoTask)?;
                task.status = task.status.next();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::parse_steps;
    use super::GoalPlan;
    use super::PlanEdit;
    use super::PlanError;
    use super::TaskStatus;

    #[test]
    fn the_native_goal_hides_without_a_goal_model() {
        use harness_api::GoalModel;

        use super::native_goal_available;

        assert!(!native_goal_available(GoalModel::None));
        assert!(native_goal_available(GoalModel::Rounds));
        assert!(native_goal_available(GoalModel::Tokens));
    }

    fn owner(server: u128) -> SessionKey {
        SessionKey::new(
            ServerId::from_uuid(uuid::Uuid::from_u128(server)),
            SessionId::try_new("ses_1").expect("id"),
        )
    }

    fn steps(text: &str) -> Vec<String> {
        parse_steps(text)
    }

    #[test]
    fn lists_and_separated_steps_both_parse() {
        assert_eq!(
            steps("intro\n1. one\n- [x] two\n3) three"),
            ["one", "two", "three"]
        );
        assert_eq!(steps("one; two ;"), ["one", "two"]);
    }

    #[test]
    fn a_rewrite_keeps_identity_and_progress_and_never_reuses_an_id() {
        let mut plan = GoalPlan::new(&owner(1), "prj");
        plan.apply(&PlanEdit::SetPlan(steps("a; b"))).expect("plan");
        plan.apply(&PlanEdit::CycleTask("t2".into()))
            .expect("cycle");
        plan.apply(&PlanEdit::SetPlan(steps("c; b")))
            .expect("rewrite");
        assert_eq!(plan.tasks[0].id, "t3");
        assert_eq!(plan.tasks[1].id, "t2");
        assert_eq!(plan.tasks[1].status, TaskStatus::InProgress);
    }

    #[test]
    fn a_rewrite_that_would_drop_a_dependency_is_refused() {
        let mut plan = GoalPlan::new(&owner(1), "prj");
        plan.apply(&PlanEdit::SetPlan(steps("first; second")))
            .expect("plan");
        // Give "second" a dependency on "first" through a stored document.
        let mut value: serde_json::Value =
            serde_json::from_str(&plan.encode().expect("encode")).expect("json");
        value["tasks"][1]["depends_on"] = serde_json::json!(["t1"]);
        let mut plan = GoalPlan::decode(&owner(1), &value.to_string()).expect("decode");
        // Renaming the dependency's title would drop the dependency.
        assert_eq!(
            plan.apply(&PlanEdit::SetPlan(steps("renamed; second"))),
            Err(PlanError::MissingDependency)
        );
        assert_eq!(plan.tasks[0].title, "first", "the plan is untouched");
        assert_eq!(plan.tasks[1].depends_on, ["t1"]);
        // Keeping the title keeps the dependency.
        plan.apply(&PlanEdit::SetPlan(steps("first; second")))
            .expect("rewrite keeping titles");
        assert_eq!(plan.tasks[1].depends_on, ["t1"]);
    }

    #[test]
    fn a_proposal_changes_nothing_until_accepted() {
        let mut plan = GoalPlan::new(&owner(1), "prj");
        plan.apply(&PlanEdit::SetPlan(steps("mine"))).expect("plan");
        plan.apply(&PlanEdit::Propose(steps("theirs")))
            .expect("propose");
        plan.apply(&PlanEdit::Reject).expect("reject");
        assert_eq!(plan.tasks[0].title, "mine");
        assert_eq!(plan.apply(&PlanEdit::Accept), Err(PlanError::NoProposal));
    }

    #[test]
    fn stored_documents_are_checked() {
        let plan = GoalPlan::new(&owner(1), "prj");
        let body = plan.encode().expect("encode");
        assert_eq!(GoalPlan::decode(&owner(1), &body), Ok(plan.clone()));
        assert_eq!(
            GoalPlan::decode(&owner(2), &body),
            Err(PlanError::WrongOwner)
        );
        assert_eq!(
            GoalPlan::decode(&owner(1), r#"{"schema":9}"#),
            Err(PlanError::NewerSchema)
        );
        let task =
            |id: &str, dep: &str| serde_json::json!({"id": id, "title": id, "depends_on": [dep]});
        let mut value: serde_json::Value = serde_json::from_str(&body).expect("json");
        value["tasks"] = serde_json::json!([task("a", "b"), task("b", "a")]);
        assert_eq!(
            GoalPlan::decode(&owner(1), &value.to_string()),
            Err(PlanError::Cycle)
        );
        value["tasks"] = serde_json::json!([task("a", "a"), task("a", "a")]);
        assert_eq!(
            GoalPlan::decode(&owner(1), &value.to_string()),
            Err(PlanError::DuplicateTask)
        );
    }
}
