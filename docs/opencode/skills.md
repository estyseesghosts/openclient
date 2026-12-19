# Skills in the OpenCode adapter

A skill is an instruction bundle the server publishes. OpenCode exposes three
operations over it, and the adapter maps all three.

`skill.list` (`GET /api/skill`) returns the catalog for one location. The
neutral `SkillSummary` keeps the identifier, name, optional description and
the auto-invoke flag. It drops the `SKILL.md` body and the local path on
purpose: both are read through the file route, and neither belongs in stored
catalog state.

`experimental.skill.file` (`GET /api/experimental/skill/{skillID}/file/*`)
reads one file of one skill. The path is relative to the skill root in the
server's spelling, validated before the request, and sent as explicit URL
segments. The answer is raw bytes with the server's content type; the read is
bounded by the caller's byte budget and an oversize file is an error, never a
silent truncation. `SKILL.md` returns the body without frontmatter. An empty
file is a real empty answer, distinct from a harness that cannot read files.

`experimental.session.skill` (`POST /api/experimental/session/{sessionID}/skill`)
activates a skill in a session: the server appends a skill message and, when
`resume` is set, resumes execution. The request is a mutation. An absent
`resume` is omitted from the body so the server keeps its own default, which
is distinct from an explicit false. A lost acknowledgement is never retried
blindly; reconcile the session instead.

There is nothing else to map. The pinned schema has no route that enables,
disables, installs, removes or reloads a skill, so the adapter advertises none.
`skill.updated` decodes as `CatalogChangeKind::Skills`. The runtime re-reads
the skills catalog for every cached location on it; a change that arrives
while a read is in flight coalesces into exactly one follow-up read, and a
result from a replaced connection is discarded.
