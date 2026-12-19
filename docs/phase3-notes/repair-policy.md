# Repair: reported prompt policy

A frontend can now read the connected harness's own prompt policy, and
client-core derives its mention and rewind defaults from it. Before this
change the values existed only on the adapter connection. Amaretto
reported plain-text mentions and a fork-checkpoint rewind, OpenCode
reported `file:` URI mentions and staged files, and neither reached a
client, so every frontend assumed the OpenCode values for every harness.

The accessor is a snapshot field. `ServerSnapshot` now carries
`prompt_policy: PromptPolicy` from harness-api, published by the
supervisor for the current connection generation. The supervisor reads
the connection's `prompt_policy()`, `rewind_model()` and `goal_model()`
when the connection comes up, with the two model accessors winning over
the policy's own fields, and resets the field to the fail-closed default
at the start of every (re)connect. Typed accessors sit on the snapshot
(`prompt_policy()`, `rewind_model()`, `mention_dialect()`) and on
`ServerHandle`, and the policy is part of the publication signature, so
a harness change republishes instead of being swallowed as a duplicate.

Client-core derives in three places. `ClientCoordinator::draft_references`
builds a draft's references under the session's reported mention
dialect: a plain-text harness extracts nothing, so no URI and no UTF-16
span is ever built and the typed text goes unchanged. `prepare_rewind`
routes by the reported rewind model through `RewindRoute`: staged files
stages as before, and fork-checkpoint stages through the same backend
mechanism, where staging resolves the boundary's checkpoint and only
commit forks and restores it; a plain session fork never substitutes,
because it copies history without restoring files. History-revert
prepares the history drop, and no model prepares nothing. The history
drop is gated by `Feature::HistoryRevert`, not by the rewind model: a
harness may offer a staged file rewind and a conversation revert at once,
as OpenCode does.
`prepare_revert_commit_reported` and
`prepare_revert_clear_reported` derive the staged commit and clear.
Every explicit API that takes a policy or a model keeps its signature
and its meaning. Passing a policy deliberately still works exactly as
before, which is the point: derivation is the default, not a migration.

Three tests pin the behavior. The runtime adapter-contract test runs a
minimal fake beside two OpenCode servers and checks each snapshot
carries its own harness's values. The client-core coordinator test runs
a fake plain-text fork-checkpoint harness end to end: mentions extract
nothing, and the derived rewind stages against the selected boundary
and commits through the backend, with the fake recording both calls
and no plain fork. The extended
OpenCode coordinator test checks the derived path builds a URI mention
and stages under the reported staged model, so the OpenCode behavior is
unchanged.

Margarita consuming the derived APIs is a separate follow-up. It keeps
passing its explicit OpenCode values until it switches, and now can
switch without inventing a policy of its own.
