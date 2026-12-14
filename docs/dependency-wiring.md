# Dependency wiring

OpenClient is a workspace, so most cross-crate dependencies are internal
paths. The one dependency that leaves this repository is the Amaretto
wire types: the `proto` crate in the Amaretto checkout, consumed as
`amaretto-proto` by `backend-amaretto`, `runtime` (dev), and
`fake-amaretto`.

That dependency is declared exactly once, in `[workspace.dependencies]`
in the root `Cargo.toml`, and the three consumers inherit it with
`amaretto-proto.workspace = true`. It used to be spelled out per crate
as a relative path four directories up. That only resolved when this
checkout sat at one exact depth below a sibling Amaretto checkout, so
it broke in any other workspace location. One entry is also the whole
point: there is currently one place to repoint, not four.

## Why a path, and why an absolute one

Amaretto offers no pinable source today. Its checkout has no git
remote configured, so there is no remote revision to depend on. Its
`proto` crate is not published either: crates.io's `proto` is an
unrelated crate by someone else, so a registry entry would silently
be a different crate wearing the same name. A path dependency is
therefore the least fake option available, and the entry uses the
absolute path to the Amaretto checkout on this machine. That builds
from any workspace location here, and fails loudly with a missing
path error anywhere else. Loud is the goal: a standalone checkout
must not appear to work by accident.

## What a standalone release still needs

First, Amaretto needs to publish the wire crate, under a name that
does not collide with crates.io's `proto` (for example
`amaretto-proto`), or give its checkout a git remote so a revision
can be pinned. Second, this workspace entry changes to that registry
or git dependency, and `Cargo.lock` is regenerated and committed.
Until then, a clone of OpenClient alone does not build the Amaretto
crates, and no amount of local path spelling changes that honestly.
