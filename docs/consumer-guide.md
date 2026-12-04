# Consume OpenClient from another repository

OpenClient is split into focused crates. Consumers should depend only on the
crates they use and pin every OpenClient dependency to the same reviewed commit.
Do not use a floating branch or mix Git and local-path copies of the same crate.

After OpenClient has been published and its selected commit has passed the
standalone verification and public-content review, add dependencies like:

```toml
[dependencies]
client-core = {
    git = "https://github.com/estyseesghosts/openclient",
    rev = "<full reviewed commit SHA>"
}
identity = {
    git = "https://github.com/estyseesghosts/openclient",
    rev = "<full reviewed commit SHA>"
}
runtime = {
    git = "https://github.com/estyseesghosts/openclient",
    rev = "<full reviewed commit SHA>"
}
```

Replace the placeholder with the same immutable full SHA in every declaration.
The consumer's committed `Cargo.lock` must resolve those packages from that
single repository revision. Do not publish a consumer that still depends on a
neighboring checkout.

For a shared feature change:

1. Change and test the relevant OpenClient crate here.
2. Review and commit the OpenClient change.
3. Update every consumer's OpenClient revision and lockfile.
4. Run each consumer's required verification independently.
5. Verify clean clones without adjacent repositories or local Cargo overrides.

Before Git pins are available, sibling path dependencies may be used in
temporary development checkouts only. Such checkouts are not independently
buildable and must not be presented as release-ready.
