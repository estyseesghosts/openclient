# Extraction record

This standalone snapshot was extracted from the Sandcat monorepo at commit
`043d21c6098eb9e86dc8df9101bf07f6c00b6ced`. That commit is the repair branch
tip containing the reviewed split plan and verification notes; its first
parent is `0404be94ec8af184538e0524b3a632d23a2ffb26`. The planned baseline
`7a93421cb69c8a71516929579c3b9ae72515793b` is the merge of that repair branch
into `master`, and its tree is the architectural baseline for this extraction.

The initial local repositories are audited snapshots, not filtered histories.
The monorepo bundle and backup ref remain the recovery source. History filtering
was not used because `git-filter-repo` was unavailable and public history needs
a separate content review.

The workspace version is set to `0.2.2` at the user's request. No public
publication or tag is implied by this local version change.
