# OpenAPI snapshot delta tool

`delta.py` compares two OpenAPI 3.1 snapshots and writes a machine-readable JSON
report. It is a verification aid for the pinned-wire-contract pass; it does not
change any application code or depend on a generated SDK.

Usage (from the repository root):

```sh
python core/tools/openapi-delta/delta.py \
  --old core/fixtures/opencode-v2/openapi-v2.3.0.json \
  --new core/fixtures/opencode-v2/openapi.json \
  --out core/fixtures/opencode-v2/schema-delta-v2.3.0-to-v2.4.3.json
```

The report compares operation IDs, HTTP method/path, header/query/path
parameters (including requiredness and schema type), request-body requiredness
and content schemas, response status codes/envelopes/schemas, the transitive set
of referenced component schemas, and the SSE event union names and
discriminants. Documentation-only fields (`description`, `title`, `examples`)
are excluded so that a reworded comment is not reported as a contract change.

Python 3.10 or newer is required; no third-party packages are used.
