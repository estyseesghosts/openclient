#!/usr/bin/env python3
"""Compare two pinned OpenAPI snapshots and emit a deterministic JSON delta."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

IGNORED_SCHEMA_KEYS = {
    "description",
    "title",
    "examples",
    "example",
    "x-effect-stream",
}


def load(path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """Load a snapshot and return the document plus its provenance record."""
    data = path.read_bytes()
    document = json.loads(data.decode("utf-8"))
    provenance = {
        "path": str(path),
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
        "openapi": document.get("openapi"),
        "info": document.get("info", {}),
        "operation_count": operation_index(document).__len__(),
        "schema_count": len(document.get("components", {}).get("schemas", {})),
    }
    return document, provenance


def operation_index(document: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Index operations by stable operation ID."""
    result: dict[str, dict[str, Any]] = {}
    for url, methods in document.get("paths", {}).items():
        if not isinstance(methods, dict):
            continue
        for method, entry in methods.items():
            if isinstance(entry, dict) and "operationId" in entry:
                result[entry["operationId"]] = {
                    "method": method.upper(),
                    "path": url,
                    "entry": entry,
                }
    return result


def schema_signature(
    node: Any,
    document: dict[str, Any],
    stack: frozenset[str] = frozenset(),
) -> Any:
    """Produce a documentation-free, cycle-safe canonical form of a schema."""
    if isinstance(node, list):
        return [schema_signature(item, document, stack) for item in node]
    if not isinstance(node, dict):
        return node
    if "$ref" in node:
        name = str(node["$ref"]).rsplit("/", 1)[-1]
        if name in stack:
            return {"ref-cycle": name}
        target = document.get("components", {}).get("schemas", {}).get(name, {})
        return {"$ref": name, "schema": schema_signature(target, document, stack | {name})}
    result: dict[str, Any] = {}
    for key in sorted(node):
        if key in IGNORED_SCHEMA_KEYS:
            continue
        result[key] = schema_signature(node[key], document, stack)
    return result


def referenced_schemas(node: Any, found: set[str]) -> None:
    """Collect all transitively referenced component schema names."""
    if isinstance(node, list):
        for item in node:
            referenced_schemas(item, found)
        return
    if not isinstance(node, dict):
        return
    reference = node.get("$ref")
    if isinstance(reference, str) and reference.startswith("#/components/schemas/"):
        name = reference.rsplit("/", 1)[-1]
        if name not in found:
            found.add(name)
    for value in node.values():
        referenced_schemas(value, found)


def normalize_operation(record: dict[str, Any], document: dict[str, Any]) -> dict[str, Any]:
    """Project an operation onto the contract fields this tool compares."""
    entry = record["entry"]
    parameters = {}
    for parameter in entry.get("parameters", []):
        if not isinstance(parameter, dict):
            continue
        key = f"{parameter.get('in', '?')}:{parameter.get('name', '?')}"
        parameters[key] = {
            "required": parameter.get("required", False),
            "schema": schema_signature(parameter.get("schema", {}), document),
        }
    request_body = entry.get("requestBody", {})
    request = {
        "required": request_body.get("required", False),
        "content": {
            media: schema_signature(body.get("schema", {}), document)
            for media, body in request_body.get("content", {}).items()
        },
    }
    responses = {}
    for status, response in entry.get("responses", {}).items():
        responses[str(status)] = {
            "headers": {
                name: schema_signature(header.get("schema", {}), document)
                for name, header in response.get("headers", {}).items()
            },
            "content": {
                media: schema_signature(body.get("schema", {}), document)
                for media, body in response.get("content", {}).items()
            },
        }
    return {
        "method": record["method"],
        "path": record["path"],
        "parameters": parameters,
        "requestBody": request,
        "responses": responses,
    }


def event_union(document: dict[str, Any]) -> list[str]:
    """Return the SSE event schema names in declaration order."""
    event = document.get("components", {}).get("schemas", {}).get("V2Event", {})
    names: list[str] = []
    for member in event.get("anyOf", []):
        reference = member.get("$ref", "") if isinstance(member, dict) else ""
        if reference.startswith("#/components/schemas/"):
            names.append(reference.rsplit("/", 1)[-1])
    return names


def discriminant(document: dict[str, Any], name: str) -> Any:
    """Extract the literal event discriminant of one event schema."""
    schema = document.get("components", {}).get("schemas", {}).get(name, {})
    for key in ("type", "_tag", "event", "kind"):
        property_schema = schema.get("properties", {}).get(key, {})
        if "const" in property_schema:
            return {key: property_schema["const"]}
        if "enum" in property_schema:
            return {key: property_schema["enum"]}
    return schema_signature(schema, document, frozenset({name}))


def compare(old_document: dict[str, Any], new_document: dict[str, Any]) -> dict[str, Any]:
    old_operations = operation_index(old_document)
    new_operations = operation_index(new_document)
    old_schemas = old_document.get("components", {}).get("schemas", {})
    new_schemas = new_document.get("components", {}).get("schemas", {})

    old_names = set(old_operations)
    new_names = set(new_operations)
    added = sorted(new_names - old_names)
    removed = sorted(old_names - new_names)

    changed_operations = []
    reachable_from_operations: set[str] = set()
    for name in sorted(old_names & new_names):
        old_record = old_operations[name]
        new_record = new_operations[name]
        normalized_old = normalize_operation(old_record, old_document)
        normalized_new = normalize_operation(new_record, new_document)
        reachable_from_operations.update(reachable_schemas(normalized_new, new_schemas))
        if normalized_old == normalized_new:
            continue
        fields = {
            field: {"old": normalized_old[field], "new": normalized_new[field]}
            for field in ("method", "path", "parameters", "requestBody", "responses")
            if normalized_old[field] != normalized_new[field]
        }
        changed_operations.append({"operationId": name, "fields": fields})

    old_signatures = {name: schema_signature(schema, old_document) for name, schema in old_schemas.items()}
    new_signatures = {name: schema_signature(schema, new_document) for name, schema in new_schemas.items()}
    old_schema_names = set(old_signatures)
    new_schema_names = set(new_signatures)
    changed_schemas = sorted(
        name
        for name in old_schema_names & new_schema_names
        if old_signatures[name] != new_signatures[name]
    )
    reachable_changed_schemas = sorted(set(changed_schemas) & reachable_from_operations)

    old_events = event_union(old_document)
    new_events = event_union(new_document)
    changed_event_payloads = sorted(
        name
        for name in set(old_events) & set(new_events)
        if old_signatures.get(name) != new_signatures.get(name)
    )
    changed_discriminants = []
    for name in sorted(set(old_events) & set(new_events)):
        old_value = discriminant(old_document, name)
        new_value = discriminant(new_document, name)
        if old_value != new_value:
            changed_discriminants.append({"event": name, "old": old_value, "new": new_value})

    return {
        "summary": {
            "operations_added": len(added),
            "operations_removed": len(removed),
            "operations_changed": len(changed_operations),
            "schemas_added": len(new_schema_names - old_schema_names),
            "schemas_removed": len(old_schema_names - new_schema_names),
            "schemas_changed": len(changed_schemas),
            "changed_schemas_reachable_from_operations": len(reachable_changed_schemas),
            "events_added": len(set(new_events) - set(old_events)),
            "events_removed": len(set(old_events) - set(new_events)),
            "events_payload_changed": len(changed_event_payloads),
            "events_discriminant_changed": len(changed_discriminants),
        },
        "operations": {
            "added": [
                {
                    "operationId": name,
                    "method": new_operations[name]["method"],
                    "path": new_operations[name]["path"],
                }
                for name in added
            ],
            "removed": [
                {
                    "operationId": name,
                    "method": old_operations[name]["method"],
                    "path": old_operations[name]["path"],
                }
                for name in removed
            ],
            "changed": changed_operations,
        },
        "schemas": {
            "added": sorted(new_schema_names - old_schema_names),
            "removed": sorted(old_schema_names - new_schema_names),
            "changed": changed_schemas,
            "changed_reachable_from_operations": reachable_changed_schemas,
        },
        "events": {
            "added": sorted(set(new_events) - set(old_events)),
            "removed": sorted(set(old_events) - set(new_events)),
            "payload_changed": changed_event_payloads,
            "discriminant_changed": changed_discriminants,
        },
    }


def reachable_schemas(normalized: Any, schemas: dict[str, Any]) -> set[str]:
    """Resolve refs in a normalized operation across the new schema set."""
    found: set[str] = set()
    queue = [normalized]
    while queue:
        node = queue.pop()
        if isinstance(node, list):
            queue.extend(node)
        elif isinstance(node, dict):
            name = node.get("$ref")
            if isinstance(name, str) and name in schemas and name not in found:
                found.add(name)
                queue.append(schemas[name])
            queue.extend(value for value in node.values() if isinstance(value, (dict, list)))
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old", required=True, type=Path, help="old OpenAPI snapshot")
    parser.add_argument("--new", required=True, type=Path, help="new OpenAPI snapshot")
    parser.add_argument("--out", required=True, type=Path, help="output JSON report")
    args = parser.parse_args()

    old_document, old_provenance = load(args.old)
    new_document, new_provenance = load(args.new)
    report = {
        "tool": "core/tools/openapi-delta/delta.py",
        "comparison": "v2.3.0 to v2.4.3 pinned OpenAPI snapshots",
        "old": old_provenance,
        "new": new_provenance,
        **compare(old_document, new_document),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(
        f"wrote {args.out}: {report['summary']['operations_added']} added, "
        f"{report['summary']['operations_changed']} changed operations"
    )


if __name__ == "__main__":
    main()
