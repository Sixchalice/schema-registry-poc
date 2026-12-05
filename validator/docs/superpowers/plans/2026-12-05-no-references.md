# Validator Without References Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove schema-reference support from the validator so that every schema must be self-contained, and keep every other rule (syntax, naming, C1 to C3, stage E with E6) as it is.

**Architecture:** First the request, the pipeline and the registry client lose references: `ReferenceInput`, A5, stage D, `references.py`, the reference parameters of the client and the reference part of E6. The analysers get the signature `analyse(schema_text, config)`. Then each analyser drops its reference code and gains one "no references" error. Last, `FormatAnalysis` loses `external_refs`, and the integration suite, the probes and the docs follow.

**Tech Stack:** Python 3.11, fastavro 1.13.1, jsonschema 4.26.0 / referencing 0.37.0, grpcio-tools 1.85.1, requests 2.34.2, pytest. Integration: Docker (Kafka plus Schema Registry 7.9.0), Maven for the Java probes.

**Spec:** `docs/superpowers/specs/2026-12-05-no-references-design.md`. The rule texts that stay are in `README.md` ("The checks").

## Global Constraints

- Branch `feature/schema-validator-no-refs`; never commit to `feature/schema-validator` or `main`.
- Commit only files under `validator/`. The working tree has unrelated uncommitted changes in the parent repo (`../jwt-poc`, `../sr-k8s`, …), so never `git add -A` or `git add ..`.
- Pinned dependency versions in `pyproject.toml` do not change.
- `validate(request, sr, config)` keeps its signature and still never raises.
- Every message stays an instruction to the user: what is wrong and what to change. New and changed texts are given verbatim below; use them exactly.
- A rule that does not involve references keeps its behaviour and its tests. Only reference-only tests are deleted.
- Owner's rule of 2026-11-18: a Java/Python divergence is not a defect. Don't add parity work.
- Unit test command: `.venv/bin/python -m pytest -q`. Baseline on this branch: 1040 passed.

## Review Focus

1. **The platform still passes `references=`** to `ValidationRequest`: it must fail loudly (`TypeError` at construction), not be silently ignored. Test in Task 1.
2. **`max_reference_depth` still set** by the platform in the constructor: `ValidationError` at construction (the class forbids extras). Test in Task 1.
3. **A misspelled Avro primitive** (`"strng"`) is now reported by the new undefined-type message (as `com.acme.strng`), not as an internal error or a registry message. Test in Task 2.
4. **A JSON `$ref` to the schema's own `$id` with no fragment** (`"$ref": "https://acme.example/o.json"`) is internal and passes. Only a different document is external. Test in Task 3.
5. **A Protobuf import that compiles but is not in a narrowed `builtin_proto_imports`** (for example `google/type/money.proto` with that path removed from the setting) is refused, and so is `import public` of a non-built-in file. Tests in Task 4.

---

### Task 1: Request, pipeline and registry client without references

**Files:**
- Delete: `schema_validator/references.py`, `tests/test_references.py`
- Modify: `schema_validator/models.py`, `schema_validator/__init__.py`, `schema_validator/rules.py`, `schema_validator/validator.py`, `schema_validator/sr_client.py`, `schema_validator/messages.py`, `schema_validator/formats/__init__.py`, `schema_validator/formats/avro.py`, `schema_validator/formats/json_schema.py`, `schema_validator/formats/protobuf.py` (signature only)
- Modify tests: `tests/fake_sr.py`, `tests/test_rules.py`, `tests/test_validate.py`, `tests/test_config.py`, `tests/test_sr_client.py`, `tests/test_fake_sr.py`, `tests/test_avro.py`, `tests/test_json_schema.py`, `tests/test_protobuf.py` (the `run` helpers)

**Interfaces:**
- Produces:
  - `ValidationRequest(name, schema_type, schema, compatibility, previous_name, existing_names)`, in that field order.
  - `InputCheck(errors: list[str], fatal: bool)`.
  - `ANALYSERS: dict[str, Callable[[str, ValidatorConfig], FormatAnalysis]]`; each `formats.<fmt>.analyse(schema_text: str, config: ValidatorConfig) -> FormatAnalysis`.
  - `SchemaRegistryClient` protocol: `get_latest`, `get_compatibility_level`, `get_mode`, `check_compatibility(subject, schema, schema_type) -> CompatibilityVerdict`, `registered_version(subject, schema, schema_type) -> int | None`.
  - `SchemaVersion(subject, version, schema_type, schema)`.
  - `FakeSchemaRegistry.add(subject, schema, schema_type="AVRO") -> int`. Its call records are `("check_compatibility", subject, schema, schema_type)` and `("registered_version", subject, schema, schema_type)`.

- [ ] **Step 1: Write the failing tests**

In `tests/test_validate.py`, remove `"references": []` from `req`, remove `ReferenceInput`/`SrReference` imports, `ADDRESS_REF`, `address_row`, `PINNED_ADDRESS`, `D1_ADDRESS`, `D5_ADDRESS`, and delete every test that builds reference rows or asserts a D-stage, A5 or pinned message. Then add:

```python
def test_request_has_no_references_field() -> None:
    with pytest.raises(TypeError):
        ValidationRequest(name="com.acme.Address", schema_type="AVRO", schema="{}", compatibility="BACKWARD",
                          references=[], previous_name=None, existing_names=[])


def test_registry_calls_carry_no_references() -> None:
    sr = FakeSchemaRegistry()
    v = sr.add("com.acme.Address", load("AVRO", "address"))
    result = validate(req("AVRO", "address", "com.acme.Address", previous_name="com.acme.Address"), sr, cfg)
    assert result == ValidationResult(True, "Warning", messages.SCHEMA_UNCHANGED.format(n=v, name="com.acme.Address"))
    assert ("registered_version", "com.acme.Address", load("AVRO", "address"), "AVRO") in sr.calls
    assert compat_calls(sr) == [("check_compatibility", "com.acme.Address", load("AVRO", "address"), "AVRO")]


def test_level_and_schema_change_together_still_an_error() -> None:
    sr = FakeSchemaRegistry()
    sr.add("com.acme.Address", load("AVRO", "address"))
    sr.levels["com.acme.Address"] = "NONE"
    changed = load("AVRO", "address").replace('"city"', '"town"')
    result = validate(req("AVRO", None, "com.acme.Address", schema=changed, compatibility="FULL",
                          previous_name="com.acme.Address"), sr, cfg)
    assert result.message == messages.LEVEL_AND_SCHEMA_CHANGED.format(sr_level="NONE", compatibility="FULL")
    assert compat_calls(sr) == []
```

In `tests/test_config.py`: delete the `max_reference_depth` asserts and its invalid-value case, and add:

```python
def test_max_reference_depth_is_gone() -> None:
    with pytest.raises(ValidationError):
        ValidatorConfig(max_reference_depth=5)
```

In `tests/test_rules.py`: delete the A5 tests (`test_missing_version_is_required` through `test_unsupported_format_still_reports_references`, lines 67-192) and drop `references_ok` from the remaining assertions. Make `test_collects_all_non_fatal` expect only A3 and A4.

In `tests/test_sr_client.py` and `tests/test_fake_sr.py`: delete the `get_version`, `SrReference` and request-`references` cases. The remaining `check_compatibility`/`registered_version` calls drop their last argument, and add:

```python
def test_schema_request_has_no_references_key() -> None:
    assert _schema_request("{}", "AVRO") == {"schema": "{}", "schemaType": "AVRO"}
```

In `tests/test_avro.py`, `tests/test_json_schema.py` and `tests/test_protobuf.py`: change only the `run` helpers to `analyse(text, ValidatorConfig())` and delete the test cases that pass a non-empty `referenced`. Analyser behaviour changes come in Tasks 2 to 4.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `.venv/bin/python -m pytest -q`
Expected: FAIL (collection errors or `TypeError` from the old signatures; `test_request_has_no_references_field` fails).

- [ ] **Step 3: Implement**

- `models.py`: delete `ReferenceInput`, `ValidationRequest.references`, `ValidatorConfig.max_reference_depth` and `proto_import_path`.
- `__init__.py`: stop exporting `ReferenceInput`.
- `rules.py`: delete A5 (`_effective_ref_string`, `_reference_errors`) and `InputCheck.references_ok`. `check_name` is unchanged.
- `formats/*`: change `analyse(schema_text, referenced, config)` to `analyse(schema_text, config)`. Inside, use an empty dict where `referenced` was read, for now. Update the `ANALYSERS` type.
- `validator.py` `_validate`:
  - Run stage A (return if fatal), then `analysis = ANALYSERS[schema_type](request.schema, config)`, then `check_name`.
  - `errors = a + b + c`; if there are errors, return them.
  - If `analysis.expected_name is None`, return `INTERNAL_ERROR` with `err=f"the {schema_type} analyser gave no name and no error"`.
  - Stage E is unchanged except for three things. `registered_version(name, schema, schema_type)` and `check_compatibility(name, schema, schema_type)` take no references. E6 becomes: when the level differs, set `level_warning`, and if `latest is not None and found is None` return `LEVEL_AND_SCHEMA_CHANGED`. Warnings are `analysis.warnings`, then the level or unchanged warning.
  - Delete every stage D import and the `LEVEL_REFERENCE_ORDER` branch.
- `sr_client.py`:
  - Delete `SrReference`, `SchemaVersion.references` and `get_version` (from the protocol and the HTTP client).
  - Change the signature to `_schema_request(schema, schema_type)`.
  - `_parse_version` stops reading `references`.
- `messages.py`:
  - Delete `REFERENCE_DUPLICATE`, `AVRO_REF_STRING`, `SELF_REFERENCE`, every `REF_*`, `PINNED_WARNING`, `PINNED_WARNING_NEWER` and `LEVEL_REFERENCE_ORDER`.
  - Set `LEVEL_AND_SCHEMA_CHANGED` to exactly: `"The compatibility level and the schema cannot change in the same save. Schema Registry checks a new version under the level in force when it is registered (now '{sr_level}'). Save the new level '{compatibility}' with the schema unchanged first, then change the schema."`
- `tests/fake_sr.py`: match the Interfaces block above.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `.venv/bin/python -m pytest -q`
Expected: all pass. Also `grep -rn "ReferenceInput\|SrReference\|get_version\|references_ok\|max_reference_depth" schema_validator tests` prints nothing.

- [ ] **Step 5: Commit**

```bash
git add schema_validator tests
git commit -m "validator: no reference input, no stage D; registry calls carry no references"
```

---

### Task 2: Avro: an outside type is an error, and the top level must be a record

**Files:**
- Modify: `schema_validator/formats/avro.py`, `schema_validator/messages.py`
- Test: `tests/test_avro.py`; delete `tests/schemas/avro/customer.avsc` and `tests/schemas/avro/order.avsc` if nothing else uses them after Task 1

**Interfaces:**
- Consumes: `analyse(schema_text, config)` from Task 1.
- Produces: `messages.AVRO_UNDEFINED_TYPE` and `messages.AVRO_NOT_A_RECORD`. `AVRO_NESTED_IN_REFERENCE` and `AVRO_NOT_A_MESSAGE` are removed.

- [ ] **Step 1: Write the failing tests**

```python
def test_type_from_another_schema_is_an_error() -> None:
    result = run(rec("Customer", [field("address", "com.acme.Address")], namespace="com.acme"))
    assert result.errors == [messages.AVRO_UNDEFINED_TYPE.format(name="com.acme.Address")]
    assert result.expected_name == "com.acme.Customer"


def test_undefined_types_are_listed_sorted() -> None:
    result = run(rec("Order", [field("b", "com.x.B"), field("a", "com.x.A")], namespace="com.acme"))
    assert result.errors == [messages.AVRO_UNDEFINED_TYPE.format(name=n) for n in ("com.x.A", "com.x.B")]


def test_misspelled_primitive_is_an_undefined_type() -> None:
    result = run(rec("Order", [field("id", "strng")], namespace="com.acme"))
    assert result.errors == [messages.AVRO_UNDEFINED_TYPE.format(name="com.acme.strng")]


def test_wrapped_undefined_name_is_reported_once() -> None:
    result = run(rec("Order", [field("a", {"type": "com.x.A"})], namespace="com.acme"))
    assert result.errors == [messages.AVRO_UNDEFINED_TYPE.format(name="com.x.A")]


@pytest.mark.parametrize("kind, extra", [("enum", {"symbols": ["A"]}), ("fixed", {"size": 4})])
def test_top_level_enum_or_fixed_is_an_error(kind: str, extra: dict[str, Any]) -> None:
    result = run({"type": kind, "name": "Color", "namespace": "com.acme", **extra})
    assert result.errors == [messages.AVRO_NOT_A_RECORD.format(kind=kind)]
    assert result.expected_name == "com.acme.Color"
    assert result.warnings == []
```

Delete the tests for `AVRO_NESTED_IN_REFERENCE`, for the old top-level enum/fixed warning, and for "type is not defined by the reference selected for it".

- [ ] **Step 2: Run the tests to verify they fail**

Run: `.venv/bin/python -m pytest tests/test_avro.py -q`
Expected: FAIL (`AttributeError: module 'schema_validator.messages' has no attribute 'AVRO_UNDEFINED_TYPE'`).

- [ ] **Step 3: Implement in `formats/avro.py` and `messages.py`**

- Add the messages, exactly:
  - `AVRO_UNDEFINED_TYPE = "Type '{name}' is not defined in this schema. A schema cannot use a type from another Schema: define it in this schema, before its first use."`
  - `AVRO_NOT_A_RECORD = "This Schema is an Avro {kind}. Under RecordNameStrategy a message must be a record, and a Schema cannot be used from another one. Make the top level a record."`
- Delete `AVRO_NESTED_IN_REFERENCE` and `AVRO_NOT_A_MESSAGE`.
- In `analyse`:
  - Right after step 2, a top level that isn't `"record"` appends `AVRO_NOT_A_RECORD` (always, not only when there are no other errors). Name derivation still runs.
  - After step 6, append one `AVRO_UNDEFINED_TYPE` per name in `sorted(used - defined)`.
  - Avro returns no warnings.
- Delete `_reference_names` and `_external_refs`. `_parse_error(schema, defined, unresolved, explained)` and `_unknown_type_error(e, defined, unresolved, explained)` lose `referenced`. In `_unknown_type_error`, a name in `unresolved` returns `None`, because the new error already reports it. The wrapped-name message stays for a defined name only.
- Until Task 4, return `external_refs=set()`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `.venv/bin/python -m pytest -q`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add schema_validator tests
git commit -m "validator: an Avro type from another Schema is an error; the top level must be a record"
```

---

### Task 3: JSON: a `$ref` outside the schema is an error

**Files:**
- Modify: `schema_validator/formats/json_schema.py`, `schema_validator/messages.py`
- Test: `tests/test_json_schema.py`; delete `tests/schemas/json/customer.json` and `order.json` if unused

**Interfaces:**
- Consumes: `analyse(schema_text, config)` from Task 1.
- Produces: `messages.JSON_REF_EXTERNAL`; `JSON_NESTED_ID` reworded.

- [ ] **Step 1: Write the failing tests**

```python
BASE = {"$schema": D7, "title": "com.acme.Order", "type": "object"}


def test_external_ref_is_an_error() -> None:
    result = run({**BASE, "properties": {"a": {"$ref": "address.json#/properties/city"}, "b": {"$ref": "other.json"}}})
    assert result.errors == [messages.JSON_REF_EXTERNAL.format(paths="'/properties/a/$ref', '/properties/b/$ref'")]


def test_ref_resolved_against_root_id_to_another_document_is_external() -> None:
    result = run({**BASE, "$id": "https://acme.example/o.json", "properties": {"a": {"$ref": "address.json"}}})
    assert result.errors == [messages.JSON_REF_EXTERNAL.format(paths="'/properties/a/$ref'")]


def test_ref_to_own_id_without_fragment_is_internal() -> None:
    result = run({**BASE, "$id": "https://acme.example/o.json",
                  "properties": {"a": {"$ref": "https://acme.example/o.json"}}})
    assert result.errors == []


def test_external_ref_inside_unknown_keyword_is_an_error() -> None:
    result = run({**BASE, "x-doc": {"$ref": "elsewhere.json"}})
    assert result.errors == [messages.JSON_REF_EXTERNAL.format(paths="'/x-doc/$ref'")]


def test_nested_id_message_has_no_reference_advice() -> None:
    result = run({**BASE, "properties": {"a": {"$id": "a.json", "type": "string"}}})
    assert messages.JSON_NESTED_ID.format(kw="$id", paths="'/properties/a'") in result.errors
    assert "referenced" not in messages.JSON_NESTED_ID
```

Delete the tests of a fragment inside a referenced schema (step 11, external branch).

- [ ] **Step 2: Run the tests to verify they fail**

Run: `.venv/bin/python -m pytest tests/test_json_schema.py -q`
Expected: FAIL (`AttributeError: ... 'JSON_REF_EXTERNAL'`).

- [ ] **Step 3: Implement in `formats/json_schema.py` and `messages.py`**

- Add the message, exactly: `JSON_REF_EXTERNAL = 'A "$ref" points outside this schema at {paths}. A schema cannot use another Schema: copy the definition into this schema, for example under "definitions", and point to it with "#/definitions/...".'`
- Set `JSON_NESTED_ID` to exactly: `'Only the top level of a JSON schema may have "{kw}". Remove it from {paths}.'`
- In the target loop, a `target` not in `("", base)` adds its pointer to an `external` list. Delete `_reference_resolver` and the `documents` cache.
- After the loop, append the errors in this order: `JSON_REF_EXTERNAL` (from `_paths(external)`), then the existing self-URL, not-found and clients-differ errors.
- The `format` warning still requires no errors.
- Until Task 4, return `external_refs=set()` on the paths that returned `refs`. Keep `None` on the early returns.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `.venv/bin/python -m pytest -q`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add schema_validator tests
git commit -m "validator: a JSON \$ref outside the schema is an error"
```

---

### Task 4: Protobuf: only built-in imports; `FormatAnalysis` drops `external_refs`

**Files:**
- Modify: `schema_validator/formats/protobuf.py`, `schema_validator/messages.py`, `schema_validator/models.py` (`FormatAnalysis`), `schema_validator/formats/avro.py`, `schema_validator/formats/json_schema.py` (return statements), `schema_validator/validator.py` (only if it still reads `external_refs`)
- Test: `tests/test_protobuf.py`, `tests/test_avro.py`, `tests/test_json_schema.py`, `tests/test_validate.py` (the `FormatAnalysis(...)` literals); delete `tests/schemas/proto/customer.proto` and `order.proto` if unused

**Interfaces:**
- Produces: `FormatAnalysis(expected_name: str | None, errors: list[str], warnings: list[str] = [])`; `messages.PROTO_IMPORT_NOT_ALLOWED`. `PROTO_IMPORT_PATH` is removed and `PROTO_MESSAGE_COUNT` is reworded.

- [ ] **Step 1: Write the failing tests**

```python
def import_error(path: str) -> str:
    return messages.PROTO_IMPORT_NOT_ALLOWED.format(x=path)


def test_import_of_another_schema_is_an_error() -> None:
    result = run(P + 'import "com/acme/Address.proto";\nmessage Customer { com.acme.Address a = 1; }')
    assert result == FormatAnalysis(None, [import_error("com/acme/Address.proto")])


def test_import_public_of_another_schema_is_an_error() -> None:
    result = run(P + 'import public "com/acme/Address.proto";\nmessage Customer { string id = 1; }')
    assert result.errors == [import_error("com/acme/Address.proto")]


def test_builtin_import_passes() -> None:
    result = run(P + 'import "google/protobuf/timestamp.proto";\nmessage Order { google.protobuf.Timestamp t = 1; }')
    assert result == FormatAnalysis("com.acme.Order", [])


def test_import_outside_a_narrowed_builtin_set_is_an_error() -> None:
    config = ValidatorConfig(builtin_proto_imports=DEFAULT_BUILTIN_PROTO_IMPORTS - {"google/type/money.proto"})
    result = analyse(P + 'import "google/type/money.proto";\nmessage Order { google.type.Money m = 1; }', config)
    assert result.errors == [import_error("google/type/money.proto")]
    assert result.expected_name == "com.acme.Order"


def test_message_count_has_no_reference_advice() -> None:
    assert run(P + "message A {}\nmessage B {}").errors == [messages.PROTO_MESSAGE_COUNT.format(n=2)]
    assert "own Schema" not in messages.PROTO_MESSAGE_COUNT
```

Change `message_count` in the test file to the new text. Delete the tests of `PROTO_IMPORT_PATH`, of writing referenced files, and of the old "missing import is left to stage D4" behaviour. In every test file, change `FormatAnalysis(name, refs, errors[, warnings])` literals to `FormatAnalysis(name, errors[, warnings])`.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `.venv/bin/python -m pytest -q`
Expected: FAIL (`AttributeError: ... 'PROTO_IMPORT_NOT_ALLOWED'`, and `FormatAnalysis` argument errors).

- [ ] **Step 3: Implement**

- `messages.py`:
  - Add, exactly: `PROTO_IMPORT_NOT_ALLOWED = "Your schema imports '{x}'. A schema cannot import another Schema; only the built-in google/protobuf, google/type and confluent files can be imported. Define the message in this schema."`
  - Set `PROTO_MESSAGE_COUNT` to exactly: `"A Protobuf schema must define exactly one top-level message (found {n}). Nest the others inside it."`
  - Delete `PROTO_IMPORT_PATH`.
- `protobuf.analyse(schema_text, config)`:
  - Write only `__main__.proto`, and delete `_is_safe_path`.
  - When protoc succeeds: compute the name and the group errors as now, then append one `PROTO_IMPORT_NOT_ALLOWED` per path in `sorted(set(main.dependency) - config.builtin_proto_imports)`.
  - In `_failure(schema_text, completed, tmp, config)`: let `disallowed = _imports(schema_text) - config.builtin_proto_imports`. If `missing` is non-empty and `missing <= disallowed`, return `FormatAnalysis(None, [one PROTO_IMPORT_NOT_ALLOWED per sorted(disallowed)])`. Otherwise keep the current protoc-error handling.
- `models.FormatAnalysis`: delete `external_refs`. Update every constructor call in the three analysers. In `validator.py`, delete any remaining read of `external_refs`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `.venv/bin/python -m pytest -q`
Expected: all pass. Also `grep -rn "external_refs\|referenced" schema_validator` prints nothing.

- [ ] **Step 5: Commit**

```bash
git add schema_validator tests
git commit -m "validator: only built-in Protobuf imports; FormatAnalysis has no external_refs"
```

---

### Task 5: Integration suite, differential run and Java probes

**Files:**
- Modify: `integration/tests/test_validate_real_sr.py`, `integration/tests/test_python_clients.py`, `integration/tests/test_secured_sr.py`, `integration/tests/test_sr_behaviour.py`, `integration/tests/conftest.py`, `integration/differential.py`
- Delete: `integration/java/src/main/java/probe/Enums.java`, `Nested.java`, `Pinned.java`, `ProtoRefs.java`. Keep `Main.java` and `Defaults.java`.

**Interfaces:**
- Consumes: the API from Tasks 1 to 4.

- [ ] **Step 1: Remove the reference cases and add one end-to-end test per new rule**

- Delete every integration test that builds reference rows, registers a referenced subject, or checks a D-stage, A5 or pinned message. This includes the reference tests listed by `grep -n "^def test" integration/tests/*.py | grep -i "ref\|pin\|nested\|import\|version"`, and the ones in `test_secured_sr.py` that exist only for reference lookups (`test_403_on_a_reference_lookup_is_e4`, `test_validator_user_with_a_reference`, `test_validator_user_with_a_transitive_reference`, and the `get_version` permission cases).
- Keep the registry-behaviour tests that pin facts the remaining rules rely on: `test_builtin_imports`, `test_non_builtin_imports_rejected`, `test_registering_an_older_versions_text_reuses_its_id` and `test_json_internal_refs`.
- In `conftest.py`, drop the `references` parameter of `register` if no remaining test uses it.
- In `test_validate_real_sr.py`, add:

```python
@pytest.mark.parametrize("schema_type, text, message", [
    ("AVRO", '{"type":"record","name":"C","namespace":"NS","fields":[{"name":"a","type":"NS.Address"}]}',
     messages.AVRO_UNDEFINED_TYPE.format(name="NS.Address")),
    ("JSON", '{"$schema":"http://json-schema.org/draft-07/schema#","title":"NS.C","type":"object",'
             '"properties":{"a":{"$ref":"address.json"}}}',
     messages.JSON_REF_EXTERNAL.format(paths="'/properties/a/$ref'")),
    ("PROTOBUF", 'syntax = "proto3";\npackage NS;\nimport "NS/Address.proto";\nmessage C { string a = 1; }',
     messages.PROTO_IMPORT_NOT_ALLOWED.format(x="NS/Address.proto")),
])
def test_outside_schema_is_refused_before_the_registry(sr_url: str, ns: str, schema_type: str, text: str, message: str) -> None:
    ...  # replace NS with ns (dots to slashes in the proto path), validate with the real client, and assert
         # valid is False, message is in the result, and the subject NS.C was not registered
```

  Use the module's existing fixtures and helper names for the client and namespace.
- `differential.py`: drop the seeds that use `Address` and the setup that registers it. `build_case` returns only the text, and `register` sends no `references`.

- [ ] **Step 2: Byte-compile the Python and build the Java probes**

Run: `.venv/bin/python -m compileall -q integration && grep -rn "ReferenceInput\|references=" integration`
Expected: no compile errors, and the grep prints nothing.

- [ ] **Step 3: Run the integration suite (Docker; heavy)**

Before running it, tell the owner what it starts: the existing `validator-it` stack (Kafka plus two Schema Registry 7.9.0 containers, about 2 to 3 GB RAM; images already pulled if earlier runs left them). Then:

```bash
docker compose -p validator-it -f integration/docker-compose.yml up -d
.venv/bin/python -m pytest integration/tests -m integration -q
.venv/bin/python integration/differential.py --cases 300 --seed 2 --out /tmp/differential.tsv
```

Run the Java probes with the README's Maven command, without `Enums`, `Nested`, `Pinned` and `ProtoRefs`.
Expected: the integration suite passes, `differential.py` exits 0, and `probe.Main` and `probe.Defaults` exit 0.

- [ ] **Step 4: Commit**

```bash
git add integration
git commit -m "validator: integration suite, differential run and probes without references"
```

---

### Task 6: Docs and the verification record

**Files:**
- Modify: `README.md`, `VERIFICATION.md`, `schema-validator-plan.md` (top only)

- [ ] **Step 1: Update `README.md`**

- **Usage:** no `ReferenceInput` or `references`, and a self-contained Avro example. The `sr` protocol method list drops `get_version`.
- **Configuration:** delete the `max_reference_depth` row.
- **The request:** delete the `references` row and the whole `ReferenceInput` table.
- **The checks:**
  - **Intro paragraph:** drop "A5 failing skips stage D" and the protoc missing-import exception, and remove D4/D5 from the skip lists.
  - **Stage D and A5:** delete the A5 and D1 to D7 rows, plus the Avro "defined inside a referenced schema" and Protobuf "Invalid import path" rows.
  - **Avro:** the top-level row becomes "one record", with `AVRO_NOT_A_RECORD`. Add a row for `AVRO_UNDEFINED_TYPE`.
  - **JSON:** add a row for `JSON_REF_EXTERNAL`, and update the `JSON_NESTED_ID` text.
  - **Protobuf:** add a row for `PROTO_IMPORT_NOT_ALLOWED`, and update the `PROTO_MESSAGE_COUNT` text.
  - **E6:** drop "and its reference versions", the reference-triples sentence and the different-order message.
- **Warnings:** delete the pinned row and the Avro enum/fixed row.
- **"Protobuf import paths":** replace the section with a short "No references" section that states the three rules.
- **Known behaviours:**
  - **F10:** an external `$ref` inside an unknown keyword is now an error.
  - **F11:** delete the reference items.
- **Java probe command:** list only `probe.Main` and `probe.Defaults`.
- **New "Changes from the version with references" section:** the request has no `references` (`TypeError` if passed), `max_reference_depth` raises `ValidationError`, `FormatAnalysis` has no `external_refs`, and the client has no `get_version`.

- [ ] **Step 2: Banner in `schema-validator-plan.md` and the record in `VERIFICATION.md`**

- At the top of `schema-validator-plan.md`, add one paragraph: references were removed on 2026-12-05 (see the design doc). Sections 6 and the A5/D rows are history, and README is the current rule list.
- In `VERIFICATION.md`, add a "Without references (2026-12-05)" section. It records the unit count, the integration result, the differential result (cases, seed, disagreements) and the probes run, copied from the actual Task 5 and Step 3 output.

- [ ] **Step 3: Verify**

Run: `.venv/bin/python -m pytest -q && grep -n "ReferenceInput\|max_reference_depth\|pinned to\|get_version" README.md`
Expected: tests pass; the grep prints only lines in the "Changes from the version with references" section.

- [ ] **Step 4: Commit**

```bash
git add README.md VERIFICATION.md schema-validator-plan.md docs/superpowers
git commit -m "validator: docs and verification record without references"
```
