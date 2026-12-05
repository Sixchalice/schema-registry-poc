# Second Audit Must-Fix Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the false passes and the CPU cost the second independent audit found (`/Users/noamram/validator-audit-2/REPORT.md` F1, F3, F4, F5): an edit identical to an older version, a format change on an edit, quadratic Protobuf comment scanning with multi-MB messages, and Avro defaults that Java rejects.

**Architecture:** Stage B gains two fixes: a linear comment pattern plus a capped protoc message (Protobuf), and a default-value check run on fastavro's parsed schema (Avro, new module `formats/_avro_defaults.py`). Stage E gains two edit checks before the level rule: the format must match the latest version, and the text must not be identical to a version other than the latest. The client's `is_registered` becomes `registered_version`, which returns the version the lookup found.

**Tech Stack:** Python 3.11, pytest, coverage, fastavro 1.13.1, grpcio-tools 1.85.1. Integration: the `validator-it` stack (registry :18081, secured :18082, Kafka :19092), confluent-kafka 2.16.1, the Java probes in `integration/java` (Confluent 7.9.0, Avro 1.11.4).

**Spec:** `schema-validator-plan.md` (the validator spec), changed by the owner's decisions of 2026-11-17 on the audit report: fix F1, F3, F4 and F5. F3 note: the platform never sends a format change; the check is a guard against a platform bug, like `REF_VERSION_REQUIRED`. It costs no extra call, because F1 already reads the latest version on every edit.

## Global Constraints

- Every path is relative to `validator/`, and every command runs from `validator/`. Python is `.venv/bin/python`.
- Runtime dependencies are unchanged, and stay pinned as in `pyproject.toml`.
- Every user-facing message is a constant in `schema_validator/messages.py`, with the exact text given here. `README.md` lists every message word for word, so update README in the same commit as a message change.
- `validate` never raises. The worst failure is a false pass: when in doubt, return Error.
- Unit coverage stays at 100% line and branch: `.venv/bin/python -m coverage run --branch --source=schema_validator -m pytest tests -q && .venv/bin/python -m coverage report --fail-under=100 --show-missing`.
- Integration: `.venv/bin/python -m pytest integration/tests -m integration -q` with the stack up. Use uniquely prefixed subjects only (the `ns` fixture). Never change a global level or mode.
- Git: stage only the files you changed, never `git add -A`. Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Do not push.

## Review Focus

1. A Protobuf text full of unclosed `/*` near the 500 KB limit is answered in seconds, and its message is short. Task 1, `test_unclosed_comments_are_fast_and_short`.
2. A valid, common default must still pass: `["null", X]` with `null`, a record default that leaves out fields that have their own defaults, `NaN` for a double, a decimal's bytes string. Task 2, the shared case file, checked by the unit test and by Java (`probe.Defaults`).
3. A default whose type is a name defined in a referenced schema is checked against that referenced definition. Task 2, `test_default_of_a_referenced_type`.
4. The lookup really compares reference versions: the latest text with another reference version is "not found". If it were not, F1's check would miss a reference-only change. Task 3, the integration test `test_lookup_with_another_reference_version_is_not_found`.
5. Every edit, including one where the level does not change, costs exactly two more calls than before (`get_latest` and the lookup), and a create costs none. Task 3, `test_edit_reads_latest_and_looks_up_once` and `test_create_makes_no_lookup`.

---

### Task 1: Protobuf: linear comment scan and a capped protoc message (F4)

**Files:**
- Create: `schema_validator/_text.py`
- Modify: `schema_validator/formats/protobuf.py` (`_STRING_OR_COMMENT`, `_clean_stderr`), `schema_validator/messages.py`
- Test: `tests/test_protobuf.py`
- Docs: `schema-validator-plan.md` §5.3 step 5 (the message is the first 5 error lines, then `and {n} more`, at most 1,000 characters), `README.md` (message list)

**Interfaces:**
- Produces: `shorten(text: str, limit: int) -> str` in `schema_validator/_text.py`. It returns `text` unchanged when `len(text) <= limit`, otherwise `text[:limit - 1].rstrip() + "…"`. A later plan (audit F9) reuses it for other echoed text.
- New message: `PROTO_MORE_ERRORS = "and {n} more"`.
- `_clean_stderr` keeps its filtering. Of the kept lines it joins the first 5 with `"; "`. If more were kept, it appends `"; " + PROTO_MORE_ERRORS.format(n=<the rest>)`. The result goes through `shorten(..., 1000)`.
- The block-comment alternative becomes `/\*.*?(?:\*/|\Z)` (DOTALL): an unclosed comment runs to the end of the text, so each start is scanned once.

- [ ] **Step 1: Write the failing tests**

```python
def test_unclosed_comments_are_fast_and_short() -> None:
    text = 'syntax = "proto3";\npackage a.b;\nmessage M { int32 x = 1; }\n' + "/* " * 160000
    started = time.monotonic()
    result = analyse(text, {}, ValidatorConfig())
    assert time.monotonic() - started < 10
    assert len(result.errors) == 1 and result.errors[0].startswith("Invalid Protobuf schema: ")
    assert len(result.errors[0]) <= len("Invalid Protobuf schema: ") + 1000
    assert "more" in result.errors[0]

def test_imports_scan_is_linear() -> None:
    # 240 KB took 37 s with the old pattern.
    started = time.monotonic()
    assert _imports('import "a/b.proto";\n' + "/* " * 80000) == {"a/b.proto"}
    assert time.monotonic() - started < 1

def test_import_after_a_closed_comment_is_found() -> None:
    assert _imports('/* import "x/y.proto"; */ import "a/b.proto";') == {"a/b.proto"}

def test_six_errors_show_five_and_one_more() -> None:
    lines = [f"__main__.proto:{i}:1: Expected type name." for i in range(1, 7)]
    assert _clean_stderr(lines, "/tmp/x") == "; ".join(
        f"{i}:1: Expected type name." for i in range(1, 6)) + "; and 1 more"

def test_shorten() -> None:
    assert shorten("abc", 3) == "abc"
    assert shorten("abcd ef", 6) == "abcd…"
```

Use whatever test-module imports exist for `analyse`, `_imports`, `_clean_stderr` and `ValidatorConfig`; `shorten` comes from `schema_validator._text`.

- [ ] **Step 2: Run them and check they fail**

Run: `.venv/bin/python -m pytest tests/test_protobuf.py -q -k "unclosed or linear or closed_comment or six_errors or shorten"`
Expected: FAIL (`shorten` is missing, the scan is slow, and the message is uncapped).

- [ ] **Step 3: Implement** the pattern, `_text.shorten`, the cap in `_clean_stderr` and `PROTO_MORE_ERRORS`.

- [ ] **Step 4: Run the unit suite with coverage** (the command in Global Constraints). Expected: all pass, 100%.

- [ ] **Step 5: Update the docs and commit**: `validator: linear Protobuf comment scan and a capped protoc message (audit 2 F4)`.

---

### Task 2: Avro: every field default must be a value of its type (F5)

**Files:**
- Create: `schema_validator/formats/_avro_defaults.py`, `tests/schemas/avro_defaults.json`, `integration/java/src/main/java/probe/Defaults.java`
- Modify: `schema_validator/formats/avro.py` (`_parse_error` hands back the parsed schema and the `named` dict; `analyse` runs the check when fastavro accepted the schema), `schema_validator/messages.py`
- Test: `tests/test_avro.py`
- Docs:
  - `schema-validator-plan.md` §5.1: a new step 8. Replace the bullet "fastavro rejects a default that does not match the field type…" with: fastavro checks only primitive defaults, and Java Avro 1.11's parser checks more (union first branch, records, arrays, maps). Step 8 checks every default like Java does, plus three spec rules Java does not check: enum symbol, fixed size, bytes characters.
  - `README.md` (checks table, message list, the Java probe command line that already runs Main, ProtoRefs, Nested and Pinned: add `probe.Defaults tests/schemas/avro_defaults.json`).

**Interfaces:**
- Produces: `default_errors(parsed: dict[str, Any], named: Mapping[str, Any]) -> list[str]` in `_avro_defaults.py`. `parsed` is fastavro's `parse_schema` output for the submitted schema. Its names are full names, and a use of a named type is its full-name string. `named` is the `named_schemas` dict after parsing the references and the schema.
- New messages:
  - `AVRO_UNION_DEFAULT = "The default of field '{field}' in '{record}' must be a value of the first type in its union ({first}). Put the type of the default first in the union."`
  - `AVRO_DEFAULT_INVALID = "The default of field '{field}' in '{record}' is not a valid {type} value."`
- `{record}` is the record's full name, and `{field}` the field's name. `{first}` and `{type}` are the type's short description: a primitive's name (`"string"`), a named type's full name, `"array"` or `"map"`. A logical type is described by its underlying type.
- Walk: every record in `parsed`, the submitted text's own records only, in document order. For each field that has a `"default"`: if its type is a union, check the default against the first branch. A failure is `AVRO_UNION_DEFAULT`. Otherwise a failure is `AVRO_DEFAULT_INVALID`. At most one message per field. Records defined only in referenced texts are not walked, but their definitions are used to check a value.
- Value rules (Java's `Schema.isValidDefault` in Avro 1.11, plus the three spec rules marked *):
  - `null`: `None`.
  - `boolean`: a `bool`.
  - `int`: an `int` that is not a `bool`, between -2³¹ and 2³¹-1.
  - `long`: the same, between -2⁶³ and 2⁶³-1.
  - `float`, `double`: an `int` or `float` that is not a `bool`, or one of the strings `"NaN"`, `"Infinity"`, `"-Infinity"`.
  - `string`: a `str`.
  - `bytes`: a `str` *whose characters are all U+0000 to U+00FF.
  - `fixed`: the same, *with exactly `size` characters.
  - `enum`: a `str` *that is one of its `symbols`.
  - `array`: a list whose elements are all valid for `items`.
  - `map`: a dict whose values are all valid for `values`.
  - union (nested inside a value): valid for its first branch.
  - record: a dict. Each of the record's fields is valid for its own type when the dict has its name, or else the field has a `"default"` of its own. Extra keys are ignored.
  - A name string: the rules of `named[name]`.
- `tests/schemas/avro_defaults.json` is one list shared by the unit test and the Java probe. Each entry is `{"label": str, "schema": <Avro record>, "validator": "ok" | "error", "java": "accept" | "reject"}`. Each `"schema"` is a complete record (namespace `t`) with one field `f` holding the case's type and default. At least these entries:

| label | field type | default | validator | java |
|---|---|---|---|---|
| union null first, null | `["null","string"]` | `null` | ok | accept |
| union null first, "x" | `["null","string"]` | `"x"` | error | reject |
| union string first, null | `["string","null"]` | `null` | error | reject |
| union string first, "x" | `["string","null"]` | `"x"` | ok | accept |
| record, all fields | record `t.S` {x:int} | `{"x":1}` | ok | accept |
| record, field missing | record `t.S` {x:int} | `{"y":1}` | error | reject |
| record, missing field has default | record `t.S` {x:int default 0} | `{}` | ok | accept |
| record, wrong field type | record `t.S` {x:int} | `{"x":"s"}` | error | reject |
| int, boolean | `int` | `true` | error | reject |
| int, out of range | `int` | `4294967296` | error | reject |
| long, large | `long` | `4294967296` | ok | accept |
| double, NaN | `double` | `"NaN"` | ok | accept |
| array, bad element | array of int | `["a"]` | error | reject |
| map, bad value | map of int | `{"k":"a"}` | error | reject |
| array, good | array of int | `[1,2]` | ok | accept |
| decimal bytes | bytes, decimal(4,2) | `"\u0000ÿ"` | ok | accept |
| bytes above U+00FF | `bytes` | `"€"` | error | accept |
| enum, unknown symbol | enum `t.E` [A] | `"Z"` | error | accept |
| fixed, wrong size | fixed `t.F` size 2 | `"abc"` | error | accept |

The last three are the deliberate cases where the validator is stricter than Java (spec rules Java does not check).

- `probe.Defaults` takes the case file path as its argument. It parses each entry's `schema` with `new Schema.Parser()` (default settings: names and defaults validated), prints `label: accept` or `label: reject (<message>)`, and exits 1 if any result differs from the entry's `java`. It needs no registry and no Kafka.

- [ ] **Step 1: Write the failing tests**

```python
CASES = json.loads((SCHEMAS / "avro_defaults.json").read_text())

@pytest.mark.parametrize("case", CASES, ids=lambda c: c["label"])
def test_default_cases(case: dict) -> None:
    result = analyse(json.dumps(case["schema"]), {}, ValidatorConfig())
    assert (result.errors == []) == (case["validator"] == "ok")

def test_union_default_message() -> None:
    schema = {"type": "record", "name": "R", "namespace": "t",
              "fields": [{"name": "u", "type": ["null", "string"], "default": "x"}]}
    assert analyse(json.dumps(schema), {}, ValidatorConfig()).errors == [
        messages.AVRO_UNION_DEFAULT.format(field="u", record="t.R", first="null")]

def test_invalid_default_message_names_the_type() -> None:
    schema = {"type": "record", "name": "R", "namespace": "t", "fields": [
        {"name": "g", "type": {"type": "record", "name": "G", "fields": [{"name": "x", "type": "int"}]},
         "default": {}}]}
    assert analyse(json.dumps(schema), {}, ValidatorConfig()).errors == [
        messages.AVRO_DEFAULT_INVALID.format(field="g", record="t.R", type="t.G")]

def test_default_in_a_nested_record_is_checked() -> None:
    # Reported against the nested record's own full name.
    inner = {"type": "record", "name": "Inner", "fields": [{"name": "n", "type": ["null", "int"], "default": 1}]}
    schema = {"type": "record", "name": "R", "namespace": "t", "fields": [{"name": "i", "type": inner}]}
    assert analyse(json.dumps(schema), {}, ValidatorConfig()).errors == [
        messages.AVRO_UNION_DEFAULT.format(field="n", record="t.Inner", first="null")]

def test_default_of_a_referenced_type() -> None:
    address = '{"type":"record","name":"Address","namespace":"t","fields":[{"name":"zip","type":"string"}]}'
    schema = {"type": "record", "name": "R", "namespace": "t",
              "fields": [{"name": "a", "type": "t.Address", "default": {"street": "x"}}]}
    assert analyse(json.dumps(schema), {"t.Address": address}, ValidatorConfig()).errors == [
        messages.AVRO_DEFAULT_INVALID.format(field="a", record="t.R", type="t.Address")]

def test_two_bad_defaults_give_two_messages_in_order() -> None:
    bad = {"type": ["null", "string"], "default": "x"}
    schema = {"type": "record", "name": "R", "namespace": "t",
              "fields": [{"name": "b", **bad}, {"name": "a", **bad}]}
    assert analyse(json.dumps(schema), {}, ValidatorConfig()).errors == [
        messages.AVRO_UNION_DEFAULT.format(field=f, record="t.R", first="null") for f in ("b", "a")]
```

- [ ] **Step 2: Run them and check they fail**

Run: `.venv/bin/python -m pytest tests/test_avro.py -q -k "default"`
Expected: the "error" cases fastavro accepts FAIL, and the message tests FAIL.

- [ ] **Step 3: Implement** `_avro_defaults.py`, the hand-over from `_parse_error` and the two messages. Existing tests that build schemas with defaults must keep passing. A test that now fails because its own fixture has an invalid default is a fixture bug: fix the fixture and say so in the report.

- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.

- [ ] **Step 5: Write `probe.Defaults` and run it** in the Maven container (README's command, with only `probe.Defaults tests/schemas/avro_defaults.json`; mount the repo so the path resolves). Expected: one line per case, and exit 0. If Java disagrees with a `java` column, fix the column only after checking that the validator's verdict is still right, and report it.

- [ ] **Step 6: Update the docs and commit**: `validator: Avro defaults must be values of their types (audit 2 F5)`.

---

### Task 3: Stage E on edits: same format, and not identical to an older version (F1, F3)

**Files:**
- Modify: `schema_validator/sr_client.py` (protocol and HTTP client: `is_registered` becomes `registered_version`), `schema_validator/validator.py` (stage E), `schema_validator/messages.py`
- Test: `tests/fake_sr.py`, `tests/test_fake_sr.py`, `tests/test_sr_client.py`, `tests/test_validate.py`, `integration/tests/test_secured_sr.py`, `integration/tests/test_sr_behaviour.py`, `integration/tests/test_validate_real_sr.py`
- Docs:
  - `schema-validator-plan.md`: §4 stage E table, with two rows before E6:
    - E7: on an edit, the format equals the latest version's.
    - E8: on an edit, the text is not identical to a version other than the latest.
  - The "Level change on edit" paragraph: the lookup now runs on every edit. "Unchanged" means the lookup found the latest version, and the order check needs no extra call. Remove "no lookup" from the order sentence.
  - The stage E order sentence: format, older version, level, compatibility, mode, warnings.
  - §7 lookup: it returns the version.
  - `README.md` (checks table, message list, the protocol method list at "`sr` can be any object…").

**Interfaces:**
- Produces: `registered_version(subject: str, schema: str, schema_type: str, references: Sequence[SrReference]) -> int | None` on `SchemaRegistryClient` and `HttpSchemaRegistryClient`. Same request and not-found codes (40401, 40403) as `is_registered`. A 200 body must be a dict with an integer `version`, otherwise it is a bad body (`SchemaRegistryUnavailable`). `is_registered` is removed. The fake returns the version of the first exact match (text, type, references).
- New messages:
  - `FORMAT_CHANGED = "'{name}' is registered as {registered}. Its format cannot change: to use {requested}, create a new Schema."` (Error)
  - `SCHEMA_IS_OLDER_VERSION = "This schema is identical to version {n} of '{name}', and the latest is version {latest}. Schema Registry would not register it again, so producers would keep using version {latest}. Change the schema so that it differs from every registered version."` (Error)
  - `SCHEMA_UNCHANGED = "This is already version {n} of '{name}'. Saving it changes nothing in Schema Registry."` (Warning)
- Stage E, after stages A to D pass, only when `request.previous_name is not None`:
  1. `latest = sr.get_latest(name)`. If it is None, skip steps 2 and 3, and the level rule behaves as today for a subject without versions.
  2. If `latest.schema_type != schema_type`: `FORMAT_CHANGED` with `registered=latest.schema_type`, `requested=schema_type`. Stop. No lookup, no level call.
  3. `found = sr.registered_version(name, request.schema, schema_type, resolution.resolved)`. If `found` is not None and `found != latest.version`: `SCHEMA_IS_OLDER_VERSION`. Stop.
  4. The level rule. `level = get_compatibility_level(name)`. When it differs from `request.compatibility`: the `LEVEL_REFERENCE_ORDER` check (unchanged), then `LEVEL_AND_SCHEMA_CHANGED` when the triples differ as sets (unchanged) or `found` is None. When it is equal and `found == latest.version`: add `SCHEMA_UNCHANGED` with `n=latest.version` to the warnings.
  5. Compatibility, mode and warnings as today. Warnings order: pinned references, then `SCHEMA_UNCHANGED` or the level warning (never both).
- A registry failure on any of these calls is E3/E4, as today.

- [ ] **Step 1: Write the failing unit tests** in `tests/test_validate.py`, `tests/test_sr_client.py` and `tests/test_fake_sr.py`. Turn the `is_registered` tests into `registered_version` ones: a 200 `{"subject":"a.B","id":7,"version":3,"schema":"S"}` gives `3`, and 200 bodies without an integer `version` (`{}`, `{"version":"3"}`, `{"version":true}`, `[]`) are unavailable. The new validate tests:
  - `test_edit_identical_to_an_older_version_is_an_error`: v1 `order`, v2 `order` with a field added. An edit with v1's text at the same level gives exactly `SCHEMA_IS_OLDER_VERSION.format(n=1, name="com.acme.Order", latest=2)`, and no `check_compatibility` call.
  - `test_older_version_with_a_level_change_is_the_older_version_error`: the same, with the level changed. It gives the same error, not the level error.
  - `test_edit_identical_to_the_latest_warns_unchanged`: the level is unchanged. `Warning`, and the message contains `SCHEMA_UNCHANGED.format(n=1, name="com.acme.Order")`.
  - `test_format_change_on_edit_is_an_error`: an Avro v1, then an edit with a JSON schema titled `com.acme.Order` at level NONE. It gives exactly `FORMAT_CHANGED.format(name="com.acme.Order", registered="AVRO", requested="JSON")`, and no lookup.
  - `test_edit_reads_latest_and_looks_up_once`: an edit at the same level with a changed text. The calls include `get_latest` and `registered_version` once each, both before `check_compatibility`.
  - `test_create_makes_no_lookup`: with `previous_name=None` and a schema without references, there is no `get_latest` call for the schema's own subject and no `registered_version` call.
  - `test_older_version_lookup_failure_is_unreachable`: `fail_with` set only for `registered_version` (extend the fake's failure hook to take a method name if it has none). It gives `SR_UNREACHABLE`.

  Update `test_same_level_unchanged_behaviour` and the other existing tests that assert `is_registered` or the absence of `get_latest` on edits, to the new calls.

- [ ] **Step 2: Run them and check they fail.** Run: `.venv/bin/python -m pytest tests -q`. Expected: the new tests FAIL.

- [ ] **Step 3: Implement** `registered_version`, the stage E steps and the three messages.

- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.

- [ ] **Step 5: Write the integration tests and run the suite** (stack up):
  - `test_sr_behaviour.py::test_registering_an_older_versions_text_reuses_its_id`: register v1 and v2 (v2 adds `note: ["null","string"]` with default null). Registering v1's text again returns v1's id. The versions stay `[1, 2]`. `registered_version` with v1's text is 1. This pins the registry behaviour behind F1.
  - `test_sr_behaviour.py::test_lookup_with_another_reference_version_is_not_found`: Address v1 and v2 (different texts), and Customer registered with Address v1. `registered_version` with Customer's text and the reference at v2 is None.
  - `test_validate_real_sr.py`: older version (Error, the exact message with the real versions), unchanged (Warning), and format change Avro to JSON under NONE (Error).
  - `test_secured_sr.py`: the existing `is_registered` assertions, moved to `registered_version` (1 for the registered text, None for the changed one).

  Run: `.venv/bin/python -m pytest integration/tests -m integration -q`. Expected: all pass, none skipped.

- [ ] **Step 6: Update the docs and commit**: `validator: an edit must keep its format and must not repeat an older version (audit 2 F1, F3)`.

---

### Task 4: Verification record

**Files:**
- Modify: `VERIFICATION.md`, `README.md` (test counts, if the README states them)

- [ ] **Step 1: Run everything** and keep the output:
  - The unit suite with coverage. Expected: all pass, 100%.
  - `.venv/bin/python -m pytest integration/tests -m integration -q`. Expected: all pass, none skipped.
  - The Java probes (README's command, now including `probe.Defaults`). Expected: each exits 0.
  - `.venv/bin/python integration/differential.py`. Expected: 0 false passes, 0 internal errors.
- [ ] **Step 2: Add a section to `VERIFICATION.md`** for the second audit, in the style of the first audit's section: one row per finding (F1, F3, F4, F5) with what was tested, what was observed and which tests pin it. Add the `probe.Defaults` output under "Java checks". Update the counts at the top.
- [ ] **Step 3: Commit**: `validator: verification record for the second audit's fixes`.
