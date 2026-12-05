# Second Audit: F2 Warning and the Cheap Batch Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close audit 2 (`/Users/noamram/validator-audit-2/REPORT.md`) F2, F6, F7, F8, F9 and F12, fix the "a AVRO" grammar slip, document F10 and F11, and fix the false rejection of nested Avro `error` types.

**Architecture:**
- **Avro and Protobuf stage B:** a Warning for a top-level Avro enum or fixed (F2), nested `error` types as named types, a name check (F12), and messages that show no internals and no unbounded text (F9).
- **JSON stage B:** checks the `$ref` values that point inside the schema (F9).
- **Client:** checks the credentials at construction (F8).
- **`validate`:** runs the pipeline under one total deadline (F6), and shows only registry messages of a known shape (F7).

**Tech Stack:** Python 3.11, pytest, coverage, fastavro 1.13.1, jsonschema, grpcio-tools 1.85.1. Integration: the `validator-it` stack (registry :18081, secured :18082, Kafka :19092), the Java probes in `integration/java`.

**Spec:** `schema-validator-plan.md`, changed by the owner's decisions of 2026-11-18 on the audit report:
- F2: keep top-level enum and fixed, and add a Warning. `probe.Enums` (commit d8ac25c) showed that a record can reference them under RecordNameStrategy, and that a bare enum or fixed value cannot be sent.
- The cheap batch: F9, F12, F8, F6 (total deadline), the "a AVRO" grammar fix, and docs only for F10 and F11.
- Added by the owner on 2026-11-18: F7, and the nested Avro `error`-type false rejection found in the must-fix plan's final review.
- Out of scope: fetching references concurrently (F6's second suggestion).

## Global Constraints

- **Paths and Python:** every path is relative to `validator/`, and every command runs from `validator/`. Python is `.venv/bin/python`.
- **Dependencies:** runtime dependencies are unchanged, and stay pinned as in `pyproject.toml`.
- **Messages:** every user-facing message is a constant in `schema_validator/messages.py`, with the exact text given here. `README.md` lists every message word for word, so update README in the same commit as a message change.
- **`validate` never raises.** The worst failure is a false pass: when in doubt, return Error.
- **Unit coverage** stays at 100% line and branch: `.venv/bin/python -m coverage run --branch --source=schema_validator -m pytest tests -q && .venv/bin/python -m coverage report --fail-under=100 --show-missing`.
- **Integration:** `.venv/bin/python -m pytest integration/tests -m integration -q`, with the stack up (check with `docker ps` first).
  - Use only uniquely prefixed subjects (the `ns` fixture).
  - Never change a global level or mode.
  - Don't start, stop or recreate containers, and don't touch `sr-acl-poc-*` containers.
- **Git:** stage only the files you changed, never `git add -A`.
  - Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  - Do not push.

## Review Focus

1. A top-level Avro record gets no new warning. The enum/fixed warning appears only on a passing result, and comes before the pinned-references warning. Task 1, `test_record_has_no_kind_warning` and `test_kind_warning_comes_first`.
2. Valid Avro names with underscores and digits still pass (`_x.y1.Z_2`, `com.acme_2.v1.Order_V2`), including nested ones. Task 5, `test_valid_names_with_digits_and_underscores_pass`.
3. A JSON Pointer with escapes (`~0`, `~1`, `%69`) to an existing definition passes. A `$ref` inside a data keyword (`default`, `enum`) is not checked. Task 3, `test_escaped_pointer_resolves` and `test_ref_in_default_is_not_checked`.
4. The total deadline does not change a fast validation. An exception inside the pipeline is still `INTERNAL_ERROR`, and a slow one returns within the budget plus 0.5 s. Task 7, `test_total_deadline_returns_unreachable`, `test_exception_is_still_internal_error_under_the_deadline` and the existing suite.
5. The Protobuf message still names the user's own import paths. Only the internal main file name is replaced. Task 2, `test_main_file_name_is_your_schema`.

---

### Task 1: F2: a Warning for a top-level Avro enum or fixed

**Files:**
- Modify: `schema_validator/models.py` (`FormatAnalysis`), `schema_validator/formats/avro.py`, `schema_validator/validator.py` (warnings), `schema_validator/messages.py`
- Test: `tests/test_avro.py`, `tests/test_validate.py`, `integration/tests/test_validate_real_sr.py`
- Docs: `schema-validator-plan.md` §5.1 step 2 (enum and fixed pass, with the warning; cite `probe.Enums`) and the §4 stage E warnings order; `README.md` (checks table, warnings list)

**Interfaces:**
- Produces: `FormatAnalysis.warnings: list[str] = field(default_factory=list)`, the last field. Existing constructor calls stay valid.
- New message (Warning): `AVRO_NOT_A_MESSAGE = "This Schema is an Avro {kind}. A producer cannot send it as a message, because under RecordNameStrategy a message must be a record. Use it as a reference from a record Schema."` Here `{kind}` is `enum` or `fixed`.
- Avro `analyse` sets `warnings=[AVRO_NOT_A_MESSAGE.format(kind=...)]` when the top-level type is `enum` or `fixed` and `errors` is empty.
- Warnings order in `validate`: the format's warnings, then the pinned references, then the unchanged or level warning.

- [ ] **Step 1: Write the failing tests**
  - `test_avro.py::test_enum_and_fixed_warn`: `{"type":"enum","name":"Color","namespace":"t","symbols":["RED"]}` gives `errors == []` and `warnings == [AVRO_NOT_A_MESSAGE.format(kind="enum")]`. The same holds for `{"type":"fixed","name":"Md5","namespace":"t","size":2}` with `kind="fixed"`.
  - `test_avro.py::test_record_has_no_kind_warning`: a valid record gives `warnings == []`.
  - `test_avro.py::test_no_kind_warning_with_errors`: an enum without a namespace gives `AVRO_NAMESPACE` and `warnings == []`.
  - `test_validate.py::test_kind_warning_comes_first`: an edit of a top-level enum whose text is its latest version, at the same level, gives `Warning`. Its message is `AVRO_NOT_A_MESSAGE` (kind enum), then `"\n"`, then `SCHEMA_UNCHANGED`. An enum has no type positions, so it cannot carry a reference row; the pinned warning's place after it is covered by the order in `validate`.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests -q -k "kind_warning or enum_and_fixed"`. Expected: FAIL (`FormatAnalysis` has no `warnings`).
- [ ] **Step 3: Implement** the field, the Avro warning, the merge in `validate` and the message.
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Integration.** `test_validate_real_sr.py::test_top_level_enum_warns`: a create of a top-level enum against the real registry gives `Warning` with exactly that message. Run the integration suite. Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: a top-level Avro enum or fixed passes with a warning (audit 2 F2)`.

---

### Task 2: F9 (Avro, Protobuf) and the "a AVRO" grammar fix

**Files:**
- Modify: `schema_validator/formats/avro.py` (`_parse_error`, `AVRO_INVALID` uses), `schema_validator/formats/json_schema.py` (`JSON_INVALID` uses), `schema_validator/formats/protobuf.py` (`_clean_stderr`), `schema_validator/messages.py`
- Test: `tests/test_avro.py`, `tests/test_json_schema.py`, `tests/test_protobuf.py`, `tests/test_references.py` (or wherever `REF_WRONG_FORMAT` is tested)
- Docs: `schema-validator-plan.md` §5.1 step 7, §5.2 step 6, §5.3 step 5 and stage D; `README.md` (message list)

**Interfaces:**
- Consumes: `shorten(text, limit)` from `schema_validator/_text.py`.
- New message: `AVRO_WRONG_KIND = "an entry has the wrong kind of value, for example an object where a type name is expected"`. It is used as `AVRO_INVALID.format(err=AVRO_WRONG_KIND)`.
- Changed message: `REF_WRONG_FORMAT = "'{s}' is a schema in {their_type} format. A schema in {my_type} format can only reference schemas in {my_type} format."`
- `_parse_error`:
  - A `fastavro.schema.SchemaParseException` keeps its text.
  - Any other exception is `AVRO_WRONG_KIND`. This excludes `UnknownType` and `KeyError`, which are handled as today.
- Every `err` given to `AVRO_INVALID` or `JSON_INVALID` goes through `shorten(err, 1000)`.
- `_clean_stderr` replaces every `"__main__.proto"` (with its quotes) with `your schema`, and every remaining `__main__.proto` with `your schema`. This runs after the existing prefix strip.

- [ ] **Step 1: Write the failing tests**
  - `test_avro.py::test_type_object_as_type_is_wrong_kind`: a field type `{"type": {"type": "Nope"}}` gives exactly `[AVRO_INVALID.format(err=AVRO_WRONG_KIND)]`.
  - `test_avro.py::test_long_default_is_shortened`: an `int` field with a 400,000-character string default gives one error. It starts with `"Invalid Avro schema: "`, is at most `len("Invalid Avro schema: ") + 1000` long, and ends with `"…"`.
  - `test_json_schema.py::test_long_schema_error_is_shortened`: `"type": "x" * 400000` at the top level gives a `JSON_INVALID` error of at most `len("Invalid JSON schema: ") + 1000` characters.
  - `test_protobuf.py::test_main_file_name_is_your_schema`: the schema `aud.o.O` uses `aud.p.Geo`, but imports only `aud/q/Wrap.proto`, which imports `aud/p/Geo.proto`. The errors are exactly `['Invalid Protobuf schema: 4:13: "aud.p.Geo" seems to be defined in "aud/p/Geo.proto", which is not imported by your schema.  To use it here, please add the necessary import.']`. Note protoc's two spaces.
  - The existing `REF_WRONG_FORMAT` test asserts the new text for an Avro schema referencing a JSON one.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests -q -k "wrong_kind or shortened or your_schema or wrong_format"`. Expected: FAIL.
- [ ] **Step 3: Implement.** If an existing test asserted the text of a non-`SchemaParseException` (for example `unhashable type`), move it to `AVRO_WRONG_KIND` and list it in the report.
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Update the docs and commit**: `validator: Avro and Protobuf messages without internals or unbounded text; reference format grammar (audit 2 F9)`.

---

### Task 3: F9 (JSON): `$ref` values that point inside the schema

The registry rejects both cases below with a bare `Invalid JSON Schema`. This was checked on 2026-11-18 against :18081 with compatibility calls, under draft-07 with the root `$id` `https://acme.example/r8.json`:
- **Accepted:** `#/definitions/s` and `#/defin%69tions/s`.
- **Rejected:** `https://acme.example/r8.json#/definitions/s`, `r8.json#/definitions/s`, `#/definitions/missing` (with and without `$id`) and `#/definitions/s/0`.

**Files:**
- Modify: `schema_validator/formats/json_schema.py` (`_walk` returns where each `$ref` is; steps 8 and 9), `schema_validator/messages.py`
- Test: `tests/test_json_schema.py`, `integration/tests/test_sr_behaviour.py`, `integration/tests/test_validate_real_sr.py`
- Docs: `schema-validator-plan.md` §5.2 (two new steps after step 9); `README.md` (checks table, message list)

**Interfaces:**
- `_walk` returns `refs: list[tuple[str, str]]`, each `(pointer, value)`. `pointer` is the JSON Pointer of the `$ref` keyword itself, for example `/properties/a/$ref`.
- New messages:
  - `JSON_REF_SELF_URL = 'A "$ref" to a place in this schema must start with "#", for example "#/definitions/Item". Schema Registry rejects one written with the schema\'s own "{kw}". Change it at {paths}.'`
  - `JSON_REF_NOT_FOUND = 'A "$ref" points to nothing in this schema. Check the part after "#" at {paths}.'`
- `{paths}` is `_paths(...)` of the pointers: up to three, sorted and quoted, then `and {n} more`. `{kw}` is `$id`, or `id` under draft-04.
- The rules run after the rule errors (6a to 6d) and after a bad URI, and only when the schema got that far. For each `(pointer, ref)` whose target (`_target(base, ref)`) is `""` or the base:
  - A non-empty `ref` that does not start with `#` is a self-URL.
  - A `ref` whose fragment starts with `/` must resolve in the root.
    - Resolve it as RFC 6901 after percent-decoding: `~1` is `/`, `~0` is `~`.
    - A dict is entered by key. A list is entered by a decimal index with no leading zero, below its length.
    - Anything else is not found.
  - A fragment that is empty or does not start with `/` (an anchor) is not checked.
- These errors are stage B errors. `external_refs` is returned unchanged.

- [ ] **Step 1: Write the failing tests** (draft-07, root `$id` `https://acme.example/r8.json`, `definitions: {"s": {"type": "string"}}`, property `a` with the `$ref`)
  - `test_dangling_pointer_is_an_error`: `#/definitions/missing` gives `JSON_REF_NOT_FOUND.format(paths="'/properties/a/$ref'")`. The same holds without `$id`.
  - `test_list_index_out_of_range_is_an_error`: `#/definitions/s/0`.
  - `test_absolute_self_url_is_an_error` and `test_relative_self_url_is_an_error`: `https://acme.example/r8.json#/definitions/s` and `r8.json#/definitions/s` each give `JSON_REF_SELF_URL.format(kw="$id", paths="'/properties/a/$ref'")`.
  - `test_escaped_pointer_resolves`: `#/defin%69tions/s`, `#/definitions/a~1b` (key `a/b`) and `#/definitions/t~0` (key `t~`) all give no error.
  - `test_ref_in_default_is_not_checked`: `"default": {"$ref": "#/nope"}` gives no error.
  - `test_anchor_fragment_is_not_checked`: `#foo` gives no new error.
  - `test_many_dangling_refs_are_listed_three_and_more`: five dangling refs give one message, with three paths and `and 2 more`.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_json_schema.py -q -k "pointer or self_url or index or anchor or in_default or dangling"`. Expected: the error cases FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Integration.**
  - `test_sr_behaviour.py::test_json_internal_refs`: pins the registry's verdicts listed above. It uses compatibility calls on an `ns` subject with no versions.
  - `test_validate_real_sr.py`: the validator gives `JSON_REF_NOT_FOUND` for the dangling case and `JSON_REF_SELF_URL` for the absolute case, and `Ok` for `#/definitions/s`.
  - Run the integration suite. Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: a JSON $ref inside the schema must be a fragment that exists (audit 2 F9)`.

---

### Task 4: nested Avro `error` types are named types

Found in the final review of the must-fix plan; not in the audit report. `avro.py`'s walk (`_names`) knows only `record`, `enum` and `fixed` as named types. A nested `{"type": "error", "name": "Oops", "fields": [...]}` is read as a use of a type called `error`. In namespace `t` that is `t.error`, which no row provides, so a valid schema is rejected with `REF_MISSING_ROW` ("Your schema uses 't.error' but no reference is selected for it."). Its fields are not walked either. fastavro and Java Avro parse a nested `error` as a record. Commit 045f97a already treats it as a record for the default check only.

**Files:**
- Modify: `schema_validator/formats/avro.py` (`_names`)
- Test: `tests/test_avro.py`, `integration/tests/test_validate_real_sr.py`
- Docs: `schema-validator-plan.md` §5.1 (the named types in the walk); `README.md` only if it lists the named types

**Interfaces:**
- Produces: a module constant `_WALK_NAMED_TYPES = _NAMED_TYPES | {"error"}`, used by `_names` for "defines a name" and for "walk its `fields`" (today `kind == "record"`). Task 5 relies on nested `error` types being defined by `_names`.
- Unchanged: `_NAMED_TYPES` and the top-level check (line 36). A top-level `error` keeps today's result, whatever it is, and a test pins it.
- No new message.

- [ ] **Step 1: Write the failing tests**
  - `test_nested_error_type_passes`: record `t.Reply` with field `e` of type `{"type": "error", "name": "Oops", "fields": [{"name": "why", "type": "string"}]}` gives `errors == []`, and `expected_name == "t.Reply"`.
  - `test_nested_error_name_can_be_used_again`: the same, plus a second field of type `"Oops"`, gives `[]`.
  - `test_nested_error_fields_are_walked`: the error's field has type `"t.Missing"`, with no row, gives exactly the message a nested `record` with the same field gives today (assert by building the record twin and comparing).
  - `test_nested_error_namespace_rules_apply`: a nested error named `a..b` gives `AVRO_NESTED_NAME.format(name="a..b")`, the same as a nested record.
  - `test_top_level_error_unchanged`: `{"type": "error", "name": "Oops", "namespace": "t", "fields": []}` gives the same `FormatAnalysis` as before this task. Record the current value first, and pin it.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_avro.py -q -k "error"`. Expected: the first four FAIL; the top-level one passes.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Integration.** `test_validate_real_sr.py::test_nested_error_type_is_ok`: a create of the `test_nested_error_type_passes` schema in an `ns` namespace gives `Ok` against the real registry. Run the integration suite. Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: a nested Avro error type is a named type (follow-up from the final review)`.

---

### Task 5: F12: Avro names follow the spec

**Files:**
- Modify: `schema_validator/formats/avro.py` (steps 3 to 6), `schema_validator/messages.py`
- Test: `tests/test_avro.py`
- Docs: `schema-validator-plan.md` §5.1 (steps 4 and 6); `README.md` (checks table, message list)

**Interfaces:**
- New message: `AVRO_NAME_CHARS = "'{name}' is not a valid Avro name. Each part between dots must start with a letter (A-Z, a-z) or an underscore and contain only letters, digits and underscores."`
- Consumes: Task 4's `_WALK_NAMED_TYPES` (nested `error` types are named types).
- The pattern per dotted part is `[A-Za-z_][A-Za-z0-9_]*`. It applies to the full name of the root and of every nested named type (record, enum, fixed, error) in the submitted text, in document order, root first, one message per type.
- A type that already has `AVRO_NAMESPACE`, `AVRO_NESTED_NAME` or `AVRO_NESTED_NAMESPACE` gets no second message.
- Field names, enum symbols, aliases and referenced texts are not checked.

- [ ] **Step 1: Write the failing tests**
  - `test_namespace_with_a_hyphen_is_an_error`: namespace `a-b`, name `R` gives exactly `[AVRO_NAME_CHARS.format(name="a-b.R")]`.
  - `test_namespace_part_starting_with_a_digit_is_an_error`: `x.9x.R`.
  - `test_non_ascii_name_is_an_error`: name `Ordér` in namespace `t` gives `name="t.Ordér"`.
  - `test_nested_bad_name_is_an_error`: a nested record `Bad-Name` gives `name="t.Bad-Name"`. The same holds for a nested `error` named `Bad-Name`.
  - `test_valid_names_with_digits_and_underscores_pass`: root `_x.y1.Z_2`, and `com.acme_2.v1.Order_V2` with a nested `Line_1`, give `[]`.
  - `test_empty_part_keeps_its_own_message`: `com..Order` gives only `AVRO_NAMESPACE`.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_avro.py -q -k "name"`. Expected: the error cases FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Update the docs and commit**: `validator: Avro names and namespaces must be identifiers (audit 2 F12)`.

---

### Task 6: F8: credentials that cannot be sent are a configuration error

**Files:**
- Modify: `schema_validator/sr_client.py`, `schema_validator/__init__.py` (export)
- Test: `tests/test_sr_client.py`, `tests/test_packaging.py` (if it checks `__all__`)
- Docs: `README.md` (Configuration: credentials must be Latin-1, and the client raises at construction); `schema-validator-plan.md` §7

**Interfaces:**
- Produces: `class SchemaRegistryConfigError(ValueError)` in `sr_client.py`, exported from `schema_validator`.
- `HttpSchemaRegistryClient.__init__` (and so `from_config`) raises it with the text `"Schema Registry username and password must be Latin-1 text"` when the username or password does not encode to Latin-1. This is the platform's startup error, not a user message, so it has no constant in `messages.py`.

- [ ] **Step 1: Write the failing tests**
  - `test_non_latin1_password_is_a_config_error`: `HttpSchemaRegistryClient("http://x", "u", "pässwörd€")` raises `SchemaRegistryConfigError`.
  - `test_non_latin1_username_is_a_config_error`: username `"ü€"`.
  - `test_latin1_password_is_accepted`: `"pässwörd"`. Also `from_config` with the `€` password raises.
- [ ] **Step 2: Run them.** Expected: FAIL.
- [ ] **Step 3: Implement.** The `ValueError` clause in `_call` stays, for urllib3's `timeout <= 0` check. Update its comment.
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Update the docs and commit**: `validator: credentials that are not Latin-1 fail at construction (audit 2 F8)`.

---

### Task 7: F6: one deadline for the whole validation

**Files:**
- Modify: `schema_validator/models.py` (`ValidatorConfig`), `schema_validator/validator.py` (`validate`)
- Test: `tests/test_validate.py`, `tests/fake_sr.py` (a per-call delay)
- Docs: `README.md` (Configuration table: the new field; reword `sr_timeout_seconds` to say that headers sent byte by byte are now bounded by the total); `schema-validator-plan.md` §3.3 and §7

**Interfaces:**
- Produces: `ValidatorConfig.total_timeout_seconds: float = 30`, placed after `sr_timeout_seconds`.
- `validate` runs `_validate` in a new daemon thread. It waits up to `total_timeout_seconds`.
  - If the thread has not finished, it returns `build_result([messages.SR_UNREACHABLE], [])`. The thread is left to end on its own, and its result is discarded.
  - An exception inside the thread is `INTERNAL_ERROR`, as today.
  - No new message.
- `FakeSR` gains `delay_seconds: float = 0`, slept at the start of every call.

- [ ] **Step 1: Write the failing tests**
  - `test_total_deadline_returns_unreachable`: an edit (5 registry calls) with `delay_seconds=0.2` and `total_timeout_seconds=0.3` gives exactly `SR_UNREACHABLE`, in under 0.8 s.
  - `test_fast_validation_is_unchanged_by_the_deadline`: the same edit with `delay_seconds=0` and `total_timeout_seconds=0.3` gives its normal result.
  - `test_exception_is_still_internal_error_under_the_deadline`: a fake whose `get_latest` raises `RuntimeError("boom")` gives `INTERNAL_ERROR.format(err="boom")`.
  - `test_header_drip_is_bounded` (in `test_validate.py` or `test_sr_client.py`): a local socket server sends the status line and headers one byte every 0.2 s. `HttpSchemaRegistryClient(url, timeout_seconds=5)` with `total_timeout_seconds=1` gives `SR_UNREACHABLE` in under 1.5 s. Reuse a local-server helper if the tests have one.
- [ ] **Step 2: Run them.** Expected: the deadline tests FAIL. The others may pass already; say so.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%, and the suite is not noticeably slower.
- [ ] **Step 5: Update the docs and commit**: `validator: one deadline for the whole validation (audit 2 F6)`.

---

### Task 8: F7: show only registry messages of a known shape

Today `_sr_failure` (`validator.py:169-184`) shows any registry message without `{` when the error code is one of the registry's (409, or 40000 to 49999). The audit's fake 422 `{"error_code":42299,"message":"Internal host sr-0.internal:8081 refused; token=abc"}` reached the user word for word (`out/t08.txt`). The registry 7.9 itself was not seen to leak anything; the risk is gateways, plugins and proxies that send JSON with an `error_code`.

**Files:**
- Modify: `schema_validator/validator.py` (`_sr_failure`), and `schema_validator/sr_messages.py` if the matching lives there
- Test: `tests/test_validate.py`, `integration/tests/test_validate_real_sr.py`
- Docs: `schema-validator-plan.md` §7 (which registry texts are shown); `README.md` (the E1 row: which registry texts are shown, everything else is the code message)

**Interfaces:**
- No new message. `SR_REJECTED`, `SR_REJECTED_NO_REASON` and `SR_REJECTED_CODE` keep their text.
- `_sr_failure` shows the registry's text only in these shapes. Everything else that is not unreachable or unauthorized gives `SR_REJECTED_CODE.format(code=code)`:
  1. An `Invalid schema …` message: the reason after the last `details: `, as today, whatever the code.
  2. With a registry code (as `_is_registry_code` today), the whole message is exactly `Either the input schema or one its references is invalid`.
  3. With code 40401, the message matches `^Subject '[^'{}]{1,255}' not found\.$`. With code 40402, it matches `^Version [0-9]{1,10} not found\.$`. These are the registry's own format strings `Subject '%s' not found.` and `Version %s not found.` (class `io.confluent.kafka.schemaregistry.rest.exceptions.Errors` in `kafka-schema-registry-7.9.0.jar`, read with javap on 2026-11-18).
- So `_is_registry_code` alone no longer lets a plain message through.

- [ ] **Step 1: Write the failing tests**
  - `test_unknown_plain_message_is_not_shown`: `SchemaRegistryRejected("Internal host sr-0.internal:8081 refused; token=abc", 42299)` gives exactly `SR_REJECTED_CODE.format(code=42299)`, and `"sr-0"` is not in the message.
  - Change `test_sr_rejected_message_shown_only_with_a_registry_error_code`: `"plain words"` now gives `SR_REJECTED_CODE` for every code. Rename it `test_plain_words_are_never_shown`.
  - Change `test_sr_rejected_exception_without_invalid_prefix` (`Subject name is too long`, 42201) to expect `SR_REJECTED_CODE.format(code=42201)`.
  - Change the `("plain", 42201)` cases in `test_sr_failure_during_references_maps_like_stage_e` the same way.
  - Keep `test_plain_message_still_shown` (`Either the input schema …`, 42201) as it is.
  - `test_known_not_found_texts_are_shown`: `("Subject 'com.acme.Order' not found.", 40401)` and `("Version 3 not found.", 40402)` each give `SR_REJECTED.format(reason=<the text>)`.
  - `test_not_found_text_with_the_wrong_code_is_not_shown`: `("Subject 'x' not found.", 42201)` gives `SR_REJECTED_CODE`.
  - `test_not_found_text_with_extra_words_is_not_shown`: `("Subject 'x' not found. host=sr-0", 40401)` gives `SR_REJECTED_CODE`.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_validate.py -q -k "plain or not_found or unknown or without_invalid_prefix or maps_like_stage_e"`. Expected: the new and changed cases FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Integration.** The real registry must still give a helpful message where it did before:
  - `test_stage_e_invalid` (duplicate field) still gives `Schema Registry rejected the schema: ` with `Duplicate field a`.
  - New `test_reference_to_an_invalid_schema_shows_the_registry_text`: find a request against :18081 whose registry answer is `Either the input schema or one its references is invalid`, and pin that the validator shows it. If no request the validator sends gets that text from 7.9, drop allowlist entry 2 and its test. Say so in the report, as a ruling.
  - Run the integration suite. Expected: all pass, none skipped. Any other real-registry message that now becomes `SR_REJECTED_CODE` is listed in the report with the request that gets it.
- [ ] **Step 6: Update the docs and commit**: `validator: only registry messages of a known shape are shown (audit 2 F7)`.

---

### Task 9: F10 and F11 docs, and the verification record

**Files:**
- Modify: `README.md` ("Not done by the validator"), `schema-validator-plan.md` (§5.2 for F10, §6 for F11), `VERIFICATION.md`

- [ ] **Step 1: Document F10 and F11** as known behaviours, with the audit's evidence. A short bullet each in README, and a note at the spec rule:
  - **F10:** a `$ref` inside an unknown keyword (for example `x-doc`) is treated as a use. An external one needs a reference row, and an internal one is checked by Task 3's rules. The registry and the clients ignore it, so this is a false rejection by design. The workaround is to move the annotation out.
  - **F11:**
    - A root `$id` of `#foo` passes.
    - Avro types that come only through another reference, and Protobuf `import public` types, need no row of their own.
    - An unused Protobuf import still counts as a use.
    - Clients work in each case.
- [ ] **Step 2: Run everything** and keep the output:
  - The unit suite with coverage. Expected: all pass, 100%.
  - The integration suite. Expected: all pass, none skipped.
  - The Java probes (README's command). Expected: each exits 0.
  - `.venv/bin/python integration/differential.py --cases 700 --seed 13 --out <scratchpad>/differential.tsv`. Expected: 0 false passes, 0 internal errors. If the generator now produces names that Task 5 rejects, that is a new "rejected by an own rule" count, not a false pass. Report it.
- [ ] **Step 3: Add a VERIFICATION.md section** "Second audit, cheap batch, 2026-11-18". It has one row per item (F2 warning, F6, F7, F8, F9 Avro/Protobuf, F9 JSON, F12, grammar, nested `error` types), giving what was tested, what was observed and which tests pin it. It also notes that F10 and F11 are documented, not changed. Update the counts at the top.
- [ ] **Step 4: Commit**: `validator: F10 and F11 documented; verification record for the cheap batch`.
