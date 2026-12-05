# Fifth Audit Fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close four findings of the fifth audit (`/Users/noamram/validator-audit-5/REPORT.md`): C1 (an empty Avro reference text), C3 (a schema the registry is too small to store), I2 (a JSON array that jsonschema checks in quadratic time) and M2 (a registry URL with a query or fragment).

**Architecture:** C1 and I2 are stage A and stage B rules with one new or changed message each. C3 is a new default in `ValidatorConfig`. M2 is one more construction check in `HttpSchemaRegistryClient`. No new registry calls.

**Tech Stack:** Python 3.11, pytest, coverage, jsonschema 4.26.0, pydantic-settings. Integration: the `validator-it` stack (registry :18081, secured :18082, Kafka :19092).

**Spec:** `schema-validator-plan.md`, changed by the owner's decisions of 2026-11-18 on the fifth audit:
- **Scope:** the validator checks the basics. A case that works for Java but not for Python is not a defect (spec §12, "Scope").
- **C1:** for Avro, the reference text is required and must equal the referenced subject. The platform registers each row's `ref_string` exactly as typed and cannot fill it in, so an empty one would be registered as an empty reference name.
- **C3:** the default `max_schema_bytes` becomes 100,000.
- **I2:** long `enum`, `required` and `type` arrays whose items jsonschema cannot sort are refused before the meta-schema check.
- **M2:** a registry URL with a query, a fragment, `;` parameters, whitespace or a control character is refused at construction.
- **Out of scope:** C2 (security), C4, I1 and M1.

## Global Constraints

- **Paths and Python:** every path is relative to `validator/`, and every command runs from `validator/`. Python is `.venv/bin/python`.
- **Dependencies:** unchanged.
- **Messages:**
  - Every user-facing message is a constant in `schema_validator/messages.py`, with the exact text given here.
  - `README.md` lists every message word for word, so update it in the same commit as a message change.
  - The owner approved the texts in this plan on 2026-11-18.
- **`validate` never raises.** The worst failure is a false pass, so when in doubt, return Error.
- **Construction may raise.** A bad value for `ValidatorConfig` or `HttpSchemaRegistryClient` is a startup error.
- **Unit coverage** stays at 100% line and branch: `.venv/bin/python -m coverage run --branch --source=schema_validator -m pytest tests -q && .venv/bin/python -m coverage report --fail-under=100 --show-missing`.
- **Integration:** `.venv/bin/python -m pytest integration/tests -m integration -q`, with the stack up (check with `docker ps` first).
  - Use only uniquely prefixed subjects (the `ns` fixture).
  - Never change a global level or mode.
  - Don't start, stop or recreate containers, and don't touch `sr-acl-poc-*` containers.
- **Git:** stage only the files you changed, never `git add -A`.
  - Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  - Do not push.

## Review Focus

1. **An Avro reference written correctly still passes.** A row whose `ref_string` equals its `schema_name` passes on a create and on an edit, against the real registry, and registers. Task 1, `test_avro_reference_with_its_name_registers`.
2. **The new default fits the registry's worst case.** A compact Protobuf schema of just under 100,000 bytes, nested as deep as protoc allows, registers. So does an Avro schema of the same size made of `1e6` numbers. Task 2, `test_largest_default_schemas_register`.
3. **Ordinary long arrays still pass.** A 5,000-item `enum` of strings, or one of numbers, in draft-04 gets no new error. So does a 1,000-item `enum` of objects. Task 3, `test_long_sortable_arrays_still_pass`.
4. **A registry URL with a path prefix still works.** `http://sr.example:8081/registry` constructs. Task 4, `test_url_with_a_path_is_accepted`.

---

### Task 1: an Avro reference text is required and equals the subject (C1)

**Files:**
- Modify: `schema_validator/rules.py` (`_effective_ref_string`, `_reference_errors`), `schema_validator/references.py` (`normalise_rows`), `schema_validator/messages.py` (`AVRO_REF_STRING`), `schema_validator/models.py` (the `ReferenceInput.ref_string` comment)
- Test: `tests/test_rules.py`, `tests/test_validate.py`, `integration/tests/test_validate_real_sr.py`. Every existing test, helper and fixture that builds an Avro `ReferenceInput` with `None` or `""` as `ref_string`, in `tests/`, `integration/tests/` and `integration/differential.py`, changes to pass the subject.
- Docs: `README.md` (the `ReferenceInput` description, the A5 row and the message list); `schema-validator-plan.md` §3.1 (the `ReferenceInput` comment), §4 stage A (A5), the stage D note "For AVRO, a missing `ref_string` defaults to `schema_name`", and §6 step 1.

**Interfaces:**
- Changed message: `AVRO_REF_STRING = "For an Avro reference to '{s}', write '{s}' as the reference text."`
- **The rule (A5):** an AVRO row whose `ref_string` is not exactly its `schema_name` (`None` and `""` included) gets `AVRO_REF_STRING` with `s=schema_name`. Messages stay grouped and ordered as A5 says today.
- **Duplicates:** `_effective_ref_string` for AVRO returns `ref.ref_string or None`, the same as JSON, so empty texts are not reported as duplicates of each other.
- **Stage D:** `normalise_rows` keeps an AVRO row as it is. Stage A guarantees that `ref_string == schema_name` whenever stage D runs. Remove the comment that says "equal or empty".

- [ ] **Step 1: Write the failing tests**
  - `tests/test_rules.py::test_avro_empty_reference_text_is_an_error`: AVRO rows `("a.Address", "", 1)` and `("a.Money", None, 1)` give exactly `[AVRO_REF_STRING.format(s="a.Address"), AVRO_REF_STRING.format(s="a.Money")]`, with no duplicate message.
  - `tests/test_rules.py::test_avro_reference_text_equal_to_the_subject_passes`: the row `("a.Address", "a.Address", 1)` gives no error.
  - `tests/test_validate.py`: the existing test at about line 264 asserts the new text.
  - `integration/tests/test_validate_real_sr.py::test_avro_empty_reference_text_is_refused`: register `<ns>.A` (a record), then validate a create of `<ns>.M`, which uses `<ns>.A`, with the row `(<ns>.A, "", 1)`. The result is Error with exactly `AVRO_REF_STRING.format(s=f"{ns}.A")`.
  - `integration/tests/test_validate_real_sr.py::test_avro_reference_with_its_name_registers` (Review Focus 1): the same with `ref_string=f"{ns}.A"` gives Warning (the pinned-versions warning). Registering `<ns>.M` with the reference `{"name": f"{ns}.A", "subject": f"{ns}.A", "version": 1}` returns 200.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_rules.py tests/test_validate.py -q -k "avro"`. Expected: the empty-text test FAILs.
- [ ] **Step 3: Implement.** Then fix the existing tests that relied on an empty Avro text (see Files). List each one in the report.
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Run the integration suite.** Expected: all pass, none skipped. Also run `.venv/bin/python integration/differential.py --cases 50 --seed 13 --out <scratchpad>/diff.tsv`. Expected: it runs to the end with 0 false passes and 0 internal errors.
- [ ] **Step 6: Update the docs and commit**: `validator: an Avro reference text is required and equals the subject (audit 5 C1)`.

---

### Task 2: the default schema size fits what the registry can store (C3)

**Files:**
- Modify: `schema_validator/models.py` (`max_schema_bytes`)
- Test: `tests/test_config.py` (`test_defaults_unchanged`), `integration/tests/test_sr_behaviour.py` (a new test), and any existing test that builds a schema between 100,000 and 500,000 bytes and expects no size error (list them in the report)
- Docs: `README.md` (the Configuration row); `schema-validator-plan.md` §3.1 (`max_schema_bytes`, with one sentence on why: the registry stores a re-printed copy in one Kafka record of about 1 MB, and that copy can be several times larger than the text, so a 500 KB Protobuf schema nested 10 levels deep, or a 250 KB one nested 20 levels deep, failed with 42209 "schema is too large" (audit 5 C3))

**Interfaces:**
- `max_schema_bytes: int = Field(100_000, ge=1)`. Nothing else changes.

- [ ] **Step 1: Write the failing tests**
  - `tests/test_config.py::test_defaults_unchanged` asserts `max_schema_bytes == 100_000`.
  - `integration/tests/test_sr_behaviour.py::test_largest_default_schemas_register` (Review Focus 2). This pins the registry's behaviour, so it calls the registry directly:
    - **Protobuf:** a compact schema (no spaces or newlines) with 30 nested message levels, the deepest protoc compiles (31 is protoc's limit). Its innermost message holds `int32` fields until the UTF-8 text is between 99,000 and 100,000 bytes. Registered as `<ns>.T`, it returns 200.
    - **Avro:** a record `<ns>.A` with one string field and a custom property `"x": [1e6, 1e6, …]` sized the same way. Registered, it returns 200.
- [ ] **Step 2: Run them.** `test_defaults_unchanged` FAILs. The integration test should already PASS: it pins the new limit against the registry. If it fails, stop and report the sizes that failed.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Run the integration suite.** Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: the default schema size limit is 100,000 bytes, which the registry can store (audit 5 C3)`.

---

### Task 3: long arrays jsonschema checks in quadratic time are refused (I2)

**Files:**
- Modify: `schema_validator/formats/json_schema.py` (`_walk`, `analyse` steps 6 to 8), `schema_validator/messages.py`
- Test: `tests/test_json_schema.py`
- Docs: `README.md` (the checks table and the message list); `schema-validator-plan.md` §5.2 (a new step before step 6)

**Why:** `check_schema` runs the meta-schema's `"uniqueItems": true` on `required` and `type` arrays in every draft, and on `enum` in draft-04. jsonschema's `uniq` sorts the items, and when they can't be sorted (objects, lists of objects, mixed types) it compares every pair. A draft-04 `enum` of 40,000 objects took 9.5 minutes of CPU. 2,000 objects take 1.4 s.

**Interfaces:**
- New message: `JSON_ARRAY_TOO_LONG = 'A "required", "type" or "enum" list at {paths} has more than 1,000 items that are not all strings or all numbers. Checking it would take too long: shorten it to 1,000 items or fewer.'`
- **The rule:** a list is too long when all of these hold:
  - it is the value of `required` or `type` in a schema position, or of `enum` when the draft is draft-04;
  - it has more than 1,000 items;
  - its items are not all `str`, and not all numbers (`int` or `float`, with `bool` not counting as a number).
- `{paths}` is `_paths(...)` of the keyword pointers, for example `'/properties/x/enum'`.
- **Where it runs:** `_walk` gains a parameter `long_enum: bool` (true for draft-04) and a fifth return value, the pointers of the lists that are too long. `enum` stays data for everything else `_walk` does.
- **Order:** `analyse` calls `_walk` before step 6. When the list is not empty, it adds `JSON_ARRAY_TOO_LONG` and skips `check_schema`. Steps 6a onwards use the same `_walk` result as today.

- [ ] **Step 1: Write the failing tests**
  - `test_long_enum_of_objects_is_refused_quickly`: draft-04 with `"enum": [{"a": i} for i in range(40_000)]` gives `errors == [JSON_ARRAY_TOO_LONG.format(paths="'/properties/x/enum'")]`, in under 2 s.
  - `test_long_required_of_mixed_items_is_refused`: draft-07 with `"required": [1, "a"] * 600` at the root is refused with `paths="'/required'"`.
  - `test_long_sortable_arrays_still_pass` (Review Focus 3), all draft-04:
    - an `enum` of 5,000 distinct strings gives no error;
    - an `enum` of 5,000 distinct numbers gives no error;
    - an `enum` of 1,000 distinct objects gives no error.
  - `test_long_enum_outside_draft_04_is_not_checked`: draft-07 with an `enum` of 2,000 objects gets no `JSON_ARRAY_TOO_LONG`.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_json_schema.py -q -k "long"`. Expected: the two refusal tests FAIL. The 40,000-item one fails by timing, so give it the 2 s bound.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Run the integration suite.** Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: long lists that jsonschema checks in quadratic time are refused (audit 5 I2)`.

---

### Task 4: a registry URL with a query, fragment or parameters is refused (M2)

**Files:**
- Modify: `schema_validator/sr_client.py` (the URL check in `__init__`)
- Test: `tests/test_sr_client.py`
- Docs: `README.md` (the Configuration row for `sr_url`); `schema-validator-plan.md` §7 (the constructor sentence)

**Interfaces:**
- The URL check also refuses a URL that:
  - contains `?`, `#` or `;`;
  - contains a whitespace or control character (any `c` with `c.isspace()` or `ord(c) < 32`). This also closes the tab-or-newline case parked after the third audit.
- The error is `SchemaRegistryConfigError` with the existing message, `"Schema Registry URL must be http:// or https:// with a host"`.

- [ ] **Step 1: Write the failing tests**
  - Add these to the parameters of `test_bad_url_is_a_config_error`:
    - `"http://localhost:18081?x=1"`
    - `"http://localhost:18081#frag"`
    - `"http://localhost:18081/;p"`
    - `"http://ho\tst:8081"`
    - `"http://host:8081\n"`
  - `test_url_with_a_path_is_accepted` (Review Focus 4): `"http://sr.example:8081/registry"` constructs.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_sr_client.py -q -k "url"`. Expected: the new bad-URL cases FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Update the docs. Then add a VERIFICATION.md section "Fifth audit fixes, 2026-11-18"**, with one row per finding (C1, C3, I2 and M2): what was tested, what was observed, and the tests that pin it. Note that C2, C4, I1 and M1 were not taken, and why. Update the run counts at the top. Run the integration suite once more (all pass), then commit: `validator: the registry URL has no query, fragment, parameters or spaces; verification record for audit 5 (M2)`.
