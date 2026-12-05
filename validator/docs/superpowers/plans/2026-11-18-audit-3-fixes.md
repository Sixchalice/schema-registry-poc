# Third Audit Fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the third audit's (`/Users/noamram/validator-audit-3/REPORT.md`) findings I1, I3, M1, M2, M3, M4, M5, M6 and M7. Document C1 (Protobuf producers need `use.latest.version=true`) and the `sys.executable` requirement. Move every configurable value into one pydantic settings class.

**Architecture:**
- **Settings:** `ValidatorConfig` becomes a frozen `pydantic_settings.BaseSettings`, the single place for every configurable value. It reads environment variables prefixed `SCHEMA_VALIDATOR_`, and module constants that are limits move into it.
- **JSON `$ref`s inside the schema:** they must resolve the same way for the registry and for the Python client (`referencing`, which the Python JSON serializer uses).
- **The HTTP client:** caps response size, bounds each call's total time (headers included) by closing the socket, and rejects a bad URL or timeout when it is created.
- **Messages:** JSON `format` gets a Warning, parser messages show JSON values and locations, and the depth messages are reworded.

**Tech Stack:** Python 3.11, pytest, coverage, pydantic 2 and pydantic-settings, fastavro 1.13.1, jsonschema 4.26.0, referencing 0.37.0, requests 2.34.2, urllib3 2.8.0, grpcio-tools 1.85.1. Integration uses the `validator-it` stack (registry :18081, secured :18082, Kafka :19092) and the Java probes in `integration/java`.

**Spec:** `schema-validator-plan.md`, changed by the owner's decisions of 2026-11-18 on the third audit report:
- **C1:** docs only. `use.latest.version=true` is a stated requirement for Protobuf producers.
- **M3:** a Warning when a JSON schema uses `format`.
- **M5:** the reference-depth limit is documented as a platform rule, and is configurable in one pydantic settings class that holds all configurable values.
- **Scope:** I1, I3, M1, M2, M4, M6 and M7 are fixed, plus the C1 and `sys.executable` docs.
- **Out of scope:** I2, because this is an internal tool, and M8, because the text is accurate under `use.latest.version` and was approved word for word.

## Global Constraints

- **Paths and Python:** every path is relative to `validator/`, and every command runs from `validator/`. Python is `.venv/bin/python`. Install with `uv pip install --python .venv/bin/python -e .`.
- **Dependencies:** the only new runtime dependencies are `pydantic==2.14.2` and `pydantic-settings==2.16.2`, plus whatever they pull in, each pinned in `pyproject.toml` at the exact version that install resolves (for example `pydantic-core`, `typing-inspection`, `python-dotenv`, `annotated-types`, `typing-extensions`). Every other pin is unchanged.
- **Messages:**
  - Every user-facing message is a constant in `schema_validator/messages.py`, with the exact text given here.
  - `README.md` lists every message word for word, so update it in the same commit as a message change.
  - New or changed message texts in this plan wait for the owner's approval before the plan runs.
- **`validate` never raises.** The worst failure is a false pass, so when in doubt, return Error.
- **Construction may raise.** Building `ValidatorConfig` or `HttpSchemaRegistryClient` may raise on a bad value. That is the platform's startup error, not a user message.
- **Unit coverage** stays at 100% line and branch: `.venv/bin/python -m coverage run --branch --source=schema_validator -m pytest tests -q && .venv/bin/python -m coverage report --fail-under=100 --show-missing`.
- **Integration:** `.venv/bin/python -m pytest integration/tests -m integration -q`, with the stack up (check with `docker ps` first).
  - Use only uniquely prefixed subjects (the `ns` fixture).
  - Never change a global level or mode.
  - Don't start, stop or recreate containers, and don't touch `sr-acl-poc-*` containers.
- **Git:** stage only the files you changed, never `git add -A`.
  - Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  - Do not push.

## Review Focus

1. **The settings move breaks nothing.** `ValidatorConfig()` with no environment variables has exactly today's defaults. Keyword construction used across `tests/` and `integration/` still works. Task 1, `test_defaults_unchanged`.
2. **Ordinary JSON refs still pass.** `#/definitions/Item`, `#/$defs/Item` (2019-09 and 2020-12), `~0`/`~1` escapes, `%69`, a `$id`-based ref, and refs into references with a pointer fragment all still pass. Task 2, `test_ordinary_refs_still_pass`.
3. **A large normal response is not cut off.** A referenced schema close to `max_schema_bytes`, JSON-escaped, still loads, because the cap is well above it. Task 3, `test_response_near_the_schema_limit_loads`.
4. **The per-call watchdog doesn't touch other calls.** Two validations sharing one client: when one call's socket is closed at its deadline, the other's call completes normally. Task 3, `test_watchdog_closes_only_its_own_call`.
5. **The format Warning doesn't fire on data.** A property named `format`, or `"format"` inside `default`, `enum` or `examples`, gets no Warning. Task 4, `test_format_as_data_or_property_name_has_no_warning`.

---

### Task 1: one settings class for every configurable value (M5, `sys.executable`)

**Files:**
- Modify: `pyproject.toml`, `schema_validator/models.py` (`ValidatorConfig`), `schema_validator/references.py` (`_MAX_DEPTH`), `schema_validator/formats/protobuf.py` (`_PROTOC_TIMEOUT_SECONDS`, `sys.executable`), `schema_validator/messages.py`
- Test: `tests/test_config.py` (new), `tests/test_references.py`, `tests/test_protobuf.py`, and existing tests that build `ValidatorConfig` with values pydantic now rejects
- Docs: `README.md` (the Configuration table, with each environment variable name and the new fields; the platform rules gain "references at most `max_reference_depth` levels deep, 20 by default"; and a deployment note that `python_executable` must be a real Python interpreter, for example under uWSGI where `sys.executable` is not one); `schema-validator-plan.md` §3.1, plus the rule list where the depth-64 rule is

**Interfaces:**
- Produces `class ValidatorConfig(BaseSettings)` in `models.py`. Its model config is `SettingsConfigDict(env_prefix="SCHEMA_VALIDATOR_", frozen=True, extra="forbid")`. The fields, in this order:

  | Field | Type and default | Constraint |
  |---|---|---|
  | `sr_url` | `str = ""` | |
  | `sr_username` | `str \| None = None` | |
  | `sr_password` | `str \| None = Field(None, repr=False)` | |
  | `sr_timeout_seconds` | `float = 10` | `gt=0`, `allow_inf_nan=False` |
  | `total_timeout_seconds` | `float = 30` | `gt=0`, `allow_inf_nan=False` |
  | `max_schema_bytes` | `int = 500_000` | `ge=1` |
  | `max_nesting_depth` | `int = 64` | `ge=1` |
  | `max_reference_depth` | `int = 20` | `ge=1` |
  | `max_response_bytes` | `int = 5_000_000` | `ge=1`; used by Task 3 |
  | `protoc_timeout_seconds` | `float = 10` | `gt=0`, `allow_inf_nan=False` |
  | `python_executable` | `str = Field(default_factory=lambda: sys.executable)` | |
  | `allowed_json_drafts` | `tuple[str, ...] = DEFAULT_JSON_DRAFTS` | |
  | `builtin_proto_imports` | `frozenset[str] = DEFAULT_BUILTIN_PROTO_IMPORTS` | |

- What stays a module constant, because these are output formatting or implementation details, not configuration: `_ERR_LIMIT`, `_PROTOC_ERRORS_SHOWN`, `_PROTOC_MESSAGE_LIMIT`, `_WORKER_STACK_BYTES` and `_READ_SIZE`.
- Changed messages, with numbers taken from the config:
  - `REF_TOO_DEEP = "References of '{s}' are nested more than {max} levels deep."`
  - `PROTO_TIMEOUT = "Invalid Protobuf schema: the Protobuf compiler did not finish in {seconds:g} seconds."`
- `references.resolve` and `_walk` read `config.max_reference_depth`, passed down as a parameter or through the config they already get. `protobuf.analyse` reads `config.protoc_timeout_seconds` and `config.python_executable`.

- [ ] **Step 1: Write the failing tests** in `tests/test_config.py`:
  - `test_defaults_unchanged`: `ValidatorConfig()` with no `SCHEMA_VALIDATOR_*` variables (use `monkeypatch.delenv`) has every default from the table, and `python_executable == sys.executable`.
  - `test_reads_environment`: with `SCHEMA_VALIDATOR_MAX_REFERENCE_DEPTH=5` and `SCHEMA_VALIDATOR_SR_URL=http://x`, `ValidatorConfig().max_reference_depth == 5` and `.sr_url == "http://x"`.
  - `test_bad_values_raise`: `pydantic.ValidationError` is raised for each of `sr_timeout_seconds=0`, `total_timeout_seconds=float("nan")`, `total_timeout_seconds=-1`, `max_reference_depth=0` and `unknown_field=1`.
  - `test_frozen`: assigning `config.sr_url = "y"` raises.
  - `test_password_not_in_repr`: `"s3cret" not in repr(ValidatorConfig(sr_password="s3cret"))`.
  - `test_references.py::test_reference_depth_is_configurable`: a chain 4 deep with `max_reference_depth=3` gives `REF_TOO_DEEP.format(s=..., max=3)`, and the same chain with `max_reference_depth=4` passes. The existing 20-level test asserts `max=20`.
  - `test_protobuf.py::test_python_executable_is_configurable`: `python_executable="/nonexistent/python"` gives exactly `[INTERNAL_ERROR.format(err=...)]` from the `OSError` path. Assert that it starts with `"Internal validator error: "`.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_config.py tests/test_references.py tests/test_protobuf.py -q`. Expected: FAIL (no module `pydantic_settings`, no field `max_reference_depth`).
- [ ] **Step 3: Implement.**
  - Install with `uv pip install --python .venv/bin/python "pydantic==2.14.2" "pydantic-settings==2.16.2"`. Then pin the new packages in `pyproject.toml` at the versions `uv pip freeze` shows, and add one comment line that they come from the settings class.
  - The existing F6 tests that passed `total_timeout_seconds=float("nan")` or `"30"` to `validate` change:
    - `nan` now fails at construction, so assert `ValidationError` there.
    - `"30"` is coerced to `30.0`, so assert a normal result.
    - Keep `validate`'s own never-raise test with a config built by `ValidatorConfig.model_construct(total_timeout_seconds=float("nan"))`.
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Run the integration suite.** Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: one pydantic settings class for every configurable value (audit 3 M5)`.

---

### Task 2: JSON `$ref`s inside the schema must resolve the same for the registry and Python (I1, M7)

**The audit's evidence.** The registry accepts all of the cases below, and Python's `JSONSerializer` fails on them or reads them differently (checked again by the controller on 2026-11-18 with `jsonschema` 4.26.0):

| `$ref` | Python's result | Notes |
|---|---|---|
| `#/definitions/a+b` with key `"a b"` | `PointerToNowhere` | |
| `#/definitions/A/` | `PointerToNowhere` | |
| `#/definitions/` with a `""` key | Python resolves `definitions[""]` | Java resolves the whole `definitions` object |
| `#nope` with no such anchor | `NoSuchAnchor` | Java resolves the root |
| `address.json#nope`, an anchor that doesn't exist in the reference | `NoSuchAnchor` | |
| `#/allOf/01` | resolved by the registry, Python and Java | the validator rejects it today |

**Files:**
- Modify: `schema_validator/formats/json_schema.py` (steps 8 and 9, `_pointer_exists`), `schema_validator/messages.py`
- Test: `tests/test_json_schema.py`, `integration/tests/test_sr_behaviour.py` (`test_json_internal_refs`), `integration/tests/test_validate_real_sr.py`
- Docs: `schema-validator-plan.md` §5.2 steps 10 and 11 (the rule is now "the registry and Python both resolve it, to the same place"); `README.md` (the checks table and the message list)

**Interfaces:**
- New message: `JSON_REF_CLIENTS_DIFFER = 'The Python client cannot follow a "$ref", or follows it to a different place than Schema Registry. Write it as a plain pointer, for example "#/definitions/Item", with no "+", trailing "/" or anchor that is not defined, at {paths}.'`
- **The rule,** for each internal ref (target `""` or the base, after the existing self-URL rule):
  1. If the registry reading fails (`_registry_target` returns `_MISSING`), it is `JSON_REF_NOT_FOUND`, as today.
  2. Otherwise, resolve it as the Python client does:
     - Build a `referencing.Registry` holding the root as a resource of the schema's draft (`referencing.jsonschema.specification_with(<the $schema without "#">, default=DRAFT7)`), under the root's `$id`, or `urn:schema-validator:root` when there is none.
     - Call `resolver.lookup(ref)`.
     - A `referencing.exceptions.Unresolvable` is `JSON_REF_CLIENTS_DIFFER`.
  3. When both resolve but to different objects (compared with `is` on the registry reading's node and the lookup's `.contents`), it is `JSON_REF_CLIENTS_DIFFER`.
  4. An anchor fragment (not empty, not starting with `/`) is not checked by the registry reading, so only step 2 applies. A missing anchor is `JSON_REF_CLIENTS_DIFFER`.
  5. A fragment the registry reading skips (`_ODD_PERCENT`, non-UTF-8) still goes through step 2. Only the registry side is skipped.
- **External refs with a fragment** (target is a referenced document): resolve the fragment with `referencing` against the referenced text in `referenced`, registered under the target URL. `Unresolvable` gives `JSON_REF_CLIENTS_DIFFER`. When the referenced text cannot be parsed or isn't there (D4 reports that), skip.
- **`_pointer_exists` becomes `_registry_target(schema, fragment) -> object`.** It returns the node the registry reading reaches, or one of two module sentinels: `_MISSING` when the registry would not resolve it, and `_UNCHECKED` for an anchor, an odd encoding or non-UTF-8. Step 3 compares its node with the lookup's `.contents`.
- **The index fix:** a list token is a decimal of ASCII digits, leading zeros allowed (`01` → 1), below the length.
- `{paths}` is `_paths(...)` of the `$ref` pointers, as for the other ref messages.

- [ ] **Step 1: Write the failing tests** in `tests/test_json_schema.py` (draft-07 unless stated, property `x` holding the ref):
  - `test_plus_in_pointer_differs`: definitions `{"a b": ...}`, `#/definitions/a+b` gives exactly `[JSON_REF_CLIENTS_DIFFER.format(paths="'/properties/x/$ref'")]`.
  - `test_trailing_slash_differs`: definitions `{"A": ...}`, `#/definitions/A/` gives the same.
  - `test_empty_token_target_differs`: definitions `{"": {"type": "string"}}`, `#/definitions/` gives the same.
  - `test_missing_anchor_differs`: `#nope` gives the same. `test_existing_anchor_passes`: `{"$id": "#nope"}` inside `definitions` (draft-07), or `$anchor` under 2020-12, gives no error.
  - `test_missing_anchor_in_a_reference_differs`: an external ref `address.json#nope`, with the referenced text lacking that anchor, gives the same message. `address.json#/properties/street` passes.
  - `test_leading_zero_index_passes`: `#/allOf/01` with a two-element `allOf` gives no error.
  - `test_ordinary_refs_still_pass` covers Review Focus 2: `#/definitions/Item`, `#/$defs/Item` under 2019-09 and 2020-12, `#/definitions/a~1b`, `#/definitions/t~0`, `#/defin%69tions/s`, a `$id`-based self ref under 2020-12, and `address.json#/properties/street`. Each gives no error.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_json_schema.py -q -k "differs or anchor or leading_zero or ordinary_refs"`. Expected: the "differs" cases and the leading-zero case FAIL.
- [ ] **Step 3: Implement.** Existing unit tests and pins that expected a pass for `+`, a trailing `/` or a missing anchor now expect `JSON_REF_CLIENTS_DIFFER`. Change them, and list each one in the report.
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Integration.**
  - **Registry pin:** add `#/allOf/01` (accepted) to `test_json_internal_refs`.
  - **Real-client test:** a new `test_validate_real_sr.py::test_json_ref_python_cannot_follow`. For `#/definitions/a+b`, the validator gives `JSON_REF_CLIENTS_DIFFER`. Registering the schema anyway (in `ns`) and serializing `{"x": "s"}` with confluent-kafka's `JSONSerializer` raises. That pins the reason for the rule.
  - Run the integration suite. Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: a JSON $ref must resolve the same for the registry and Python (audit 3 I1, M7)`.

---

### Task 3: the HTTP client: response cap, a total time per call, startup checks (I3, M1, M2)

**Files:**
- Modify: `schema_validator/sr_client.py`
- Test: `tests/test_sr_client.py`
- Docs: `README.md` (Configuration: `max_response_bytes`, and `sr_timeout_seconds` now bounds the whole call, headers included); `schema-validator-plan.md` §7; `VERIFICATION.md` (the "Not verified" drip bullet, which is now verified and bounded)

**Interfaces:**
- Consumes `ValidatorConfig.max_response_bytes` (Task 1).
- `HttpSchemaRegistryClient.__init__(self, url, username=None, password=None, timeout_seconds=10, session=None, max_response_bytes=5_000_000)`.
  - It raises `SchemaRegistryConfigError` when:
    - `url`, parsed with `urllib.parse.urlsplit`, has a scheme other than `http` or `https`, or no host. The message is `"Schema Registry URL must be http:// or https:// with a host"`.
    - `timeout_seconds` is not a finite number above 0. The message is `"Schema Registry timeout must be a number of seconds above 0"`.
    - `max_response_bytes` is below 1, with a similar message.
  - `from_config` passes `config.max_response_bytes`.
- **The response cap:** `_call` counts the decoded bytes of `_pieces(response)`. As soon as the total passes `max_response_bytes`, it raises `SchemaRegistryUnavailable(f"{where}: response larger than the limit")`. The user sees `SR_UNREACHABLE`, with no new message.
- **The per-call watchdog (M1):**
  - Each call's socket is shut down once the call has run `timeout_seconds` in total, so a server that drips headers can no longer hold a call, or an abandoned worker, past that.
  - Mechanism: the client builds its own `requests.Session` with a mounted `HTTPAdapter` whose pool uses connection classes that subclass `urllib3.connection.HTTPConnection` and `HTTPSConnection`.
  - Each subclass records itself, at the start of `request()`, in a `threading.local()` slot owned by the client.
  - `_call` starts a `threading.Timer(self._timeout, abort)` before sending, and cancels it in `finally`. `abort` calls `sock.shutdown(socket.SHUT_RDWR)` on the connection recorded for that call's thread, ignoring `OSError`. The blocked read then fails with an `OSError` or urllib3 error, which is `SchemaRegistryUnavailable` as today.
  - A caller-supplied `session` gets no watchdog: today's behaviour, documented in the docstring.

- [ ] **Step 1: Write the failing tests** in `tests/test_sr_client.py`. Use local socket servers; reuse the header-drip server from `tests/test_validate.py` if it can be shared, and move it to a helper.
  - `test_endless_body_is_capped`: the server sends 200 with chunked encoding and keeps sending. With `max_response_bytes=100_000`, `get_latest` raises `SchemaRegistryUnavailable` within 2 s. The decoded bytes read stay under `max_response_bytes + 65536` (assert through a counter on the fake server, or simply by the time limit).
  - `test_gzip_bomb_is_capped`: a 200 with `Content-Encoding: gzip` whose body decompresses to 50 MB, with `max_response_bytes=1_000_000`, raises `SchemaRegistryUnavailable`.
  - `test_response_near_the_schema_limit_loads` covers Review Focus 3: a version body whose `schema` is 900,000 characters of escaped JSON loads with the defaults.
  - `test_header_drip_is_cut_at_the_call_timeout`: the server sends `HTTP/1.1 200 OK\r\nX-A: ` and then one byte every 0.2 s. With `timeout_seconds=1`, the call raises `SchemaRegistryUnavailable` in under 1.6 s, and the server sees its connection closed.
  - `test_watchdog_closes_only_its_own_call` covers Review Focus 4. One client, two threads: thread A calls a dripping server and thread B a fast server, both with `timeout_seconds=1`. B returns its body, and A raises.
  - `test_bad_url_is_a_config_error`, parametrized over `""`, `"localhost:18081"`, `"ftp://x"` and `"http://"`: each raises `SchemaRegistryConfigError`.
  - `test_bad_timeout_is_a_config_error`, parametrized over `0`, `-1`, `float("nan")` and `float("inf")`.
  - `test_https_url_is_accepted`: `"https://sr.example:8081"` constructs, without connecting.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_sr_client.py -q -k "capped or near_the_schema or cut_at or watchdog or config_error or https_url"`. Expected: the new behaviour tests FAIL.
- [ ] **Step 3: Implement.** Existing tests that construct the client with a URL such as `"x"` or `"sr:8081"` change to a valid URL. List them in the report.
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%. Report the suite's wall time before and after.
- [ ] **Step 5: Run the integration suite.** Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: capped responses, a total time per registry call, startup URL and timeout checks (audit 3 I3, M1, M2)`.

---

### Task 4: a Warning when a JSON schema uses `format` (M3)

**Files:**
- Modify: `schema_validator/formats/json_schema.py`, `schema_validator/messages.py`
- Test: `tests/test_json_schema.py`, `integration/tests/test_validate_real_sr.py`
- Docs: `README.md` (the checks table, the warnings list and the message list); `schema-validator-plan.md` §5.2 (a new step) and §12 client guidance (Python producers do not check `format`, and Java ones do)

**Interfaces:**
- Uses `FormatAnalysis.warnings` from commit 91f112f.
- New message (Warning): `JSON_FORMAT_NOT_CHECKED = 'This schema uses "format" at {paths}. Java producers can reject values that do not match it, while Python producers do not check it, so the two can accept different data.'`
- **When it fires:** for every `format` keyword whose value is a string, in a schema position as `_walk` defines it:
  - not inside `enum`, `const`, `default`, `examples` or `example`;
  - not as a property name under `properties`, `patternProperties` and other name maps.
- It produces one Warning listing the pointers with `_paths`. `{paths}` names the `format` keyword pointers, for example `'/properties/e/format'`. It is added only when `errors` is empty.
- `_walk` gains the list of `format` pointers as a fourth return value, and its callers are updated.

- [ ] **Step 1: Write the failing tests:**
  - `test_format_warns`: `{"properties": {"e": {"type": "string", "format": "email"}}}` gives `errors == []` and `warnings == [JSON_FORMAT_NOT_CHECKED.format(paths="'/properties/e/format'")]`.
  - `test_many_formats_are_listed_three_and_more`: five `format` keywords give one Warning, with three paths and `and 2 more`.
  - `test_format_as_data_or_property_name_has_no_warning` covers Review Focus 5: a property named `format`, `"default": {"format": "email"}`, `"enum": [{"format": "x"}]` and `"examples": [{"format": "x"}]` give `warnings == []`.
  - `test_no_format_warning_with_errors`: a `format` in a schema that has a rule error gives no Warning.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests/test_json_schema.py -q -k format`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Integration.** `test_validate_real_sr.py::test_json_format_warns`: a create of the `test_format_warns` schema against the real registry gives `Warning` with exactly that message. Run the integration suite. Expected: all pass, none skipped.
- [ ] **Step 6: Update the docs and commit**: `validator: a Warning when a JSON schema uses format (audit 3 M3)`.

---

### Task 5: parser messages in JSON terms, depth messages that say what they count (M4, M6)

**Files:**
- Modify: `schema_validator/_text.py` (`json_values`), `schema_validator/formats/avro.py` (`_parse_error`), `schema_validator/formats/json_schema.py` (the `check_schema` error), `schema_validator/messages.py`
- Test: `tests/test_avro.py`, `tests/test_json_schema.py`, `tests/test_text.py` (create it if it doesn't exist), plus the existing tests that assert the old depth texts
- Docs: `README.md` (the message list); `schema-validator-plan.md` §5.1 step 7 and §5.2 (metaschema step)

**Interfaces:**
- **Changed message (M6):** `SCHEMA_TOO_DEEP = "Schema is nested more than {max} levels deep, counting every JSON object and array."`
- **A new helper** `_text.json_values(text: str) -> str` turns the Python literals inside a parser message into JSON:
  - Each `<...>` segment whose inside `ast.literal_eval` accepts becomes `json.dumps` of the value. fastavro writes `Default value <None>`, which becomes `Default value null`.
  - A trailing `: {...}` or `: [...]` segment that `ast.literal_eval` accepts becomes `json.dumps` of the value.
  - A message that starts with a Python literal followed by ` is not ` or ` is too ` gets that literal converted. These are jsonschema's shapes, for example `True is not of type 'array'`, which becomes `true is not of type 'array'`.
  - Anything that doesn't parse is left as it is. The helper never raises.
- **Avro:** `_parse_error` applies `json_values` to the `SchemaParseException` text before `shorten`.
- **JSON:** the `check_schema` error becomes `JSON_INVALID.format(err=shorten(f"{json_values(e.message)} (at {pointer})", _ERR_LIMIT))`. `pointer` is the JSON Pointer built from `e.path` (for `check_schema`, `e.path` is the location inside the schema), each part escaped with `_escape`. When `e.path` is empty (the root), the ` (at …)` part is left out.

- [ ] **Step 1: Write the failing tests:**
  - `test_avro.py::test_default_message_shows_json`: a `string` field with `"default": null` gives exactly `[AVRO_INVALID.format(err="Default value null must match schema type: string")]`. Check the fastavro wording with a quick run first, and copy it exactly.
  - `test_avro.py::test_missing_field_name_shows_json`: a field `{"type": "int"}` gives an error ending `{"type": "int"}`, not `{'type': 'int'}`.
  - `test_json_schema.py::test_metaschema_error_shows_json_and_location`: `{"properties": {"x": {"type": "string", "required": true}}}` under draft-07 gives a `JSON_INVALID` error containing `true is not of type 'array'` and `(at /properties/x/required)`.
  - `test_text.py::test_json_values_leaves_unparseable_text`: `json_values("Default value <not python> must")` is unchanged, and `json_values("")` is `""`.
  - The depth tests assert the new `SCHEMA_TOO_DEEP` text.
- [ ] **Step 2: Run them.** `.venv/bin/python -m pytest tests -q -k "shows_json or location or json_values or deep"`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the unit suite with coverage.** Expected: all pass, 100%.
- [ ] **Step 5: Update the docs and commit**: `validator: parser messages show JSON values and locations; depth messages say what they count (audit 3 M4, M6)`.

---

### Task 6: client guidance for Protobuf (C1), and the verification record

**Files:**
- Modify: `schema-validator-plan.md` §12 (client guidance), `README.md`, `VERIFICATION.md`

- [ ] **Step 1: Document C1.**
  - **Spec §12:** for Protobuf producers, `use.latest.version=true` is **required**, not advised. Give the audit's evidence: in lookup mode (without it), both Java and Python producers fail with `40403 Schema not found` for any schema with a map, a nested type, a well-known type or a reference. The client sends text derived from its compiled descriptor, which does not match the registered text. With `use.latest.version=true`, every such case works in both languages. This replaces the line that says lookup "succeeded in the one case tested".
  - **README:** make the same change in its one-line summary (around line 251).
- [ ] **Step 2: Run everything** and keep the output in the scratchpad:
  - the unit suite with coverage. Expected: all pass, 100%.
  - the integration suite. Expected: all pass, none skipped.
  - the Java probes, with README's command. Expected: each exits 0.
  - `.venv/bin/python integration/differential.py --cases 700 --seed 13 --out <scratchpad>/differential.tsv`. Expected: 0 false passes and 0 internal errors. Give the own-rule counts by rule, exactly. Any rows with `JSON_REF_CLIENTS_DIFFER` or the format Warning are listed separately.
- [ ] **Step 3: Add a VERIFICATION.md section** "Third audit fixes, 2026-11-18". It has one row per item (settings and M5, I1 and M7, I3, M1, M2, M3, M4, M6, C1 docs), each with what was tested, what was observed, and which tests pin it. Note that I2 and M8 were not taken, and why. Update the counts at the top.
- [ ] **Step 4: Commit**: `validator: Protobuf producers need use.latest.version; verification record for the third audit`.
