from __future__ import annotations

import contextvars
import json
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from schema_validator import (
    ValidationRequest,
    ValidationResult,
    ValidatorConfig,
    messages,
    validate,
)
from schema_validator.formats import ANALYSERS
from schema_validator.models import FormatAnalysis
from schema_validator.sr_client import (
    HttpSchemaRegistryClient,
    CompatibilityVerdict,
    SchemaRegistryError,
    SchemaRegistryRejected,
    SchemaRegistryUnauthorized,
    SchemaRegistryUnavailable,
)
from tests.fake_sr import FakeSchemaRegistry
from tests.local_server import LocalServer, drip
from tests.test_sr_messages import AVRO, INVALID, TYPE_CHANGE

SCHEMAS = Path(__file__).parent / "schemas"
FORMATS = ("AVRO", "JSON", "PROTOBUF")
_FILES = {"AVRO": ("avro", "avsc"), "JSON": ("json", "json"), "PROTOBUF": ("proto", "proto")}

cfg = ValidatorConfig()

E3 = "Could not reach Schema Registry to validate. Try again."
E4 = "The validator is not allowed to query Schema Registry. Contact the platform team."


def load(schema_type: str, file: str) -> str:
    folder, ext = _FILES[schema_type]
    return (SCHEMAS / folder / f"{file}.{ext}").read_text()


def req(schema_type: str, file: str | None, name: str, /, **overrides: Any) -> ValidationRequest:
    fields: dict[str, Any] = {
        "name": name,
        "schema_type": schema_type,
        "schema": load(schema_type, file) if file is not None else "",
        "compatibility": "BACKWARD",
        "previous_name": None,
        "existing_names": [],
    }
    fields.update(overrides)
    return ValidationRequest(**fields)


def compat_calls(sr: FakeSchemaRegistry) -> list[tuple]:
    return [c for c in sr.calls if c[0] == "check_compatibility"]


def call_names(sr: FakeSchemaRegistry) -> list[str]:
    return [c[0] for c in sr.calls]


def raiser(error: BaseException) -> Callable[..., Any]:
    def fail(*args: Any, **kwargs: Any) -> Any:
        raise error
    return fail


@pytest.fixture
def sr() -> FakeSchemaRegistry:
    return FakeSchemaRegistry()


@pytest.fixture(scope="module")
def produced() -> list[ValidationResult]:
    """Every result `run` returned in this module."""
    return []


@pytest.fixture
def run(produced: list[ValidationResult]) -> Callable[[ValidationRequest, Any], ValidationResult]:
    def call(request: ValidationRequest, sr: Any) -> ValidationResult:
        result = validate(request, sr, cfg)
        produced.append(result)
        return result
    return call


# --- Happy path and stage A ---------------------------------------------------------


@pytest.mark.parametrize("schema_type", FORMATS)
def test_ok(schema_type: str, sr: FakeSchemaRegistry, run: Callable) -> None:
    request = req(schema_type, "order", "com.acme.Order")
    assert run(request, sr) == ValidationResult(True, "Ok", "")
    assert compat_calls(sr) == [("check_compatibility", "com.acme.Order", request.schema, schema_type)]


def test_fatal_stops_early(sr: FakeSchemaRegistry, run: Callable) -> None:
    result = run(req("AVRO", "order", "com.acme.Order", schema_type="XML"), sr)
    assert result == ValidationResult(False, "Error", messages.UNSUPPORTED_FORMAT.format(x="XML"))
    assert sr.calls == []


def test_fatal_keeps_every_stage_a_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    request = req(
        "AVRO", None, " bad", schema_type="XML", compatibility="SIDEWAYS",
    )
    result = run(request, sr)
    assert result.message.split("\n") == [
        messages.UNSUPPORTED_FORMAT.format(x="XML"),
        messages.SCHEMA_EMPTY,
        messages.UNKNOWN_COMPATIBILITY.format(x="SIDEWAYS"),
        messages.NAME_INVALID,
    ]
    assert sr.calls == []


# --- Stage C --------------------------------------------------------------------------


@pytest.mark.parametrize("schema_type", FORMATS)
def test_name_mismatch_reports_expected_name(schema_type: str, sr: FakeSchemaRegistry, run: Callable) -> None:
    result = run(req(schema_type, "order", "com.acme.Wrong"), sr)
    assert result == ValidationResult(
        False, "Error", "The name must match the schema. It should be 'com.acme.Order'."
    )
    assert compat_calls(sr) == []


def test_avro_empty_name_part_is_not_passed(sr: FakeSchemaRegistry, run: Callable) -> None:
    schema = json.dumps({"type": "record", "name": ".Order", "fields": [{"name": "id", "type": "string"}]})
    result = run(req("AVRO", None, ".Order", schema=schema), sr)
    assert result == ValidationResult(False, "Error", messages.AVRO_NAMESPACE)
    assert compat_calls(sr) == []


def test_duplicate_name(sr: FakeSchemaRegistry, run: Callable) -> None:
    result = run(req("AVRO", "order", "com.acme.Order", existing_names=["com.acme.order"]), sr)
    assert result == ValidationResult(False, "Error", messages.NAME_EXISTS.format(name="com.acme.Order"))


def test_fullname_changed_on_edit(sr: FakeSchemaRegistry, run: Callable) -> None:
    result = run(req("AVRO", "order", "com.acme.Old", previous_name="com.acme.Old"), sr)
    assert result == ValidationResult(False, "Error", messages.FULLNAME_CHANGED.format(
        previous_name="com.acme.Old", expected_name="com.acme.Order"))


# --- Stage D --------------------------------------------------------------------------


ADDRESS_WITH_COUNTRY = json.dumps({"type": "record", "name": "Address", "namespace": "com.acme", "fields": [
    {"name": "street", "type": "string"},
    {"name": "country", "type": {"type": "enum", "name": "Country", "symbols": ["NL", "US"]}}]})


def test_avro_nested_null_namespace_type_is_an_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    # fastavro stops at the bare use of Inner and never sees the bad default: this must not pass.
    schema = json.dumps({"type": "record", "name": "Order", "namespace": "com.acme", "fields": [
        {"name": "inner", "type": {"type": "record", "name": "Inner", "namespace": "", "fields": []}},
        {"name": "again", "type": "Inner"},
        {"name": "bad", "type": "string", "default": 5}]})
    result = run(req("AVRO", None, "com.acme.Order", schema=schema), sr)
    assert (result.valid, result.validationType) == (False, "Error")
    assert result == ValidationResult(False, "Error", messages.AVRO_NESTED_NAMESPACE.format(name="Inner"))
    assert compat_calls(sr) == []


CUSTOMER_BARE_COUNTRY = json.dumps({"type": "record", "name": "Customer", "namespace": "com.acme", "fields": [
    {"name": "c", "type": "Country"},
    {"name": "bad", "type": "string", "default": 5}]})


# --- Stage E --------------------------------------------------------------------------


def test_incompatible(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, tuple(AVRO))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", (
        "Not BACKWARD-compatible with version 1: The field 'zip' at path '/fields/1' "
        "in the new schema has no default value and is missing in the old schema"))


def test_incompatible_without_version(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, tuple(TYPE_CHANGE))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result.message == (
        "Not BACKWARD-compatible with the existing versions: Incompatible because of different schema type")


def test_incompatible_uses_request_level_when_sr_gives_none(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, ("Incompatible because of different schema type",))
    result = run(req("AVRO", "order", "com.acme.Order", compatibility="FULL"), sr)
    assert result.message == (
        "Not FULL-compatible with the existing versions: Incompatible because of different schema type")


def test_incompatible_without_descriptions_with_version(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, ("{oldSchemaVersion: 2}", AVRO[3]))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", "Not BACKWARD-compatible with version 2")


def test_incompatible_without_descriptions_without_version(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, (AVRO[3],))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", "Not BACKWARD-compatible with the existing versions")


def test_incompatible_without_any_message(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, ())
    result = run(req("AVRO", "order", "com.acme.Order", compatibility="FORWARD"), sr)
    assert result == ValidationResult(False, "Error", "Not FORWARD-compatible with the existing versions")


def test_sr_says_invalid(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, (INVALID,))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(
        False, "Error", 'Schema Registry rejected the schema: "strin" is not a defined name.')


def test_sr_says_invalid_takes_the_first_invalid_message(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, (AVRO[0], "Invalid schema x, details: first",
                                              "Invalid schema y, details: second"))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result.message == "Schema Registry rejected the schema: first"


@pytest.mark.parametrize("message", [
    'Invalid schema {subject=com.acme.Order,schema={"type":"record"}} with refs [] of type AVRO',
    'Invalid schema {subject=com.acme.Order,schema={"type":"record"}} with refs [] of type AVRO, details: ',
])
def test_sr_says_invalid_without_details(message: str, sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, (message,))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", messages.SR_REJECTED_NO_REASON)
    assert "{subject=" not in result.message


@pytest.mark.parametrize("message", [
    'Invalid schema {subject=com.acme.Order,schema={"type":"record"}}',
    'Invalid schema {subject=com.acme.Order,schema={"type":"record"}}, details:',
])
def test_sr_rejected_exception_without_details(message: str, sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected(message, 42201)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", messages.SR_REJECTED_NO_REASON)
    assert "{subject=" not in result.message


def test_sr_rejected_exception(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected("Invalid schema {..}, details: boom", 42201)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", "Schema Registry rejected the schema: boom")


def test_text_not_in_registry_7_9_is_not_shown(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected("Either the input schema or one its references is invalid", 42201)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result.message == messages.SR_REJECTED_CODE.format(code=42201)


def test_sr_rejected_exception_without_invalid_prefix(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected("Subject name is too long", 42201)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result.message == messages.SR_REJECTED_CODE.format(code=42201)


def test_unknown_plain_message_is_not_shown(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected("Internal host sr-0.internal:8081 refused; token=abc", 42299)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result.message == messages.SR_REJECTED_CODE.format(code=42299)
    assert "sr-0" not in result.message


@pytest.mark.parametrize("text, code", [
    ("Subject 'com.acme.Order' not found.", 40401),
    ("Version 3 not found.", 40402),
])
def test_known_not_found_texts_are_shown(text: str, code: int, sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected(text, code)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result.message == messages.SR_REJECTED.format(reason=text)


@pytest.mark.parametrize("text, code", [
    ("Subject 'x' not found.", 42201),
    ("Subject 'x' not found.", 40402),
    ("Version 3 not found.", 40401),
    ("Subject 'x' not found. host=sr-0", 40401),
    ("Version 3 not found. host=sr-0", 40402),
])
def test_not_found_text_with_the_wrong_code_or_extra_words_is_not_shown(
    text: str, code: int, sr: FakeSchemaRegistry, run: Callable
) -> None:
    sr.fail_with = SchemaRegistryRejected(text, code)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result.message == messages.SR_REJECTED_CODE.format(code=code)


def test_sr_rejected_raw_body_is_never_shown(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected("", 400)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", "Schema Registry rejected the schema (error code 400).")


@pytest.mark.parametrize("code, expected", [
    (400, messages.SR_REJECTED_CODE.format(code=400)),
    (422, messages.SR_REJECTED_CODE.format(code=422)),
    (39999, messages.SR_REJECTED_CODE.format(code=39999)),
    (50001, messages.SR_REJECTED_CODE.format(code=50001)),
    (40000, messages.SR_REJECTED_CODE.format(code=40000)),
    (42201, messages.SR_REJECTED_CODE.format(code=42201)),
    (49999, messages.SR_REJECTED_CODE.format(code=49999)),
    (409, messages.SR_REJECTED_CODE.format(code=409)),
])
def test_plain_words_are_never_shown(
    code: int, expected: str, sr: FakeSchemaRegistry, run: Callable
) -> None:
    sr.fail_with = SchemaRegistryRejected("plain words", code)
    assert run(req("AVRO", "order", "com.acme.Order"), sr) == ValidationResult(False, "Error", expected)


def test_sr_rejected_details_reason_shown_whatever_the_code(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected("Invalid schema {..}, details: boom", 400)
    assert run(req("AVRO", "order", "com.acme.Order"), sr).message == "Schema Registry rejected the schema: boom"


def test_sr_rejected_structured_message_not_echoed(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryRejected('Bad request {"headers":{"Authorization":"Basic xyz"}}', 42201)
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", messages.SR_REJECTED_CODE.format(code=42201))
    assert "Authorization" not in result.message


def test_sr_unreachable(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryUnavailable("x")
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", E3)


def test_sr_unauthorized(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.fail_with = SchemaRegistryUnauthorized("x")
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", E4)


# --- E5: mode -------------------------------------------------------------------------


E5 = "Schema Registry does not accept new versions of 'com.acme.Order' right now (mode {mode}). Contact the platform team."


def test_readonly_subject_is_an_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.modes["com.acme.Order"] = "READONLY"
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", E5.format(mode="READONLY"))


def test_mode_inherited_from_global_blocks(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.global_mode = "READONLY"
    result = run(req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", E5.format(mode="READONLY"))


def test_import_mode_is_an_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.modes["com.acme.Order"] = "IMPORT"
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", E5.format(mode="IMPORT"))


def test_incompatible_and_readonly_gives_only_the_incompatibility(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.verdict = CompatibilityVerdict(False, tuple(AVRO))
    sr.modes["com.acme.Order"] = "READONLY"
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", (
        "Not BACKWARD-compatible with version 1: The field 'zip' at path '/fields/1' "
        "in the new schema has no default value and is missing in the old schema"))
    assert "get_mode" not in call_names(sr)


def test_mode_failure_maps_like_other_stage_e_calls(sr: FakeSchemaRegistry, run: Callable) -> None:
    def fail(subject: str) -> str:
        raise SchemaRegistryUnavailable("x")
    sr.get_mode = fail  # type: ignore[method-assign]
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", messages.SR_UNREACHABLE)


# --- Warnings -------------------------------------------------------------------------


def test_level_changed_on_edit(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.levels["com.acme.Order"] = "BACKWARD"
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order", compatibility="FULL")
    assert run(request, sr) == ValidationResult(True, "Warning", (
        "Compatibility was checked using the current level 'BACKWARD', not the new level 'FULL'."))
    assert ("get_compatibility_level", "com.acme.Order") in sr.calls


def test_level_unchanged_on_edit(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.levels["com.acme.Order"] = "FULL"
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order", compatibility="FULL")
    assert run(request, sr) == ValidationResult(True, "Ok", "")


def test_no_level_call_on_create(sr: FakeSchemaRegistry, run: Callable) -> None:
    run(req("AVRO", "order", "com.acme.Order", compatibility="FULL"), sr)
    assert "get_compatibility_level" not in call_names(sr)


def test_same_level_unchanged_behaviour(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add("com.acme.Order", load("AVRO", "order"))
    sr.levels["com.acme.Order"] = "FULL"
    sr.verdict = CompatibilityVerdict(False, tuple(AVRO))
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order", compatibility="FULL")
    assert run(request, sr).validationType == "Error"
    names = call_names(sr)
    assert names.count("get_latest") == 1 and names.count("registered_version") == 1
    assert names.index("registered_version") < names.index("get_compatibility_level") < names.index("check_compatibility")


def test_level_and_schema_change_together_is_an_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add("com.acme.Order", '{"type":"record","name":"Order","namespace":"com.acme","fields":[]}')
    sr.levels["com.acme.Order"] = "NONE"
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order", compatibility="FULL")
    assert run(request, sr) == ValidationResult(False, "Error", messages.LEVEL_AND_SCHEMA_CHANGED.format(
        sr_level="NONE", compatibility="FULL"))
    assert "check_compatibility" not in call_names(sr)


def test_level_change_with_unchanged_schema_warns(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add("com.acme.Order", load("AVRO", "order"))
    sr.levels["com.acme.Order"] = "NONE"
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order", compatibility="FULL")
    assert run(request, sr) == ValidationResult(True, "Warning", messages.LEVEL_WARNING.format(
        sr_level="NONE", compatibility="FULL"))
    assert "check_compatibility" in call_names(sr)


def test_level_change_without_versions_is_not_blocked(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.levels["com.acme.Order"] = "NONE"
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order", compatibility="FULL")
    assert run(request, sr).validationType == "Warning"
    assert "registered_version" not in call_names(sr)
    assert "check_compatibility" in call_names(sr)


def test_no_registry_call_when_stages_a_to_d_have_errors(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add("com.acme.Order", load("AVRO", "order"))
    sr.levels["com.acme.Order"] = "NONE"
    request = req("AVRO", "order", "com.acme.Wrong", previous_name="com.acme.Wrong", compatibility="FULL")
    assert run(request, sr).validationType == "Error"
    assert sr.calls == []


@pytest.mark.parametrize("method", ["get_latest", "registered_version"])
@pytest.mark.parametrize("error, expected", [
    (SchemaRegistryUnavailable("x"), E3),
    (SchemaRegistryUnauthorized("x"), E4),
    (SchemaRegistryRejected("Invalid schema {..}, details: bad subject", 42201),
     "Schema Registry rejected the schema: bad subject"),
])
def test_level_change_lookup_failure_is_an_error(
    method: str, error: Exception, expected: str,
    sr: FakeSchemaRegistry, run: Callable, monkeypatch: pytest.MonkeyPatch
) -> None:
    sr.add("com.acme.Order", load("AVRO", "order"))
    sr.levels["com.acme.Order"] = "NONE"
    monkeypatch.setattr(sr, method, raiser(error))
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order", compatibility="FULL")
    assert run(request, sr) == ValidationResult(False, "Error", expected)
    assert "check_compatibility" not in call_names(sr)


@pytest.mark.parametrize("error, expected", [
    (SchemaRegistryUnavailable("x"), E3),
    (SchemaRegistryUnauthorized("x"), E4),
    (SchemaRegistryRejected("Invalid schema {..}, details: bad subject", 42201),
     "Schema Registry rejected the schema: bad subject"),
])
def test_level_lookup_failure_is_an_error(
    error: Exception, expected: str, sr: FakeSchemaRegistry, run: Callable, monkeypatch: pytest.MonkeyPatch
) -> None:
    sr.add("com.acme.Order", load("AVRO", "order"))
    monkeypatch.setattr(sr, "get_compatibility_level", raiser(error))
    request = req("AVRO", "order", "com.acme.Order", previous_name="com.acme.Order")
    assert run(request, sr) == ValidationResult(False, "Error", expected)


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


# --- Result assembly and robustness ---------------------------------------------------


def test_errors_joined_in_stage_order(sr: FakeSchemaRegistry, run: Callable) -> None:
    request = req("AVRO", "order", "com.acme.Wrong", compatibility="SIDEWAYS", existing_names=["COM.ACME.WRONG"])
    result = run(request, sr)
    assert result.message.split("\n") == [
        messages.UNKNOWN_COMPATIBILITY.format(x="SIDEWAYS"),
        messages.NAME_EXISTS.format(name="com.acme.Wrong"),
        messages.NAME_MISMATCH.format(expected_name="com.acme.Order"),
    ]


def test_local_errors_skip_sr_verdict(sr: FakeSchemaRegistry, run: Callable) -> None:
    schema = json.dumps({"type": "record", "name": "Order", "namespace": "com.acme",
                         "fields": [{"name": "id", "type": "string", "default": 5}]})
    result = run(req("AVRO", None, "com.acme.Order", schema=schema), sr)
    assert result.validationType == "Error"
    assert result.message.startswith("Invalid Avro schema: ")
    assert compat_calls(sr) == []


def test_never_raises(sr: FakeSchemaRegistry, run: Callable, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(ANALYSERS, "AVRO", raiser(RuntimeError("boom")))
    assert run(req("AVRO", "order", "com.acme.Order"), sr) == ValidationResult(
        False, "Error", "Internal validator error: boom")


def test_recursion_error_does_not_raise(
    sr: FakeSchemaRegistry, run: Callable, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(ANALYSERS, "JSON", raiser(RecursionError("too deep")))
    assert run(req("JSON", "order", "com.acme.Order"), sr) == ValidationResult(
        False, "Error", "Internal validator error: too deep")


def test_deeply_nested_schema_does_not_raise(sr: FakeSchemaRegistry, run: Callable) -> None:
    deep = '{"type": "object", "title": "com.acme.Order", "properties": {"a": ' * 5000
    schema = deep + '{"type": "string"}' + "}}" * 5000
    for schema_type in FORMATS:
        result = run(req(schema_type, None, "com.acme.Order", schema=schema), sr)
        assert result.validationType == "Error"


@pytest.mark.parametrize("error", [ValueError("odd"), SchemaRegistryError("odd")])
def test_unexpected_registry_exception_is_internal(
    error: Exception, sr: FakeSchemaRegistry, run: Callable
) -> None:
    sr.fail_with = error
    assert run(req("AVRO", "order", "com.acme.Order"), sr) == ValidationResult(
        False, "Error", "Internal validator error: odd")


def test_wrong_input_types_do_not_raise(sr: FakeSchemaRegistry, run: Callable) -> None:
    for request in (req("AVRO", "order", "com.acme.Order", schema=None),
                    req("AVRO", "order", "com.acme.Order", existing_names=None)):
        result = run(request, sr)
        assert result.valid is False
        assert result.validationType == "Error"


def test_failing_request_field_does_not_raise(sr: FakeSchemaRegistry, run: Callable) -> None:
    class Broken:
        name = "com.acme.Order"
        schema_type = "AVRO"

        @property
        def schema(self) -> str:
            raise RuntimeError("cannot read")

    assert run(Broken(), sr) == ValidationResult(False, "Error", "Internal validator error: cannot read")


def test_exception_with_failing_str_does_not_raise(
    sr: FakeSchemaRegistry, run: Callable, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Unprintable(Exception):
        def __str__(self) -> str:
            raise RuntimeError("no text")

    monkeypatch.setitem(ANALYSERS, "AVRO", raiser(Unprintable()))
    result = run(req("AVRO", "order", "com.acme.Order"), sr)
    assert result == ValidationResult(False, "Error", "Internal validator error: Unprintable")


def test_unanalysed_schema_without_errors_is_not_passed(
    sr: FakeSchemaRegistry, run: Callable, monkeypatch: pytest.MonkeyPatch,
) -> None:
    analysis = FormatAnalysis(None, set(), [])
    monkeypatch.setitem(ANALYSERS, "PROTOBUF", lambda *args: analysis)
    request = req("PROTOBUF", "order", "com.acme.Order")
    result = run(request, sr)
    assert result.validationType == "Error"
    assert result.message.startswith("Internal validator error: ")
    assert compat_calls(sr) == []


def test_analysers_cover_every_format() -> None:
    assert set(ANALYSERS) == set(FORMATS)


# Keep last: checks every result the tests above produced, and three of its own.
def test_result_invariant(sr: FakeSchemaRegistry, run: Callable, produced: list[ValidationResult]) -> None:
    sr.add("com.acme.Address", load("AVRO", "address"))
    run(req("AVRO", "order", "com.acme.Order"), sr)
    run(req("AVRO", "address", "com.acme.Address", previous_name="com.acme.Address"), sr)
    run(req("AVRO", "order", "com.acme.Wrong"), sr)
    assert {r.validationType for r in produced} == {"Ok", "Warning", "Error"}
    for result in produced:
        assert result.valid == (result.validationType != "Error"), result
        assert (result.message == "") == (result.validationType == "Ok"), result


# Stage E on an edit: the format, an older version, and the lookup (audit 2 F1, F3).
ORDER = "com.acme.Order"
ORDER_V1 = load("AVRO", "order")
ORDER_V2 = json.dumps({**json.loads(ORDER_V1), "fields": json.loads(ORDER_V1)["fields"] + [
    {"name": "note", "type": ["null", "string"], "default": None}]})


def _order_with_two_versions(sr: FakeSchemaRegistry) -> None:
    sr.add(ORDER, ORDER_V1)
    sr.add(ORDER, ORDER_V2)


def test_edit_identical_to_an_older_version_is_an_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    _order_with_two_versions(sr)
    request = req("AVRO", "order", ORDER, previous_name=ORDER)
    assert run(request, sr) == ValidationResult(False, "Error", messages.SCHEMA_IS_OLDER_VERSION.format(
        n=1, name=ORDER, latest=2))
    assert "check_compatibility" not in call_names(sr)


def test_older_version_with_a_level_change_is_the_older_version_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    _order_with_two_versions(sr)
    sr.levels[ORDER] = "NONE"
    request = req("AVRO", "order", ORDER, previous_name=ORDER, compatibility="FULL")
    assert run(request, sr) == ValidationResult(False, "Error", messages.SCHEMA_IS_OLDER_VERSION.format(
        n=1, name=ORDER, latest=2))
    assert "get_compatibility_level" not in call_names(sr)


def test_edit_identical_to_the_latest_warns_unchanged(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add(ORDER, ORDER_V1)
    sr.levels[ORDER] = "FULL"
    request = req("AVRO", "order", ORDER, previous_name=ORDER, compatibility="FULL")
    result = run(request, sr)
    assert result.validationType == "Warning"
    assert messages.SCHEMA_UNCHANGED.format(n=1, name=ORDER) in result.message
    assert messages.LEVEL_WARNING.format(sr_level="FULL", compatibility="FULL") not in result.message


def test_format_change_on_edit_is_an_error(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add(ORDER, ORDER_V1)
    sr.levels[ORDER] = "NONE"
    schema = json.dumps({"$schema": "http://json-schema.org/draft-07/schema#", "title": ORDER, "type": "object"})
    request = ValidationRequest(name=ORDER, schema_type="JSON", schema=schema, compatibility="NONE",
                                previous_name=ORDER, existing_names=[])
    assert run(request, sr) == ValidationResult(False, "Error", messages.FORMAT_CHANGED.format(
        name=ORDER, registered="AVRO", requested="JSON"))
    assert "registered_version" not in call_names(sr)
    assert "get_compatibility_level" not in call_names(sr)


def test_edit_reads_latest_and_looks_up_once(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add(ORDER, ORDER_V2)
    request = req("AVRO", "order", ORDER, previous_name=ORDER)
    run(request, sr)
    names = call_names(sr)
    assert names.count("get_latest") == 1 and names.count("registered_version") == 1
    assert names.index("get_latest") < names.index("registered_version") < names.index("check_compatibility")


def test_create_makes_no_lookup(sr: FakeSchemaRegistry, run: Callable) -> None:
    run(req("AVRO", "order", ORDER), sr)
    assert ("get_latest", ORDER) not in sr.calls
    assert "registered_version" not in call_names(sr)


def test_older_version_lookup_failure_is_unreachable(sr: FakeSchemaRegistry, run: Callable) -> None:
    sr.add(ORDER, ORDER_V2)
    sr.fail_only("registered_version", SchemaRegistryUnavailable("x"))
    request = req("AVRO", "order", ORDER, previous_name=ORDER)
    assert run(request, sr) == ValidationResult(False, "Error", messages.SR_UNREACHABLE)


def test_kind_warning_comes_first(sr: FakeSchemaRegistry, run: Callable) -> None:
    color = json.dumps({"type": "enum", "name": "Color", "namespace": "t", "symbols": ["RED"]})
    sr.add("t.Color", color)
    sr.levels["t.Color"] = "BACKWARD"
    request = req("AVRO", None, "t.Color", schema=color, previous_name="t.Color")
    assert run(request, sr) == ValidationResult(True, "Warning", messages.AVRO_NOT_A_MESSAGE.format(
        kind="enum") + "\n" + messages.SCHEMA_UNCHANGED.format(n=1, name="t.Color"))


# One deadline for the whole validation (audit 2 F6).

def _edit_request() -> ValidationRequest:
    return req("AVRO", "order", ORDER, previous_name=ORDER)


def test_total_deadline_returns_unreachable(sr: FakeSchemaRegistry) -> None:
    sr.add(ORDER, ORDER_V2)
    sr.delay_seconds = 0.2
    started = time.monotonic()
    result = validate(_edit_request(), sr, ValidatorConfig(total_timeout_seconds=0.3))
    assert result == ValidationResult(False, "Error", messages.SR_UNREACHABLE)
    assert time.monotonic() - started < 0.8


def test_fast_validation_is_unchanged_by_the_deadline(sr: FakeSchemaRegistry) -> None:
    sr.add(ORDER, ORDER_V2)
    request = _edit_request()
    assert (validate(request, sr, ValidatorConfig(total_timeout_seconds=0.3))
            == validate(request, sr, cfg))


def test_exception_is_still_internal_error_under_the_deadline(sr: FakeSchemaRegistry) -> None:
    sr.add(ORDER, ORDER_V2)
    sr.fail_only("get_latest", RuntimeError("boom"))
    result = validate(_edit_request(), sr, ValidatorConfig(total_timeout_seconds=0.3))
    assert result == ValidationResult(False, "Error", messages.INTERNAL_ERROR.format(err="boom"))


def test_header_drip_is_bounded() -> None:
    # The client's own limit (5 s) is longer than the validation's: the total deadline answers first.
    with LocalServer(drip(b"HTTP/1.1 200 OK\r\nX-A: ")) as server:
        client = HttpSchemaRegistryClient(server.url, "u", "p", timeout_seconds=5)
        started = time.monotonic()
        result = validate(req("AVRO", "order", ORDER, previous_name=ORDER), client,
                          ValidatorConfig(total_timeout_seconds=1))
        elapsed = time.monotonic() - started
    assert result == ValidationResult(False, "Error", messages.SR_UNREACHABLE)
    assert elapsed < 1.5


def test_thread_start_failure_is_internal_error(sr: FakeSchemaRegistry, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(self: threading.Thread) -> None:
        raise RuntimeError("can't start new thread")
    monkeypatch.setattr(threading.Thread, "start", refuse)
    result = validate(_edit_request(), sr, cfg)
    assert result == ValidationResult(
        False, "Error", messages.INTERNAL_ERROR.format(err="can't start new thread"))


def test_nan_total_timeout_is_refused_at_construction() -> None:
    with pytest.raises(ValidationError):
        ValidatorConfig(total_timeout_seconds=float("nan"))


def test_numeric_text_total_timeout_is_coerced(sr: FakeSchemaRegistry) -> None:
    config = ValidatorConfig(total_timeout_seconds="30")  # type: ignore[arg-type]
    assert config.total_timeout_seconds == 30.0
    assert validate(_edit_request(), sr, config).validationType != "Error"


def test_unusable_total_timeout_is_internal_error(sr: FakeSchemaRegistry) -> None:
    config = ValidatorConfig.model_construct(total_timeout_seconds=float("nan"))
    result = validate(_edit_request(), sr, config)
    assert result.validationType == "Error"
    assert result.message.startswith("Internal validator error: ")


def test_abandoned_worker_stops_calling_the_registry(sr: FakeSchemaRegistry) -> None:
    sr.add(ORDER, ORDER_V2)
    sr.delay_seconds = 0.2
    validate(_edit_request(), sr, ValidatorConfig(total_timeout_seconds=0.3))
    at_return = len(sr.calls)
    time.sleep(0.6)
    assert len(sr.calls) <= at_return + 1


# The worker thread: its own stack size and the caller's context (final review I1, I2).

_SMALL_DEFAULT_STACK = """
import json, threading
threading.stack_size(128 * 1024)
from schema_validator import ValidationRequest, ValidatorConfig, validate
from schema_validator.formats._depth import json_depth
from tests.fake_sr import FakeSchemaRegistry
node = {"type": "string", "enum": ["x"]}
for _ in range(30):
    node = {"type": "object", "properties": {"p": node}}
d = {"$schema": "http://json-schema.org/draft-07/schema#", "title": "a.B", "type": "object", "properties": {"p": node}}
assert json_depth(d, 1000) == 64
request = ValidationRequest(name="a.B", schema_type="JSON", schema=json.dumps(d), compatibility="BACKWARD",
                            previous_name=None, existing_names=[])
result = validate(request, FakeSchemaRegistry(), ValidatorConfig())
print(result.validationType, threading.stack_size())
"""


def test_default_depth_json_passes_with_a_small_default_thread_stack() -> None:
    # musl (Alpine) gives threads 128 KB by default; the worker must not inherit it. A crash
    # would take pytest down, so this runs in a child process (which also restores the default).
    child = subprocess.run([sys.executable, "-c", _SMALL_DEFAULT_STACK], cwd=Path(__file__).parent.parent,
                           capture_output=True, text=True, timeout=60)
    assert (child.returncode, child.stdout, child.stderr) == (0, f"Ok {128 * 1024}\n", "")


def test_worker_stack_is_set_and_restored(sr: FakeSchemaRegistry, monkeypatch: pytest.MonkeyPatch) -> None:
    sizes: list[int] = []
    real = threading.stack_size

    def record(*size: int) -> int:
        sizes.extend(size)
        return real(*size)
    monkeypatch.setattr(threading, "stack_size", record)
    before = real()
    assert validate(_edit_request(), sr, cfg).validationType == "Ok"
    assert sizes == [16 << 20, before]
    assert real() == before


@pytest.mark.parametrize("error", [ValueError("size not valid"), RuntimeError("setting stack size not supported")])
def test_unsupported_stack_size_falls_back_to_the_default(
    error: Exception, sr: FakeSchemaRegistry, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(threading, "stack_size", raiser(error))
    assert validate(_edit_request(), sr, cfg) == validate(_edit_request(), FakeSchemaRegistry(), cfg)
    assert validate(_edit_request(), sr, cfg).validationType == "Ok"


_CALLER = contextvars.ContextVar("caller", default="unset")


def test_worker_sees_the_callers_context(sr: FakeSchemaRegistry) -> None:
    seen: list[str] = []
    check = sr.check_compatibility

    def reading(*args: Any, **kwargs: Any) -> Any:
        seen.append(_CALLER.get())
        return check(*args, **kwargs)
    sr.check_compatibility = reading  # type: ignore[method-assign]
    token = _CALLER.set("request-42")
    try:
        assert validate(_edit_request(), sr, cfg).validationType == "Ok"
    finally:
        _CALLER.reset(token)
    assert seen == ["request-42"]


@pytest.mark.parametrize("schema_type, schema, shown", [
    # jsonschema's message quotes the value, a lone surrogate from a "\ud800" escape
    ("JSON", r'{"$schema": "http://json-schema.org/draft-07/schema#", "title": "com.acme.Order",'
             r' "type": "object", "minLength": "\ud800"}',
     'Invalid JSON schema: "\\ud800" is not of type \'integer\' (at /minLength)'),
    # fastavro's message holds str() of the default value
    ("AVRO", r'{"type": "record", "name": "Order", "namespace": "com.acme",'
             r' "fields": [{"name": "a", "type": "int", "default": "\ud800"}]}',
     "Invalid Avro schema: Default value <\\ud800> must match schema type: int"),
])
def test_message_with_a_lone_surrogate_is_utf8(schema_type: str, schema: str, shown: str) -> None:
    # Final review of audit 3: a message must always encode as UTF-8; a lone surrogate is
    # written as its backslash escape.
    result = validate(req(schema_type, None, "com.acme.Order", schema=schema), FakeSchemaRegistry(), cfg)
    assert result.message.encode("utf-8")
    assert result.message == shown
