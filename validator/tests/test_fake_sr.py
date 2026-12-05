import pytest

from schema_validator.models import DEFAULT_BUILTIN_PROTO_IMPORTS, DEFAULT_JSON_DRAFTS
from schema_validator.sr_client import (
    CompatibilityVerdict,
    SchemaRegistryUnavailable,
)
from tests.fake_sr import FakeSchemaRegistry


def test_add_returns_increasing_versions():
    sr = FakeSchemaRegistry()
    assert sr.add("s", "a") == 1
    assert sr.add("s", "b") == 2


def test_get_latest_returns_last_version_with_type():
    sr = FakeSchemaRegistry()
    sr.add("s", "a")
    sr.add("s", "b", "PROTOBUF")
    latest = sr.get_latest("s")
    assert (latest.version, latest.schema, latest.schema_type) == (2, "b", "PROTOBUF")


def test_missing_returns_none():
    sr = FakeSchemaRegistry()
    sr.add("s", "a")
    assert sr.get_latest("missing") is None


def test_compatibility_level_defaults_to_backward():
    sr = FakeSchemaRegistry()
    assert sr.get_compatibility_level("s") == "BACKWARD"
    sr.levels["s"] = "FULL"
    assert sr.get_compatibility_level("s") == "FULL"


def test_mode_defaults_to_readwrite_then_global_then_subject():
    sr = FakeSchemaRegistry()
    assert sr.get_mode("s") == "READWRITE"
    sr.global_mode = "READONLY"
    assert sr.get_mode("s") == "READONLY"
    sr.modes["s"] = "READWRITE"
    assert sr.get_mode("s") == "READWRITE"
    assert sr.calls[-1] == ("get_mode", "s")


def test_check_compatibility_returns_verdict_and_records_call():
    sr = FakeSchemaRegistry()
    assert sr.check_compatibility("s", "t", "AVRO") == CompatibilityVerdict(True)
    sr.verdict = CompatibilityVerdict(False, ("bad",))
    assert sr.check_compatibility("s", "t", "AVRO").messages == ("bad",)
    assert sr.calls[-1] == ("check_compatibility", "s", "t", "AVRO")


def test_fail_with_raises_from_every_method():
    sr = FakeSchemaRegistry()
    sr.fail_with = SchemaRegistryUnavailable("x")
    for call in (
        lambda: sr.get_latest("s"),
        lambda: sr.get_compatibility_level("s"),
        lambda: sr.get_mode("s"),
        lambda: sr.check_compatibility("s", "t", "AVRO"),
        lambda: sr.registered_version("s", "t", "AVRO"),
    ):
        with pytest.raises(SchemaRegistryUnavailable):
            call()


def test_default_constants_sizes():
    assert len(DEFAULT_BUILTIN_PROTO_IMPORTS) == 29
    assert len(DEFAULT_JSON_DRAFTS) == 5


def test_fail_only_raises_from_the_named_method_alone():
    sr = FakeSchemaRegistry()
    sr.fail_only("registered_version", SchemaRegistryUnavailable("x"))
    assert sr.get_latest("s") is None
    with pytest.raises(SchemaRegistryUnavailable):
        sr.registered_version("s", "t", "AVRO")


def test_registered_version_matches_text_and_type():
    sr = FakeSchemaRegistry()
    sr.add("s", "a")
    sr.add("s", "b", "PROTOBUF")
    assert sr.registered_version("s", "a", "AVRO") == 1
    assert sr.registered_version("s", "b", "PROTOBUF") == 2
    assert sr.registered_version("s", "b", "AVRO") is None
    assert sr.calls[-1] == ("registered_version", "s", "b", "AVRO")
