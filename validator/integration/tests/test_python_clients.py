"""Real confluent-kafka producers look up the subject `validate` accepts (spec §10a items 2 and 3).

Each case: `validate` accepts the name; the serializer (RecordNameStrategy,
auto.register.schemas=False, use.latest.version=True) fails with
"Subject '<name>' not found" until that name is registered; after registration it
serializes and the bytes are produced to Kafka.
"""
from __future__ import annotations

import importlib
import json
import re
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType

import fastavro
import pytest
from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.schema_registry import (
    Schema,
    SchemaRegistryClient,
    SchemaRegistryError,
    record_subject_name_strategy,
)
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from jsonschema.exceptions import SchemaError
from jsonschema.validators import Draft202012Validator, validator_for

from schema_validator import (
    messages,
    HttpSchemaRegistryClient,
    ValidationRequest,
    ValidationResult,
    ValidatorConfig,
    validate,
)

TOPIC = "validator-it-clients"
CONF = {
    "auto.register.schemas": False,
    "use.latest.version": True,
    "subject.name.strategy": record_subject_name_strategy,
}
PROTO_CONF = CONF | {"use.deprecated.format": False}
CTX = SerializationContext(TOPIC, MessageField.VALUE)
DRAFT_07 = "http://json-schema.org/draft-07/schema#"

Serializer = Callable[[object, SerializationContext], bytes | None]

# (status code, parsed JSON body or raw text), from the conftest fixtures
Response = tuple[int, object]
Register = Callable[..., Response]


@pytest.fixture
def ck_client(config: ValidatorConfig) -> SchemaRegistryClient:
    return SchemaRegistryClient({"url": config.sr_url})


@pytest.fixture(scope="module")
def producer(kafka_bootstrap: str) -> Iterator[Producer]:
    p = Producer({"bootstrap.servers": kafka_bootstrap})
    yield p
    p.flush(10)


def produce(producer: Producer, data: bytes) -> None:
    """Produce one message and wait for the broker to acknowledge it."""
    errors: list[KafkaError | None] = []

    def on_delivery(err: KafkaError | None, _msg: Message) -> None:
        errors.append(err)

    producer.produce(TOPIC, value=data, on_delivery=on_delivery)
    producer.flush(15)
    assert errors == [None]


def accepted_name(name: str, schema_type: str, schema: str, config: ValidatorConfig) -> str:
    """Validate a create; the request's name is the one `validate` accepts."""
    request = ValidationRequest(
        name=name, schema_type=schema_type, schema=schema, compatibility="BACKWARD",
        previous_name=None, existing_names=[],
    )
    result = validate(request, HttpSchemaRegistryClient.from_config(config), config)
    assert result.valid, result.message
    return name


def check_client(
    serializer: Serializer,
    value: object,
    name: str,
    register_main: Callable[[], None],
    producer: Producer,
) -> None:
    """Before registration the serializer looks up `name`; after it, it serializes and produces."""
    with pytest.raises(SchemaRegistryError, match=re.escape(f"Subject '{name}' not found")):
        serializer(value, CTX)

    register_main()

    data = serializer(value, CTX)
    assert isinstance(data, bytes) and data
    produce(producer, data)


def registrar(
    register: Register,
    subject: str,
    schema: str,
    schema_type: str,
) -> Callable[[], None]:
    def run() -> None:
        status, body = register(subject, schema, schema_type)
        assert status == 200, body
    return run


# AVRO

def test_avro_simple(
    ck_client: SchemaRegistryClient,
    register: Register,
    producer: Producer,
    config: ValidatorConfig,
    ns: str,
) -> None:
    schema = json.dumps({"type": "record", "name": "Order", "namespace": ns,
                         "fields": [{"name": "id", "type": "string"}]})
    name = accepted_name(f"{ns}.Order", "AVRO", schema, config)

    check_client(AvroSerializer(ck_client, schema, conf=CONF), {"id": "1"}, name,
                 registrar(register, name, schema, "AVRO"), producer)


def test_avro_dotted_name_wins_over_namespace(
    ck_client: SchemaRegistryClient,
    register: Register,
    producer: Producer,
    config: ValidatorConfig,
    ns: str,
) -> None:
    schema = json.dumps({"type": "record", "name": f"{ns}.real.Dotted", "namespace": "ignored.ns",
                         "fields": [{"name": "id", "type": "string"}]})
    name = accepted_name(f"{ns}.real.Dotted", "AVRO", schema, config)

    check_client(AvroSerializer(ck_client, schema, conf=CONF), {"id": "1"}, name,
                 registrar(register, name, schema, "AVRO"), producer)


# JSON

def test_json_simple(
    ck_client: SchemaRegistryClient,
    register: Register,
    producer: Producer,
    config: ValidatorConfig,
    ns: str,
) -> None:
    schema = json.dumps({"$schema": DRAFT_07, "title": f"{ns}.Order", "type": "object",
                         "properties": {"id": {"type": "string"}}, "required": ["id"]})
    name = accepted_name(f"{ns}.Order", "JSON", schema, config)

    check_client(JSONSerializer(schema, ck_client, conf=CONF), {"id": "1"}, name,
                 registrar(register, name, schema, "JSON"), producer)


def validated(name: str, schema: str, config: ValidatorConfig) -> ValidationResult:
    request = ValidationRequest(
        name=name, schema_type="JSON", schema=schema, compatibility="BACKWARD",
        previous_name=None, existing_names=[],
    )
    return validate(request, HttpSchemaRegistryClient.from_config(config), config)


def test_json_nested_id_is_rejected(
    ck_client: SchemaRegistryClient, register: Register, config: ValidatorConfig, ns: str,
) -> None:
    # A nested $id was once treated as internal. Only the top level may have one now.
    schema = json.dumps({"$schema": DRAFT_07, "$id": "https://acme.example/o5.json", "title": f"{ns}.O5",
                         "type": "object",
                         "definitions": {"x": {"$id": "https://acme.example/x.json", "type": "string"}},
                         "properties": {"x": {"$ref": "https://acme.example/x.json"}}})
    result = validated(f"{ns}.O5", schema, config)
    assert result.validationType == "Error"
    assert result.message == messages.JSON_NESTED_ID.format(kw="$id", paths="'/definitions/x'")


def test_json_id_under_a_keyword_the_draft_does_not_know_is_rejected(
    ck_client: SchemaRegistryClient, register: Register, config: ValidatorConfig, ns: str,
) -> None:
    # Draft-07 has "definitions", not "$defs", so the Python client (referencing) never registers
    # the $id under "$defs" and cannot resolve a $ref to it. The validator rejects the nested $id.
    target = "https://acme.example/a.json"
    schema = json.dumps({"$schema": DRAFT_07, "$id": "https://acme.example/o.json", "title": f"{ns}.OD",
                         "type": "object", "$defs": {"A": {"$id": target, "type": "string"}},
                         "properties": {"p": {"$ref": target}}})
    result = validated(f"{ns}.OD", schema, config)
    assert result.validationType == "Error"
    assert result.message == messages.JSON_NESTED_ID.format(kw="$id", paths="'/$defs/A'")

    # The registry accepts the schema; the serializer cannot use it.
    registrar(register, f"{ns}.OD", schema, "JSON")()
    with pytest.raises(Exception, match=f"Unresolvable: {re.escape(target)}"):
        JSONSerializer(schema, ck_client, conf=CONF)({"p": "x"}, CTX)


def test_json_without_schema_keyword_is_rejected(
    ck_client: SchemaRegistryClient, register: Register, config: ValidatorConfig, ns: str,
) -> None:
    # Audit issue 3: Confluent reads it as draft-07, the Python serializer as 2020-12, where the
    # array form of "items" is not a schema.
    schema = json.dumps({"title": f"{ns}.NoDraft", "type": "object",
                         "properties": {"t": {"type": "array", "items": [{"type": "string"}]}}})
    result = validated(f"{ns}.NoDraft", schema, config)
    assert result.validationType == "Error"
    assert result.message == messages.JSON_SCHEMA_MISSING

    registrar(register, f"{ns}.NoDraft", schema, "JSON")()
    with pytest.raises(SchemaError):
        JSONSerializer(schema, ck_client, conf=CONF)({"t": ["a"]}, CTX)


def test_json_nested_schema_keyword_is_rejected(config: ValidatorConfig, ns: str) -> None:
    # Audit issue 2: the nested $schema moves the Python client to draft-07 for that subtree,
    # where the nested $id beside a $ref is ignored. The serializer evidence used a reference;
    # without references the validator's verdict is what remains to check here.
    schema = json.dumps({
        "$schema": "https://json-schema.org/draft/2020-12/schema", "$id": "https://acme.example/o.json",
        "title": f"{ns}.Nested", "type": "object",
        "properties": {"p": {"$schema": DRAFT_07, "properties": {
            "t": {"$id": "https://acme.example/sub/", "$ref": "a.json"}}}}})
    result = validated(f"{ns}.Nested", schema, config)
    assert result.validationType == "Error"
    assert result.message == (
        messages.JSON_NESTED_ID.format(kw="$id", paths="'/properties/p/properties/t'") + "\n"
        + messages.JSON_NESTED_SCHEMA.format(paths="'/properties/p'"))


def test_json_root_id_beside_root_ref_in_draft07_is_rejected(config: ValidatorConfig, ns: str) -> None:
    # The claim behind JSON_ROOT_ID_WITH_REF: in draft-07 the root "$id" next to the root "$ref" is
    # ignored, so a relative "$ref" below it is not resolved against that "$id". The serializer
    # evidence used a reference; the validator's verdict is what remains to check here.
    schema = json.dumps({
        "$schema": DRAFT_07, "$id": "https://acme.example/o.json", "title": f"{ns}.RootA", "type": "object",
        "$ref": "#/definitions/O",
        "definitions": {"O": {"type": "object", "properties": {"a": {"$ref": "a.json"}}}}})
    result = validated(f"{ns}.RootA", schema, config)
    assert result.validationType == "Error"
    assert result.message == messages.JSON_ROOT_ID_WITH_REF.format(kw="$id")


def test_json_deeper_than_the_python_client_can_check_is_rejected(
    ck_client: SchemaRegistryClient, register: Register, config: ValidatorConfig, ns: str,
) -> None:
    # Depth 603: 300 nested "properties" levels. The registry accepts it; jsonschema's check_schema,
    # which the Python serializer runs, overflows the stack.
    node: dict[str, object] = {"type": "string"}
    for _ in range(300):
        node = {"type": "object", "properties": {"p": node}}
    schema = json.dumps({"$schema": DRAFT_07, "title": f"{ns}.Deep", "type": "object", "properties": {"p": node}})
    result = validated(f"{ns}.Deep", schema, config)
    assert result.validationType == "Error"
    assert result.message == messages.SCHEMA_TOO_DEEP.format(max=config.max_nesting_depth)

    status, body = register(f"{ns}.Deep", schema, "JSON")
    assert status == 200, body
    with pytest.raises(RecursionError):
        JSONSerializer(schema, ck_client, conf=CONF)({}, CTX)


def test_python_client_reads_https_draft07_as_2020_12(config: ValidatorConfig, ns: str) -> None:
    # jsonschema does not know the https spelling of draft-07: it validates with 2020-12 and warns
    # that this will become an error. That is why the validator rejects it (JSON_DRAFT).
    draft = "https://json-schema.org/draft-07/schema#"
    with pytest.warns(DeprecationWarning, match="metaschema specified by \\$schema was not found"):
        assert validator_for({"$schema": draft}) is Draft202012Validator
    schema = json.dumps({"$schema": draft, "title": f"{ns}.H7", "type": "object"})
    result = validated(f"{ns}.H7", schema, config)
    assert not result.valid
    assert result.message == f"Unsupported JSON Schema draft '{draft}'."


# PROTOBUF

def compile_proto(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    files: dict[str, str],
) -> dict[str, ModuleType]:
    """Generate Python classes with protoc; returns the module of each file, by path."""
    for path, text in files.items():
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)
    subprocess.run([sys.executable, "-m", "grpc_tools.protoc", f"-I{tmp_path}", f"--python_out={tmp_path}",
                    *files], check=True, capture_output=True)
    monkeypatch.syspath_prepend(str(tmp_path))
    return {path: importlib.import_module(path.removesuffix(".proto").replace("/", ".") + "_pb2")
            for path in files}


def test_protobuf_simple(
    ck_client: SchemaRegistryClient,
    register: Register,
    producer: Producer,
    config: ValidatorConfig,
    ns: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = f'syntax = "proto3";\npackage {ns};\nmessage Order {{ string id = 1; }}\n'
    name = accepted_name(f"{ns}.Order", "PROTOBUF", schema, config)
    order = compile_proto(tmp_path, monkeypatch, {f"{ns}/Order.proto": schema})[f"{ns}/Order.proto"].Order

    check_client(ProtobufSerializer(order, ck_client, PROTO_CONF), order(id="1"), name,
                 registrar(register, name, schema, "PROTOBUF"), producer)


def test_protobuf_builtin_import(
    ck_client: SchemaRegistryClient,
    register: Register,
    producer: Producer,
    config: ValidatorConfig,
    ns: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = (f'syntax = "proto3";\npackage {ns};\nimport "google/protobuf/timestamp.proto";\n'
              f'message Stamped {{ google.protobuf.Timestamp at = 1; }}\n')
    name = accepted_name(f"{ns}.Stamped", "PROTOBUF", schema, config)
    stamped = compile_proto(tmp_path, monkeypatch, {f"{ns}/Stamped.proto": schema})[f"{ns}/Stamped.proto"].Stamped

    check_client(ProtobufSerializer(stamped, ck_client, PROTO_CONF), stamped(), name,
                 registrar(register, name, schema, "PROTOBUF"), producer)


