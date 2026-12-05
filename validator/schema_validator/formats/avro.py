"""Stage B for Avro (spec section 5.1)."""
from __future__ import annotations

import json
import re
from typing import Any

import fastavro
from fastavro.schema import SchemaParseException, UnknownType

from schema_validator import messages
from schema_validator.formats._avro_defaults import default_errors
from schema_validator.formats._depth import json_depth
from schema_validator._text import json_values, shorten
from schema_validator.models import FormatAnalysis, ValidatorConfig

# Type strings that are not names: primitives and complex-type keywords.
# The most characters of a parser's own text that go into one message.
_ERR_LIMIT = 1000
_BUILTIN_TYPES = frozenset(
    {"null", "boolean", "int", "long", "float", "double", "bytes", "string",
     "record", "enum", "fixed", "array", "map"}
)
_NAMED_TYPES = frozenset({"record", "enum", "fixed"})
# What the walk treats as defining a name: a nested "error" is a record to Java and fastavro.
# It is not allowed at the top level (_NAMED_TYPES above).
_WALK_NAMED_TYPES = _NAMED_TYPES | {"error"}
# The Avro spec's name: each dotted part is an ASCII letter or underscore, then letters, digits, underscores.
_NAME_PARTS = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")


def analyse(schema_text: str, config: ValidatorConfig) -> FormatAnalysis:
    """Steps 1 to 9 of spec 5.1."""
    # Step 1
    try:
        schema = json.loads(schema_text)
    except RecursionError:
        return FormatAnalysis(None, None, [messages.SCHEMA_TOO_DEEP.format(max=config.max_nesting_depth)])
    except ValueError as e:
        return FormatAnalysis(None, None, [messages.NOT_JSON.format(err=e)])
    if json_depth(schema, config.max_nesting_depth) > config.max_nesting_depth:
        return FormatAnalysis(None, None, [messages.SCHEMA_TOO_DEEP.format(max=config.max_nesting_depth)])

    # Step 2
    if not isinstance(schema, dict) or not isinstance(schema.get("type"), str) or schema["type"] not in _NAMED_TYPES:
        return FormatAnalysis(None, None, [messages.AVRO_TOP_LEVEL])

    errors: list[str] = []
    expected_name: str | None = None
    # Under RecordNameStrategy a message is a record; an enum or fixed was useful only as a reference.
    if schema["type"] != "record":
        errors.append(messages.AVRO_NOT_A_RECORD.format(kind=schema["type"]))

    # Steps 3 to 5. A name that is not a string is left to fastavro (step 7).
    name = schema.get("name")
    if isinstance(name, str):
        full_name = _full_name(name, _own_namespace(schema, None))
        if not _well_formed(full_name):
            errors.append(messages.AVRO_NAMESPACE)
        elif not _NAME_PARTS.fullmatch(full_name):
            errors.append(messages.AVRO_NAME_CHARS.format(name=full_name))
        else:
            expected_name = full_name

    # Step 6. A used name the text does not define comes from another Schema, which cannot be used.
    # An unqualified name resolves against the enclosing namespace only: fastavro has no
    # null-namespace fallback, so a schema relying on it does not parse in Python clients.
    defined, used, nested_errors = _names(schema)
    errors.extend(nested_errors)
    unresolved = used - defined
    errors.extend(messages.AVRO_UNDEFINED_TYPE.format(name=name) for name in sorted(unresolved))

    # Step 7. With a nested-namespace error the walk and fastavro name that type
    # differently, so fastavro not finding a defined name is already explained.
    error, parsed, named = _parse_error(schema, defined, unresolved, explained=bool(nested_errors))
    if error is not None:
        errors.append(messages.AVRO_INVALID.format(err=shorten(json_values(error), _ERR_LIMIT)))
    elif not isinstance(name, str):
        # fastavro lets a list or dict through as a name, or stopped before looking at it.
        errors.append(messages.AVRO_INVALID.format(err=f'the {schema["type"]} "name" must be a string'))
    elif parsed is not None:
        # Step 8: only when fastavro accepted the whole schema (not when it stopped early).
        errors.extend(default_errors(parsed, named))
        # Step 9: an enum with no symbols. fastavro and the registry accept it, but a field
        # of it can hold no value, so no producer can send the record.
        errors.extend(
            messages.AVRO_ENUM_NO_SYMBOLS.format(name=name)
            for name in sorted(defined)
            if isinstance(named.get(name), dict) and named[name].get("type") == "enum"
            and not named[name].get("symbols")
        )

    return FormatAnalysis(expected_name, set(), errors)


def _own_namespace(named_type: dict[str, Any], enclosing: str | None) -> str | None:
    """The namespace a named type declares, or the enclosing one. "" means no namespace."""
    namespace = named_type.get("namespace")
    if isinstance(namespace, str):
        return namespace or None
    return enclosing


def _full_name(name: str, namespace: str | None) -> str:
    if "." in name or not namespace:
        return name
    return f"{namespace}.{name}"


def _well_formed(full_name: str) -> bool:
    """A full name with a namespace and no empty dotted part (not "Order", ".Order", "com..Order")."""
    parts = full_name.split(".")
    return len(parts) > 1 and all(parts)


def _names(schema: Any) -> tuple[set[str], set[str], list[str]]:
    """The full names a text defines, the full names it uses in type positions, and
    one error (in document order) for every nested named type that ends up without a
    usable namespace although the type enclosing it has one."""
    defined: set[str] = set()
    used: set[str] = set()
    nested_errors: list[str] = []
    # Each entry is a value in a type position and the namespace enclosing it.
    # Children are pushed in reverse, so the stack pops them in document order.
    pending: list[tuple[Any, str | None]] = [(schema, None)]
    while pending:
        node, namespace = pending.pop()
        if isinstance(node, str):
            if node not in _BUILTIN_TYPES:
                used.add(_full_name(node, namespace))
        elif isinstance(node, list):
            pending.extend((member, namespace) for member in reversed(node))
        elif isinstance(node, dict):
            kind = node.get("type")
            # `kind` may be a list or dict (pushed back below), so test str before hashing.
            if isinstance(kind, str) and kind in _WALK_NAMED_TYPES:
                name = node.get("name")
                inner = namespace
                if isinstance(name, str):
                    full = _full_name(name, _own_namespace(node, namespace))
                    defined.add(full)
                    inner = full.rpartition(".")[0] or None
                    # The root is step 4's; under a root without a namespace a plain
                    # name is only inheriting the gap, which step 4 already reports.
                    if node is not schema:
                        own = node.get("namespace")
                        if "." in name:
                            if not _well_formed(name):
                                nested_errors.append(messages.AVRO_NESTED_NAME.format(name=name))
                            elif not _NAME_PARTS.fullmatch(name):
                                nested_errors.append(messages.AVRO_NAME_CHARS.format(name=name))
                        elif namespace and (not _well_formed(full) or (own is not None or "namespace" in node)
                                            and not isinstance(own, str)):
                            # "", a malformed namespace, or one that is not a string: Java Avro
                            # inherits the enclosing namespace for null, fastavro uses none.
                            nested_errors.append(messages.AVRO_NESTED_NAMESPACE.format(name=name))
                            # The name it gets once the entry is removed, so that a bare use of it
                            # is local and the undefined-type error does not repeat this one.
                            defined.add(f"{namespace}.{name}")
                        elif not _NAME_PARTS.fullmatch(full):
                            nested_errors.append(messages.AVRO_NAME_CHARS.format(name=full))
                fields = node.get("fields") if kind in ("record", "error") else None
                if isinstance(fields, list):
                    pending.extend(
                        (f["type"], inner) for f in reversed(fields) if isinstance(f, dict) and "type" in f
                    )
            elif kind == "array":
                if "items" in node:
                    pending.append((node["items"], namespace))
            elif kind == "map":
                if "values" in node:
                    pending.append((node["values"], namespace))
            elif kind is not None:
                pending.append((kind, namespace))
    return defined, used, nested_errors


def _parse_error(
    schema: dict[str, Any], defined: set[str], unresolved: set[str], explained: bool = False,
) -> tuple[str | None, dict[str, Any] | None, dict[str, Any]]:
    """fastavro's error for the schema (None if there is none to report), fastavro's parsed
    schema (None if it did not parse) and the named types.

    `defined` are the names the text defines and `unresolved` the used names the walk
    found no definition for. fastavro stops at the first unknown type, so after one the
    rest of the schema is not checked: it is let through only because the undefined-type
    error already rejects the schema.
    """
    named: dict[str, Any] = {}
    try:
        parsed = fastavro.parse_schema(schema, named_schemas=named)
    except UnknownType as e:
        # Caught first: it is not a SchemaParseException.
        return _unknown_type_error(e, defined, unresolved, explained), None, named
    except KeyError as e:
        # A type without a required entry: {"type": "array"} has no "items".
        error = f"a type is missing its {e.args[0]!r} entry" if e.args else "a type is missing an entry"
        return error, None, named
    except SchemaParseException as e:
        return str(e), None, named
    except Exception:
        # TypeError, ValueError etc. on malformed schemas: their text is Python internals.
        return messages.AVRO_WRONG_KIND, None, named
    return None, parsed, named


def _unknown_type_error(
    e: UnknownType, defined: set[str], unresolved: set[str], explained: bool
) -> str | None:
    """The error for fastavro's UnknownType, or None when another step explains it."""
    name = e.name
    while isinstance(name, dict):  # fastavro gives {"type": "X"} for a wrapped name
        name = name.get("type")
    if isinstance(name, str) and name in unresolved:
        return None  # The undefined-type error (step 6) explains it.
    if isinstance(e.name, dict) and isinstance(name, str):
        # The registry resolves a wrapped name; fastavro (Python clients) does not.
        return f"write the type '{name}' as a plain string, not as {{\"type\": \"{name}\"}}"
    if isinstance(name, str) and name in defined:
        if explained:
            return None
        return f"type '{name}' is used before it is defined"
    # The walk took this name as provided, so nothing else would report the stop.
    return f"unknown type {name!r}" if isinstance(name, str) else f"unknown type {e.name!r}"
