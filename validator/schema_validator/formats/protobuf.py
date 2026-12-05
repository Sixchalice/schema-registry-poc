"""Stage B for Protobuf (spec section 5.3)."""
from __future__ import annotations

import importlib.resources
import os
import re
import subprocess
import tempfile
from pathlib import Path

from google.protobuf import descriptor_pb2
from google.protobuf.message import DecodeError

from schema_validator import messages
from schema_validator._text import shorten
from schema_validator.models import FormatAnalysis, ValidatorConfig

_MAIN = "__main__.proto"
_DESCRIPTOR_SET = "out.pb"
_PROTOC_ERRORS_SHOWN = 5
_PROTOC_MESSAGE_LIMIT = 1000

# String literals are matched too, so that "//" inside a string is not taken for a comment.
# An unclosed string runs to the end of its line and an unclosed comment to the end of the
# text, so each match is tried once from each start and the scan is linear.
_STRING_OR_COMMENT = re.compile(
    r'"(?:\\.|[^"\\\n])*"?|\'(?:\\.|[^\'\\\n])*\'?|//[^\n]*|/\*.*?(?:\*/|\Z)', re.DOTALL
)
_IMPORT = re.compile(r'\bimport\s+(?:(?:public|weak)\s+)?(?:"([^"\n]*)"|\'([^\'\n]*)\')\s*;')
_NOT_FOUND = re.compile(r"(.+): File not found\.")


def analyse(schema_text: str, config: ValidatorConfig) -> FormatAnalysis:
    """Steps 1 to 10 of spec 5.3."""
    try:
        main_bytes = schema_text.encode("utf-8")
    except UnicodeEncodeError as e:
        return FormatAnalysis(None, [messages.PROTO_INVALID.format(err=e)])

    # Steps 1 and 2
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, _MAIN).write_bytes(main_bytes)

        # Step 4
        command = [
            config.python_executable, "-m", "grpc_tools.protoc",
            "-I", tmp,
            "-I", str(importlib.resources.files("grpc_tools") / "_proto"),
            "-I", str(importlib.resources.files("schema_validator") / "_proto"),
            "--include_imports",
            f"--descriptor_set_out={tmp}/{_DESCRIPTOR_SET}",
            _MAIN,
        ]
        try:
            # cwd=tmp: protoc must not pick up a __main__.proto from the caller's directory.
            completed = subprocess.run(
                command, cwd=tmp, capture_output=True, text=True, encoding="utf-8",
                errors="replace", timeout=config.protoc_timeout_seconds, check=False,
            )
        except subprocess.TimeoutExpired:
            return FormatAnalysis(None, [messages.PROTO_TIMEOUT.format(seconds=config.protoc_timeout_seconds)])
        except OSError as e:
            return FormatAnalysis(None, [messages.INTERNAL_ERROR.format(err=e)])

        # Step 5
        if completed.returncode != 0:
            return _failure(schema_text, completed, tmp, config)

        # Step 6
        try:
            descriptor_set = descriptor_pb2.FileDescriptorSet.FromString(
                Path(tmp, _DESCRIPTOR_SET).read_bytes()
            )
        except (OSError, DecodeError) as e:
            return FormatAnalysis(None, [messages.INTERNAL_ERROR.format(err=e)])

    main = next((f for f in descriptor_set.file if f.name == _MAIN), None)
    if main is None:
        return FormatAnalysis(None, [messages.INTERNAL_ERROR.format(err=f"protoc output has no {_MAIN}")])

    # Steps 7 to 9
    errors: list[str] = []
    if not main.package:
        errors.append(messages.PROTO_PACKAGE)
    if len(main.message_type) != 1:
        errors.append(messages.PROTO_MESSAGE_COUNT.format(n=len(main.message_type)))
    expected_name = None if errors else f"{main.package}.{main.message_type[0].name}"
    # Step 9a: proto2 groups. The registry's parser drops group fields from its descriptor.
    errors.extend(_group_errors(main))

    # Step 10: only the built-in files can be imported; a schema cannot import another Schema.
    errors.extend(_import_errors(set(main.dependency) - config.builtin_proto_imports))
    return FormatAnalysis(expected_name, errors)


def _import_errors(paths: set[str]) -> list[str]:
    return [messages.PROTO_IMPORT_NOT_ALLOWED.format(x=path) for path in sorted(paths)]


def _group_errors(main: descriptor_pb2.FileDescriptorProto) -> list[str]:
    """One message per group field, in messages, nested messages and extensions: the file's
    own extensions first, then each message's fields and extensions, outer scopes before inner."""
    found: list[str] = []
    pending = [(main.package, list(main.extension), list(main.message_type))]
    while pending:
        scope, extensions, message_types = pending.pop(0)
        for ext in extensions:
            if ext.type == descriptor_pb2.FieldDescriptorProto.TYPE_GROUP:
                found.append(messages.PROTO_GROUP.format(message=scope, group=ext.type_name.rsplit(".", 1)[-1]))
        for message in message_types:
            name = f"{scope}.{message.name}" if scope else message.name
            for f in message.field:
                if f.type == descriptor_pb2.FieldDescriptorProto.TYPE_GROUP:
                    found.append(messages.PROTO_GROUP.format(message=name, group=f.type_name.rsplit(".", 1)[-1]))
            pending.append((name, list(message.extension), list(message.nested_type)))
    return found


def _failure(
    schema_text: str,
    completed: subprocess.CompletedProcess[str],
    tmp: str,
    config: ValidatorConfig,
) -> FormatAnalysis:
    """Result for a non-zero protoc exit. When protoc failed only because the schema imports files
    that are not built in, the result is one import error per such file, not protoc's text."""
    disallowed = _imports(schema_text) - config.builtin_proto_imports
    lines = completed.stderr.splitlines()
    missing = {m.group(1) for line in lines if (m := _NOT_FOUND.fullmatch(line))}
    if missing and missing <= disallowed:
        return FormatAnalysis(None, _import_errors(disallowed))
    error = _clean_stderr(lines, tmp)
    if not error:
        # A crash or a signal: there is nothing to show as a schema error.
        return FormatAnalysis(None, [messages.INTERNAL_ERROR.format(
            err=f"protoc exited with code {completed.returncode} and no message")])
    return FormatAnalysis(None, [messages.PROTO_INVALID.format(err=error)])


def _imports(schema_text: str) -> set[str]:
    """The paths of the import statements outside comments."""
    code = _STRING_OR_COMMENT.sub(lambda m: m.group(0) if m.group(0)[0] in "\"'" else " ", schema_text)
    return {m.group(1) if m.group(1) is not None else m.group(2) for m in _IMPORT.finditer(code)}


def _clean_stderr(lines: list[str], tmp: str) -> str:
    """protoc's error lines without warnings, the temp directory or the main file's name."""
    # Longest first: on macOS one of the two spellings is a suffix of the other.
    temp_paths = sorted({tmp, os.path.realpath(tmp)}, key=len, reverse=True)
    kept: list[str] = []
    for line in lines:
        if "warning:" in line or line.startswith(("WARNING:", "W0000")):
            continue
        for temp_path in temp_paths:
            line = line.replace(temp_path + os.sep, "").replace(temp_path, "")
        line = line.removeprefix(_MAIN + ":").strip()
        line = line.replace(f'"{_MAIN}"', "your schema").replace(_MAIN, "your schema")
        if line:
            kept.append(line)
    shown = kept[:_PROTOC_ERRORS_SHOWN]
    if len(kept) > _PROTOC_ERRORS_SHOWN:
        shown.append(messages.PROTO_MORE_ERRORS.format(n=len(kept) - _PROTOC_ERRORS_SHOWN))
    return shorten("; ".join(shown), _PROTOC_MESSAGE_LIMIT)
