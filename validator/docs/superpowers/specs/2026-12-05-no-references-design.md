# Validator without schema references: design

Date: 2026-12-05. Branch `feature/schema-validator-no-refs`, from `feature/schema-validator` at `64bb761`.

## Intent

When the validator was written it was not settled whether the platform needed schema references. It has now been decided that it does not. The validator therefore drops reference support, and a schema must be self-contained. Everything else stays as it is: the local syntax and naming checks, the RecordNameStrategy name rules (C1, C2, C3), and the Schema Registry checks of stage E, E6 included.

## Approaches considered

- **A. Name check only.** Derive the subject name from the text, compare it with the deployment name, and do nothing else: no registry calls, no syntax checks. Rejected: the platform would lose the "Schema Registry will accept this and it is compatible" answer.
- **B. Everything except references (chosen by the owner, 2026-12-05).** Remove the reference input, stage D and every reference-specific rule. A schema that points at another Schema is an error.

## Decisions

- `ValidationRequest.references` and `ReferenceInput` are removed. `validate(request, sr, config)` keeps its signature.
- Removed rules: A5, D1 to D7, the Avro "type defined inside a referenced Schema" rule, the Protobuf "invalid import path" rule and the protoc missing-import exception, the JSON check of a `$ref` fragment inside a referenced schema, the "References will be pinned" warning, and the E6 "references listed in a different order" message.
- New rules, one per format, because nothing can provide an outside type any more:
  - Avro: a type name the schema does not define itself is an error.
  - JSON: a `$ref` whose target is not this schema (anything other than `#...`, or the schema's own `$id`) is an error.
  - Protobuf: an import that is not in `builtin_proto_imports` is an error.
- A top-level Avro enum or fixed becomes an error (it was a warning). It was useful only as a reference target, and under RecordNameStrategy a message must be a record. (Claude's call, proposed in the conversation; check it in the plan review.)
- E6 is kept: a level change and a schema change cannot be in the same save. "Unchanged" now means only that the registry's lookup finds the text as the latest version.
- `max_reference_depth` is removed from `ValidatorConfig`. Because the class forbids unknown constructor arguments, passing it now raises at construction.
- The registry client loses `get_version`, `SrReference`, `SchemaVersion.references` and the `references` parameter of `check_compatibility` and `registered_version`.
- Messages that tell the user to move a type into its own Schema and reference it are reworded.

## Non-goals

- No change to any rule that does not involve references.
- No new Java/Python parity work (owner's rule of 2026-11-18: the basics, Java first).
- No new blind audit unless the owner asks.

## Left to the builder

The exact deletion of reference-only tests, fixtures, integration cases and Java probes, as long as every rule that stays keeps its tests.
