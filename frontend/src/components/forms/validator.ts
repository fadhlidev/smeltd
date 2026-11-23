/**
 * The JSON Schema validator config forms use. The engine writes its config
 * schemas in draft 2020-12 (`$defs`, `$schema` of that draft), so this uses
 * Ajv's 2020 class instead of rjsf's default draft-07 one.
 */
import { customizeValidator } from "@rjsf/validator-ajv8";
import Ajv2020 from "ajv/dist/2020";

/**
 * Number formats the engine's schemas name (`uint16`, `int64`, `double`, …).
 * Their range is also given as `minimum`/`maximum`, which is what gets
 * checked; the names only need to be known so the validator doesn't warn.
 */
export const NUMBER_FORMATS = ["double", "float", "int8", "int16", "int32", "int64", "uint", "uint8", "uint16", "uint32", "uint64"] as const;

/** Accepts any value: formats here only name a number width already bounded by the schema. */
const anyValue = () => true;

/** Validator for engine config schemas: draft 2020-12, every error reported, number formats known. */
export const configValidator = customizeValidator({
  AjvClass: Ajv2020,
  customFormats: Object.fromEntries(NUMBER_FORMATS.map((f) => [f, anyValue])),
});
