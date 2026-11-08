// JSON Schema, as much of it as an input's answer needs checking against: types,
// enums, numbers, strings, arrays, objects, combinators and local `$ref`s.
// Keywords it doesn't know are ignored, as the specification says they should be.
//
// It runs on the engine's one thread, so nothing a schema says can be allowed to
// take long. A pattern that can backtrack exponentially is refused: a quantifier
// that repeats can't apply to a group with a quantifier or an alternation in it,
// and there are no backreferences. Checking a value has a budget, as references
// can make a small schema expensive, or endless, for a deep value.

import type { Json } from "./topics.ts";

type Schema = { [key: string]: Json } | boolean;
type Obj = { [key: string]: Json };

const TYPES = new Set(["null", "boolean", "object", "array", "number", "string", "integer"]);
const MAX_PATTERN_LENGTH = 1000;
const MAX_STEPS = 10_000;

class TooComplex extends Error {}

const isObject = (value: Json | undefined): value is Obj =>
  typeof value === "object" && value !== null && !Array.isArray(value);

function typeOf(value: Json): string {
  if (value === null) return "null";
  if (Array.isArray(value)) return "array";
  return typeof value;
}

function hasType(value: Json, type: string): boolean {
  if (type === "integer") return typeof value === "number" && Number.isInteger(value);
  return typeOf(value) === type;
}

function equal(a: Json, b: Json): boolean {
  if (a === b) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  if (Array.isArray(a)) {
    const other = b as Json[];
    return a.length === other.length && a.every((item, i) => equal(item, other[i]!));
  }
  const keys = Object.keys(a);
  const other = b as Obj;
  return (
    keys.length === Object.keys(other).length &&
    keys.every((key) => Object.hasOwn(other, key) && equal(a[key]!, other[key]!))
  );
}

const QUANTIFIER = /^(?:[*+?]|\{(\d+)(,(\d*))?\})/;

// Whether a pattern compiles, and can't backtrack exponentially (see above).
export function safePattern(pattern: string): boolean {
  if (pattern.length > MAX_PATTERN_LENGTH) return false;
  try {
    new RegExp(pattern, "u");
  } catch {
    return false;
  }
  // For each open group, whether it has a quantifier or alternation in it.
  const groups = [false];
  // Whether what was just closed is a group that does.
  let risky = false;
  for (let i = 0; i < pattern.length; i++) {
    const c = pattern[i]!;
    const quantifier = QUANTIFIER.exec(pattern.slice(i));
    if (quantifier) {
      const [match, min, comma, max] = quantifier;
      // `?`, and a bound of one, don't repeat.
      const bound = comma ? (max === "" ? Infinity : Number(max)) : Number(min);
      const repeats = match !== "?" && (min === undefined || bound > 1);
      if (repeats && risky) return false;
      groups[groups.length - 1] = true;
      i += match.length - 1;
      if (pattern[i + 1] === "?") i++;
      risky = false;
      continue;
    }
    risky = false;
    if (c === "\\") {
      if (/[1-9k]/.test(pattern[i + 1] ?? "")) return false;
      i++;
    } else if (c === "[") {
      for (i++; i < pattern.length && pattern[i] !== "]"; i++) if (pattern[i] === "\\") i++;
    } else if (c === "(") {
      groups.push(false);
      // Past `?:`, `?=`, `?<!` or `?<name>`.
      if (pattern[i + 1] === "?") {
        const lookbehind = pattern[i + 2] === "<" && "=!".includes(pattern[i + 3] ?? "");
        if (lookbehind) i += 3;
        else i = pattern[i + 2] === "<" ? pattern.indexOf(">", i) : i + 2;
      }
    } else if (c === ")") {
      risky = groups.pop()!;
      if (risky) groups[groups.length - 1] = true;
    } else if (c === "|") {
      groups[groups.length - 1] = true;
    }
  }
  return true;
}

// Whether a schema is one at all: an object or a boolean, with what it nests and
// its types well formed. Not a full meta-schema check.
export function checkSchema(schema: Json): string | null {
  if (!isObject(schema)) return "schema must be a JSON object";
  return wellFormed(schema) ? null : "invalid JSON Schema";
}

function wellFormed(schema: Json): boolean {
  if (typeof schema === "boolean") return true;
  if (!isObject(schema)) return false;
  const { type } = schema;
  if (type !== undefined) {
    const types = Array.isArray(type) ? type : [type];
    if (!types.every((t) => typeof t === "string" && TYPES.has(t))) return false;
  }
  if (schema["enum"] !== undefined && !Array.isArray(schema["enum"])) return false;
  if (schema["$ref"] !== undefined && typeof schema["$ref"] !== "string") return false;
  const { pattern, patternProperties } = schema;
  if (pattern !== undefined && (typeof pattern !== "string" || !safePattern(pattern))) return false;
  if (isObject(patternProperties) && !Object.keys(patternProperties).every(safePattern)) {
    return false;
  }
  if (schema["required"] !== undefined) {
    const required = schema["required"];
    if (!Array.isArray(required) || !required.every((r) => typeof r === "string")) return false;
  }
  for (const key of ["properties", "patternProperties", "$defs", "definitions"]) {
    const nested = schema[key];
    if (nested === undefined) continue;
    if (!isObject(nested) || !Object.values(nested).every(wellFormed)) return false;
  }
  for (const key of ["allOf", "anyOf", "oneOf", "prefixItems"]) {
    const nested = schema[key];
    if (nested === undefined) continue;
    if (!Array.isArray(nested) || !nested.every(wellFormed)) return false;
  }
  for (const key of ["not", "items", "additionalProperties", "contains", "propertyNames"]) {
    const nested = schema[key];
    if (nested === undefined) continue;
    const list = key === "items" && Array.isArray(nested) ? nested : [nested];
    if (!list.every(wellFormed)) return false;
  }
  for (const key of ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"]) {
    const n = schema[key];
    if (n !== undefined && typeof n !== "number" && typeof n !== "boolean") return false;
  }
  return true;
}

// Errors as "/path: keyword", joined, or null for a value that's valid.
export function validate(value: Json, schema: Json): string | null {
  const errors: string[] = [];
  try {
    check(value, schema as Schema, { root: schema as Schema, steps: 0 }, [], errors, new Set());
  } catch (error) {
    // Out of budget, or a value too deep to walk.
    if (error instanceof TooComplex || error instanceof RangeError) return "too_complex";
    throw error;
  }
  return errors.length === 0 ? null : errors.join("; ");
}

// The same, with every `required` removed: for a value that's still being filled in.
export function validatePartial(value: Json, schema: Json): string | null {
  return validate(value, stripRequired(schema));
}

function stripRequired(schema: Json): Json {
  if (Array.isArray(schema)) return schema.map(stripRequired);
  if (!isObject(schema)) return schema;
  return Object.fromEntries(
    Object.entries(schema)
      .filter(([key]) => key !== "required")
      .map(([key, nested]) => [key, stripRequired(nested)]),
  );
}

function resolveRef(root: Schema, ref: string): Schema | undefined {
  if (!ref.startsWith("#")) return undefined;
  let node: Json = root as Json;
  for (const raw of ref.slice(1).split("/").filter(Boolean)) {
    const part = decodeURIComponent(raw).replace(/~1/g, "/").replace(/~0/g, "~");
    if (Array.isArray(node)) node = node[Number(part)] as Json;
    else if (isObject(node) && Object.hasOwn(node, part)) node = node[part] as Json;
    else return undefined;
    if (node === undefined) return undefined;
  }
  return node as Schema;
}

interface Context {
  root: Schema;
  steps: number;
}

// `applied` is the references followed for this value without going into it: one
// followed again would never end.
function check(
  value: Json,
  schema: Schema,
  context: Context,
  path: string[],
  errors: string[],
  applied: Set<Schema>,
) {
  const fail = (keyword: string) =>
    errors.push(path.length > 0 ? `/${path.join("/")}: ${keyword}` : keyword);
  if (++context.steps > MAX_STEPS) throw new TooComplex();
  if (schema === true) return;
  if (schema === false) return fail("boolean_schema");
  if (!isObject(schema)) return;
  // Into the value, where the references followed start again.
  const into = (v: Json, s: Json, key: string, out = errors) =>
    check(v, s as Schema, context, [...path, key], out, new Set());
  const valid = (s: Json, v: Json = value, key?: string) => {
    const nested: string[] = [];
    if (key === undefined) check(v, s as Schema, context, path, nested, applied);
    else into(v, s, key, nested);
    return nested.length === 0;
  };

  if (typeof schema["$ref"] === "string") {
    const target = resolveRef(context.root, schema["$ref"]);
    if (target === undefined || applied.has(target)) return fail("ref");
    check(value, target, context, path, errors, new Set([...applied, target]));
  }

  const { type } = schema;
  if (type !== undefined) {
    const types = (Array.isArray(type) ? type : [type]) as string[];
    if (!types.some((t) => hasType(value, t))) fail("type");
  }
  if (Array.isArray(schema["enum"]) && !schema["enum"].some((e) => equal(e, value))) {
    fail("enum");
  }
  if (Object.hasOwn(schema, "const") && !equal(schema["const"]!, value)) fail("const");

  if (typeof value === "number") {
    const n = (key: string) => schema[key] as number | boolean | undefined;
    const min = n("minimum");
    const max = n("maximum");
    const exMin = n("exclusiveMinimum");
    const exMax = n("exclusiveMaximum");
    if (typeof min === "number" && (exMin === true ? value <= min : value < min)) fail("minimum");
    if (typeof max === "number" && (exMax === true ? value >= max : value > max)) fail("maximum");
    if (typeof exMin === "number" && value <= exMin) fail("exclusiveMinimum");
    if (typeof exMax === "number" && value >= exMax) fail("exclusiveMaximum");
    const step = schema["multipleOf"];
    if (typeof step === "number" && step > 0) {
      const quotient = value / step;
      if (Math.abs(quotient - Math.round(quotient)) > 1e-9) fail("multipleOf");
    }
  }

  if (typeof value === "string") {
    const length = [...value].length;
    const min = schema["minLength"];
    const max = schema["maxLength"];
    if (typeof min === "number" && length < min) fail("minLength");
    if (typeof max === "number" && length > max) fail("maxLength");
    const pattern = schema["pattern"];
    if (typeof pattern === "string") {
      if (!safePattern(pattern) || !new RegExp(pattern, "u").test(value)) fail("pattern");
    }
  }

  if (Array.isArray(value)) {
    const min = schema["minItems"];
    const max = schema["maxItems"];
    if (typeof min === "number" && value.length < min) fail("minItems");
    if (typeof max === "number" && value.length > max) fail("maxItems");
    const prefix = Array.isArray(schema["prefixItems"])
      ? schema["prefixItems"]
      : Array.isArray(schema["items"])
        ? schema["items"]
        : [];
    const rest = Array.isArray(schema["items"]) ? schema["additionalItems"] : schema["items"];
    value.forEach((item, i) => {
      const s = i < prefix.length ? prefix[i] : rest;
      if (s !== undefined) into(item, s, String(i));
    });
    if (schema["uniqueItems"] === true) {
      const unique = value.every((a, i) => value.findIndex((b) => equal(a, b)) === i);
      if (!unique) fail("uniqueItems");
    }
    if (schema["contains"] !== undefined) {
      const matches = value.filter((item, i) => valid(schema["contains"]!, item, String(i)))
        .length;
      const minContains = schema["minContains"];
      const maxContains = schema["maxContains"];
      if (matches < (typeof minContains === "number" ? minContains : 1)) fail("contains");
      if (typeof maxContains === "number" && matches > maxContains) fail("maxContains");
    }
  }

  if (isObject(value)) {
    const keys = Object.keys(value);
    const required = schema["required"];
    if (Array.isArray(required)) {
      for (const key of required) if (!Object.hasOwn(value, key as string)) fail("required");
    }
    const min = schema["minProperties"];
    const max = schema["maxProperties"];
    if (typeof min === "number" && keys.length < min) fail("minProperties");
    if (typeof max === "number" && keys.length > max) fail("maxProperties");
    const properties = isObject(schema["properties"]) ? schema["properties"] : {};
    const patterns = isObject(schema["patternProperties"]) ? schema["patternProperties"] : {};
    for (const key of keys) {
      let matched = false;
      if (Object.hasOwn(properties, key)) {
        matched = true;
        into(value[key]!, properties[key]!, key);
      }
      for (const [pattern, s] of Object.entries(patterns)) {
        if (!safePattern(pattern)) {
          fail("patternProperties");
        } else if (new RegExp(pattern, "u").test(key)) {
          matched = true;
          into(value[key]!, s, key);
        }
      }
      const additional = schema["additionalProperties"];
      if (!matched && additional !== undefined) into(value[key]!, additional, key);
      if (schema["propertyNames"] !== undefined && !valid(schema["propertyNames"]!, key, key)) {
        fail("propertyNames");
      }
    }
  }

  if (Array.isArray(schema["allOf"])) {
    for (const s of schema["allOf"]) check(value, s as Schema, context, path, errors, applied);
  }
  if (Array.isArray(schema["anyOf"]) && !schema["anyOf"].some((s) => valid(s))) fail("anyOf");
  if (Array.isArray(schema["oneOf"])) {
    if (schema["oneOf"].filter((s) => valid(s)).length !== 1) fail("oneOf");
  }
  if (schema["not"] !== undefined && valid(schema["not"]!)) fail("not");
  if (schema["if"] !== undefined) {
    const branch = valid(schema["if"]!) ? schema["then"] : schema["else"];
    if (branch !== undefined) check(value, branch as Schema, context, path, errors, applied);
  }
}
