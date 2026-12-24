// The shapes of what the API is sent. A check gives the error for a value that's
// wrong, or null, and a request with any is refused as `bad_request`, with the
// errors by field. Checking is all they do: what passes is read as it was sent.

import type { Json } from "./topics.ts";

type Obj = { [key: string]: Json };
export type Check = (value: Json) => Json | null;
export type Errors = { [field: string]: Json };

const MAX_PARAMETERS = 20;
const MAX_TAGS = 10;
const MODULE = /^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)*$/i;
const TARGET = /^[a-z_][a-z0-9_]*$/i;
const TAG_KEY = /^[a-z0-9_-]{1,20}$/i;
const TAG_VALUE = /^[a-z0-9_-]{1,30}$/i;

export const isObject = (value: Json | undefined): value is Obj =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const valid = (ok: boolean): Json | null => (ok ? null : "invalid");

export const string =
  (maxLength = Infinity): Check =>
  (value) =>
    valid(typeof value === "string" && value.length <= maxLength);
export const integer: Check = (value) => valid(Number.isInteger(value));
export const boolean: Check = (value) => valid(typeof value === "boolean");
export const array: Check = (value) => valid(Array.isArray(value));

// Argument positions, or (where it's allowed) true or false for all or none.
export const indexes =
  (allowBoolean = false): Check =>
  (value) => {
    if (allowBoolean && typeof value === "boolean") return null;
    if (!Array.isArray(value) || value.length > MAX_PARAMETERS) return "invalid";
    const index = value.findIndex((item) => !Number.isInteger(item));
    return index < 0 ? null : { [index]: "invalid" };
  };

// An object's fields, as for a request's. Errors for nested fields come back by
// field, for `flatten`ing into a dotted path.
const object =
  (
    required: { [field: string]: Check },
    optionalFields: { [field: string]: Check } = {},
    extra?: (value: Obj) => Json | null,
  ): Check =>
  (value) => {
    if (!isObject(value)) return "invalid";
    return checkFields(value, required, optionalFields) ?? extra?.(value) ?? null;
  };

export const cache = object({}, {
  params: indexes(true),
  maxAgeMs: integer,
  max_age_ms: integer,
  namespace: string(200),
  version: string(200),
});

export const defer = object({}, { params: indexes(true) });

export const retries = object({}, {
  limit: integer,
  backoffMinMs: integer,
  backoffMaxMs: integer,
  backoff_min_ms: integer,
  backoff_max_ms: integer,
});

export const streams = object({}, {
  buffer: integer,
  timeoutMs: integer,
  timeout_ms: integer,
});

export const concurrency = object(
  { limit: integer },
  { params: indexes(true), namespace: string(200) },
  (value) => ((value["limit"] as number) >= 1 ? null : { limit: "invalid" }),
);

// Tags by key, each with a value, a list of them, or a boolean: `true` for any
// value, `false` for none.
export const tags: Check = (value) => {
  if (value == null) return null;
  if (!isObject(value) || Object.keys(value).length > MAX_TAGS) return "invalid";
  for (const [key, values] of Object.entries(value)) {
    const list = typeof values === "boolean" ? [] : Array.isArray(values) ? values : [values];
    const ok =
      TAG_KEY.test(key) &&
      list.length <= MAX_TAGS &&
      list.every((v) => typeof v === "string" && TAG_VALUE.test(v));
    if (!ok) return { [key]: "invalid" };
  }
  return null;
};

const parameter = object({ name: string() });

const workflow = object(
  {
    parameters: (value) =>
      Array.isArray(value) && value.length <= MAX_PARAMETERS
        ? (value.map(parameter).find((error) => error !== null) ?? null)
        : "invalid",
    waitFor: indexes(),
    delayMs: integer,
  },
  {
    cache,
    defer,
    retries,
    recurrent: boolean,
    timeoutMs: integer,
    requires: tags,
    memo: indexes(true),
    streams,
    concurrency,
    instruction: string(5000),
  },
);

// Workflow definitions by target, by module, as a worker registers them.
export const manifests: Check = (value) => {
  if (!isObject(value)) return "invalid";
  for (const [module, workflows] of Object.entries(value)) {
    if (!MODULE.test(module) || module.length > 100) return { [module]: "invalid_name" };
    if (!isObject(workflows)) return { [module]: "invalid" };
    for (const [target, definition] of Object.entries(workflows)) {
      if (!TARGET.test(target) || target.length > 100) {
        return { [module]: { [target]: "invalid_name" } };
      }
      const error = workflow(definition);
      if (error !== null) return { [module]: { [target]: error } };
    }
  }
  return null;
};

// As the API names fields in its errors.
const snake = (field: string) => field.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`);

// Checks a request's fields: those that have to be there, and those that can be
// missing or null. Null if they're all as they should be.
export function checkFields(
  body: Obj,
  required: { [field: string]: Check },
  optionalFields: { [field: string]: Check } = {},
): Errors | null {
  const errors: Errors = {};
  for (const [field, check] of Object.entries(required)) {
    const value = body[field];
    const error = value == null ? "required" : check(value);
    if (error !== null) errors[snake(field)] = error;
  }
  for (const [field, check] of Object.entries(optionalFields)) {
    const value = body[field];
    const error = value == null ? null : check(value);
    if (error !== null) errors[snake(field)] = error;
  }
  return Object.keys(errors).length > 0 ? errors : null;
}
