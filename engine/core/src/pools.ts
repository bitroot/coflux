// Pool configuration: what each pool in a workspace is, stored as the API gives
// it back. Launching is in fleet.ts.
//
// A definition is `{modules, provides, accepts, launcher}` plus the lifecycle
// settings a pool can override. A launcher names secrets rather than holding
// them, and a pool that names one its workspace can't see is refused when it's
// saved, rather than found out when it's used.

import { parsePrincipal, principalJson } from "./auth.ts";
import {
  type PoolCheck,
  definitionCheck,
  forgetFailures,
  poolFailing,
  refreshPool,
  retireWorkers,
  hasCheck,
  takeCheck,
  workersValue,
} from "./fleet.ts";
import { sha256 } from "./hash.ts";
import { secretExists, validSecretName } from "./secrets.ts";
import type { State } from "./state.ts";
import { parseTags } from "./steps.ts";
import type { Json } from "./topics.ts";
import { liveWorkspaceId } from "./workspaces.ts";

type Obj = { [key: string]: Json };
// Reasons by field, nested as the request is.
type Errors = { [field: string]: Json };
type Parsed<T> = { ok: T } | { error: Json };

const POOL_NAME = /^[a-z][a-z0-9_-]{0,19}$/i;
const MODULE_NAME = /^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)*$/i;
const KUBERNETES_NAMESPACE = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/;
const REGION = /^[a-z0-9-]{1,30}$/;
const IAM_ROLE_ARN = /^arn:aws[a-z-]*:iam::\d{12}:role\/[\w+=,.@/-]+$/;
const EXTERNAL_ID = /^[\w+=,.@:/-]{2,1224}$/;
const LAMBDA_QUALIFIER = /^(\$LATEST|[0-9]+|[a-zA-Z0-9_-]{1,128})$/;
const ECS_LAUNCH_TYPES = ["FARGATE", "EC2", "EXTERNAL"];
const PULL_POLICIES = ["Always", "Never", "IfNotPresent"];
const LAUNCHER_TYPES = ["docker", "process", "kubernetes", "ecs", "lambda"];
const LAUNCH_POLICIES = ["gradual", "demand"];

export const validPoolName = (name: Json | undefined): name is string =>
  typeof name === "string" && POOL_NAME.test(name);

const isObj = (value: Json | undefined): value is Obj =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const isStringList = (value: Json | undefined, max: number) =>
  Array.isArray(value) &&
  value.length > 0 &&
  value.length <= max &&
  value.every((v) => typeof v === "string" && v !== "");

// Field checks, each giving a reason or null. The reasons are a small fixed set,
// so that a client can show them without parsing prose.

interface StringRules {
  nonEmpty?: boolean;
  max?: number;
  match?: RegExp;
  secretName?: boolean;
  prefixes?: string[];
}

// A reason, or reasons by field for a setting that's an object.
type Check = (value: Json) => Json | null;

const string =
  (rules: StringRules = {}): Check =>
  (value) => {
    if (typeof value !== "string") return "invalid";
    if (rules.nonEmpty && value === "") return "required";
    if (rules.max !== undefined && [...value].length > rules.max) return "too_long";
    if (rules.match && !rules.match.test(value)) return "malformed";
    if (rules.secretName && !validSecretName(value)) return "malformed";
    if (rules.prefixes && !rules.prefixes.some((p) => value.startsWith(p))) return "malformed";
    return null;
  };

const boolean: Check = (value) => (typeof value === "boolean" ? null : "invalid");

const integer =
  (min?: number): Check =>
  (value) => {
    if (!Number.isInteger(value)) return "invalid";
    return min !== undefined && (value as number) < min ? "out_of_range" : null;
  };

const oneOf =
  (values: string[]): Check =>
  (value) =>
    values.includes(value as string) ? null : "unknown_value";

const list =
  (max?: number): Check =>
  (value) =>
    !Array.isArray(value) ? "invalid" : max !== undefined && value.length > max ? "too_many" : null;

const stringList =
  (min?: number): Check =>
  (value) => {
    if (!Array.isArray(value)) return "invalid";
    if (min !== undefined && value.length < min) return "required";
    return value.every((v) => typeof v === "string") ? null : "invalid";
  };

const idList =
  (max: number): Check =>
  (value) =>
    isStringList(value, max) ? null : "invalid";

const object: Check = (value) => (isObj(value) ? null : "invalid");

const envMap =
  (secrets: boolean): Check =>
  (value) => {
    if (!isObj(value)) return "invalid";
    const entries = Object.entries(value);
    if (entries.some(([, v]) => (secrets ? !validSecretName(v) : typeof v !== "string"))) {
      return "invalid";
    }
    return entries.some(([k]) => k.startsWith("COFLUX_")) ? "reserved" : null;
  };

// AWS credentials, as the secrets that hold each part. The key ID is a secret
// too, so that a key can be replaced by setting both at once (see
// `setSecrets`), and a launch never pairs one key's ID with another's secret.
const CREDENTIALS_PARTS = ["accessKeyId", "secretAccessKey"];

const awsCredentials: Check = (value) => {
  if (!isObj(value)) return "invalid";
  for (const part of Object.keys(value)) {
    if (!CREDENTIALS_PARTS.includes(part)) return { [part]: "unknown_field" };
  }
  for (const part of CREDENTIALS_PARTS) {
    const given = value[part];
    if (given === undefined || given === null) return { [part]: "required" };
    if (!validSecretName(given)) return { [part]: "malformed" };
  }
  return null;
};

// What a Kubernetes worker's container is given: `cpu` and `memory` to request,
// a `gpu` count, and `limits` on CPU and memory. Each is a Kubernetes quantity,
// as a string or a number. Nothing else is taken, as the launcher would leave
// it out without saying so: Kubernetes' own `requests`, for one.
const RESOURCES = ["cpu", "memory", "gpu"];
const RESOURCE_LIMITS = ["cpu", "memory"];

const quantity: Check = (value) =>
  (typeof value === "string" && value !== "") || typeof value === "number" ? null : "invalid";

const quantities = (value: Json, names: string[]): Json | null => {
  if (!isObj(value)) return "invalid";
  for (const [name, given] of Object.entries(value)) {
    if (!names.includes(name)) return { [name]: "unknown_field" };
    const reason = quantity(given);
    if (reason) return { [name]: reason };
  }
  return null;
};

const kubernetesResources: Check = (value) => {
  if (!isObj(value)) return "invalid";
  const { limits, ...requests } = value;
  const reason = quantities(requests, RESOURCES);
  if (reason || limits === undefined) return reason;
  const limited = quantities(limits, RESOURCE_LIMITS);
  return limited && { limits: limited };
};

// [field, check, required]. Order is the order errors are reported in.
type Spec = [string, Check, boolean?][];

const SPECS: { [type: string]: Spec } = {
  docker: [
    ["image", string({ max: 200 }), true],
    ["dockerHost", string({ max: 200 })],
    ["networkMode", string({ max: 200 })],
  ],
  process: [["directory", string({ max: 500 }), true]],
  kubernetes: [
    ["image", string({ max: 200 }), true],
    ["namespace", string({ match: KUBERNETES_NAMESPACE })],
    ["serviceAccount", string({ max: 253 })],
    ["apiServer", string({ max: 500 })],
    ["tokenSecret", string({ secretName: true })],
    ["caCert", string()],
    ["insecure", boolean],
    ["imagePullPolicy", oneOf(PULL_POLICIES)],
    ["nodeSelector", object],
    ["tolerations", list()],
    ["imagePullSecrets", stringList()],
    ["hostAliases", list()],
    ["resources", kubernetesResources],
    ["labels", envMap(false)],
    ["annotations", envMap(false)],
    ["activeDeadlineSeconds", integer(1)],
    ["volumes", list()],
    ["volumeMounts", list()],
  ],
  ecs: [
    ["cluster", string({ nonEmpty: true, max: 255 }), true],
    ["taskDefinition", string({ nonEmpty: true, max: 500 }), true],
    ["region", string({ match: REGION }), true],
    ["containerName", string({ max: 255 })],
    ["launchType", oneOf(ECS_LAUNCH_TYPES)],
    ["capacityProvider", string({ max: 255 })],
    ["subnets", idList(16)],
    ["securityGroups", idList(5)],
    ["assignPublicIp", boolean],
    ["platformVersion", string({ max: 50 })],
    ["credentialsSecrets", awsCredentials],
    ["roleArn", string({ max: 2048, match: IAM_ROLE_ARN })],
    ["roleExternalId", string({ match: EXTERNAL_ID })],
    ["endpoint", string({ max: 500, prefixes: ["http://", "https://"] })],
  ],
  lambda: [
    ["function", string({ nonEmpty: true, max: 170 }), true],
    ["region", string({ match: REGION }), true],
    ["qualifier", string({ match: LAMBDA_QUALIFIER })],
    ["credentialsSecrets", awsCredentials],
    ["roleArn", string({ max: 2048, match: IAM_ROLE_ARN })],
    ["roleExternalId", string({ match: EXTERNAL_ID })],
    ["endpoint", string({ max: 500, prefixes: ["http://", "https://"] })],
  ],
};

const COMMON: Spec = [
  ["engineHost", string({ max: 200 })],
  ["engineSecure", boolean],
  ["adapter", stringList(1)],
  ["concurrency", integer(1)],
  ["env", envMap(false)],
  ["envSecrets", envMap(true)],
];

// Launcher settings by the names they had before, with the new name winning
// when both are given.
const RENAMED: [string, string][] = [
  ["serverHost", "engineHost"],
  ["serverSecure", "engineSecure"],
];

function renameLegacy(launcher: Obj): Obj {
  if (!RENAMED.some(([old]) => old in launcher)) return launcher;
  const renamed: Obj = { ...launcher };
  for (const [old, name] of RENAMED) {
    if (!(old in renamed)) continue;
    if (!(name in renamed)) renamed[name] = renamed[old]!;
    delete renamed[old];
  }
  return renamed;
}

// A stored definition, which can predate a launcher setting's rename.
export function readDefinition(json: string): Obj {
  const definition = JSON.parse(json) as Obj;
  const launcher = definition["launcher"];
  return isObj(launcher) ? { ...definition, launcher: renameLegacy(launcher) } : definition;
}

// Flags that are only kept when they're set.
const TRUE_ONLY = new Set(["insecure", "assignPublicIp"]);

// A definition as saving it would store it, for one that wasn't saved (one
// migrated from Elixir): its launcher's settings by their current names, with
// the flags that are only kept when they're set left out where they aren't,
// and canonical. So that saving it again as it is isn't taken for a change,
// let alone one to what its workers are started with.
export function storedDefinition(definition: Obj): string {
  const launcher = definition["launcher"];
  if (!isObj(launcher)) return canonical(definition);
  const kept: Obj = {};
  for (const [field, value] of Object.entries(renameLegacy(launcher))) {
    if (!TRUE_ONLY.has(field) || value === true) kept[field] = value;
  }
  return canonical({ ...definition, launcher: kept });
}

// A launcher type, which has to be one this engine is configured to launch
// with: a type it knows of can still be one it can't use where it runs.
function parseType(state: State, value: Json | undefined): Parsed<string> {
  if (value === undefined || value === null) return { error: "required" };
  if (typeof value !== "string" || !LAUNCHER_TYPES.includes(value)) return { error: "unknown_value" };
  if (!(state.config.launcherTypes ?? []).includes(value)) return { error: "unsupported" };
  return { ok: value };
}

function parseLauncher(state: State, value: Json): Parsed<Obj | null> {
  if (value === null) return { ok: null };
  if (!isObj(value)) return { error: "invalid" };
  const parsedType = parseType(state, value["type"]);
  if ("error" in parsedType) return { error: { type: parsedType.error } };
  const type = parsedType.ok;
  const input = renameLegacy({ ...value });
  // A setting that isn't one for this type (a misspelling, typically) is
  // refused rather than dropped, so that it isn't thought to have been set.
  const specs = [...SPECS[type]!, ...COMMON];
  for (const field of Object.keys(input)) {
    if (field !== "type" && !specs.some(([name]) => name === field)) {
      return { error: { [field]: "unknown_field" } };
    }
  }
  // A lone ID is accepted where a list is expected, so `--set subnets=subnet-1`
  // works without JSON.
  if (type === "ecs") {
    for (const field of ["subnets", "securityGroups"]) {
      if (typeof input[field] === "string") input[field] = [input[field]];
    }
  }
  const launcher: Obj = { type };
  for (const [field, check, required] of specs) {
    const given = input[field];
    if (given === undefined || given === null) {
      if (required) return { error: { [field]: "required" } };
      continue;
    }
    const reason = check(given);
    if (reason) return { error: { [field]: reason } };
    if (TRUE_ONLY.has(field) && given !== true) continue;
    launcher[field] = given;
  }
  if (type === "ecs") {
    // A capacity provider strategy decides the launch type itself.
    if (launcher["capacityProvider"] !== undefined && launcher["launchType"] !== undefined) {
      return { error: { capacityProvider: "exclusive", launchType: "exclusive" } };
    }
  }
  if ((type === "ecs" || type === "lambda") && launcher["roleExternalId"] !== undefined) {
    // An external ID is something to assume a role with, so it needs one.
    if (launcher["roleArn"] === undefined) return { error: { roleArn: "required" } };
  }
  // Where a launcher's API is, is only a pool's to say where the engine may be
  // sent anywhere.
  if (launcher["endpoint"] !== undefined && state.config.launcherEndpoints === false) {
    return { error: { endpoint: "unsupported" } };
  }
  return { ok: launcher };
}

// A pool's modules are names, not patterns: a name already covers its
// submodules, and none at all is everything.
function parseModules(value: Json): Parsed<string[]> {
  const modules = Array.isArray(value) ? value : [value];
  return modules.every((m) => typeof m === "string" && m.length <= 100 && MODULE_NAME.test(m))
    ? { ok: modules as string[] }
    : { error: "invalid" };
}

function parseTagSet(value: Json): Parsed<Json> {
  if (value === null) return { ok: {} };
  if (!isObj(value) || Object.keys(value).length > 10) return { error: "invalid" };
  const tags = parseTags(value);
  const valid = Object.entries(tags).every(
    ([key, values]) =>
      /^[a-z0-9_-]{1,20}$/i.test(key) &&
      (values === true ||
        (values.length <= 10 && values.every((v) => /^[a-z0-9_-]{1,30}$/i.test(v)))),
  );
  if (!valid) return { error: "invalid" };
  // (A key with no values, as `false` gives, is no tag at all)
  for (const [key, values] of Object.entries(tags)) {
    if (values !== true && values.length === 0) delete tags[key];
  }
  return { ok: tags as unknown as Json };
}

const parseIdleTimeout = (value: Json): Parsed<Json> =>
  Number.isInteger(value) && (value as number) >= 0 ? { ok: value } : { error: "invalid" };

const parsePositive = (value: Json): Parsed<Json> =>
  Number.isInteger(value) && (value as number) >= 1 ? { ok: value } : { error: "invalid" };

const parsePolicy = (value: Json): Parsed<Json> =>
  LAUNCH_POLICIES.includes(value as string) ? { ok: value } : { error: "invalid" };

const SETTINGS: [string, (value: Json) => Parsed<Json>][] = [
  ["idleTimeoutMs", parseIdleTimeout],
  ["launchPolicy", parsePolicy],
  ["maxWorkers", parsePositive],
  ["maxExecutions", parsePositive],
  ["maxDurationMs", parsePositive],
];

export function parsePool(state: State, value: Json | undefined): Parsed<Obj> {
  if (!isObj(value)) return { error: "invalid" };
  const pool: Obj = { modules: [], provides: {}, accepts: {} };
  const fields: [string, (value: Json) => Parsed<Json>][] = [
    ["modules", parseModules],
    ["provides", parseTagSet],
    ["accepts", parseTagSet],
    ...SETTINGS,
    ["launcher", (v) => parseLauncher(state, v)],
  ];
  for (const [field, parse] of fields) {
    if (!(field in value)) continue;
    const parsed = parse(value[field]!);
    if ("error" in parsed) return { error: { [field]: parsed.error } };
    if (parsed.ok !== null || field === "launcher") pool[field] = parsed.ok;
  }
  if (!("launcher" in pool)) pool["launcher"] = null;
  return { ok: pool };
}

// A patch: only the keys present, with null meaning unset.
const UNSET = "\0unset";

// Every launcher setting, of any type. A patch's values are checked once
// they're applied, against the type the launcher is then.
const LAUNCHER_FIELDS = new Set([...Object.values(SPECS).flat(), ...COMMON].map(([field]) => field));

function parseLauncherPatch(state: State, given: Json): Parsed<Json> {
  if (given === null) return { ok: null };
  if (!isObj(given)) return { error: "invalid" };
  const patch: Obj = {};
  for (const [field, value] of Object.entries(renameLegacy(given))) {
    if (field === "type") {
      const type = parseType(state, value);
      if ("error" in type) return { error: { type: type.error } };
      patch["type"] = type.ok;
    } else if (value === null) {
      // Anything can be unset, even what's no longer a setting.
      patch[field] = UNSET;
    } else if (!LAUNCHER_FIELDS.has(field)) {
      return { error: { [field]: "unknown_field" } };
    } else {
      patch[field] = value;
    }
  }
  return { ok: patch };
}

// Null for a patch that deletes the pool.
export function parsePoolPatch(state: State, value: Json | undefined): Parsed<Obj | null> {
  if (value === null || value === undefined) return { ok: null };
  if (!isObj(value)) return { error: "invalid" };
  const patch: Obj = {};
  const fields: [string, (value: Json) => Parsed<Json>][] = [
    ["modules", parseModules],
    ["provides", parseTagSet],
    ["accepts", parseTagSet],
    ...SETTINGS,
    ["launcher", (v) => parseLauncherPatch(state, v)],
  ];
  for (const [field, parse] of fields) {
    if (!(field in value)) continue;
    if (value[field] === null) {
      patch[field] = UNSET;
      continue;
    }
    const parsed = parse(value[field]!);
    if ("error" in parsed) return { error: { [field]: parsed.error } };
    patch[field] = parsed.ok;
  }
  return { ok: patch };
}

// The launcher's settings that are maps. A patch changes one a key at a time,
// rather than replacing it: what it names is set, or with null unset, and the
// rest is left, so that one variable or one label can be changed without
// saying the others over. The same goes for a map within one (a resource's
// limits). One that's left with nothing in it is gone.
const MERGED = new Set([
  "env",
  "envSecrets",
  "credentialsSecrets",
  "labels",
  "annotations",
  "nodeSelector",
  "resources",
]);

function mergeMap(current: Json | undefined, patch: Obj): Obj | undefined {
  const merged: Obj = { ...(isObj(current) ? current : {}) };
  for (const [key, value] of Object.entries(patch)) {
    const next = isObj(value) ? mergeMap(merged[key], value) : value;
    if (next === null || next === undefined) delete merged[key];
    else merged[key] = next;
  }
  return Object.keys(merged).length === 0 ? undefined : merged;
}

function applyPatch(existing: Obj, patch: Obj): Obj | "type_change" {
  const pool: Obj = { ...existing };
  for (const [field, value] of Object.entries(patch)) {
    if (field === "launcher") continue;
    if (value === UNSET) delete pool[field];
    else pool[field] = value;
  }
  if (!("launcher" in patch)) return pool;
  const launcherPatch = patch["launcher"]!;
  if (launcherPatch === UNSET || launcherPatch === null) {
    pool["launcher"] = null;
    return pool;
  }
  const current = isObj(existing["launcher"]) ? existing["launcher"] : null;
  const type = (launcherPatch as Obj)["type"];
  if (type !== undefined && current?.["type"] !== undefined && type !== current["type"]) {
    return "type_change";
  }
  const launcher: Obj = { ...current };
  for (const [field, value] of Object.entries(launcherPatch as Obj)) {
    if (value === UNSET) {
      delete launcher[field];
    } else if (MERGED.has(field) && isObj(value)) {
      const merged = mergeMap(launcher[field], value);
      if (merged === undefined) delete launcher[field];
      else launcher[field] = merged;
    } else {
      launcher[field] = value;
    }
  }
  pool["launcher"] = launcher;
  return pool;
}

// The secrets a launcher names, which each have to exist for the workspace.
function missingSecrets(state: State, workspaceName: string, pool: Obj): string[] {
  const launcher = isObj(pool["launcher"]) ? pool["launcher"] : {};
  const names = [
    launcher["tokenSecret"],
    ...Object.values(isObj(launcher["credentialsSecrets"]) ? launcher["credentialsSecrets"] : {}),
    ...Object.values(isObj(launcher["envSecrets"]) ? launcher["envSecrets"] : {}),
  ].filter((n): n is string => typeof n === "string");
  return [...new Set(names)].filter((name) => !secretExists(state, workspaceName, name));
}

// Stable whatever order the keys were built in, so that an unchanged
// definition is recognised as one.
function canonical(value: Json): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (isObj(value)) {
    const keys = Object.keys(value).sort();
    return `{${keys.map((k) => `${JSON.stringify(k)}:${canonical(value[k]!)}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

// Whether a pool `p` is disabled: as the latest time it was enabled or disabled
// says, since it was last deleted (see the schema). Each is a seek: for the
// version it was deleted at, and then for the latest since.
const DISABLED = `COALESCE((
    SELECT s.state = 1 FROM pool_states s
    WHERE s.workspace_id = p.workspace_id AND s.name = p.name
      AND s.pool_version > COALESCE((SELECT MAX(d.version) FROM pool_versions d
        WHERE d.workspace_id = p.workspace_id AND d.name = p.name AND d.definition IS NULL), 0)
    ORDER BY s.pool_version DESC, s.id DESC LIMIT 1
  ), 0)`;

// Every pool as its latest version has it, leaving out those that have been
// deleted. Each change to one's definition is a version, and each time it's
// enabled or disabled is kept beside them (see the schema). How its launches
// are going is kept with the pool itself. Cross, so that it seeks each pool's
// latest version, not scans them all.
export const POOLS = `
  SELECT p.workspace_id, p.name, v.version, v.definition, ${DISABLED} AS disabled, p.launches
  FROM pools p
  CROSS JOIN pool_versions v ON v.workspace_id = p.workspace_id AND v.name = p.name
    AND v.version = (SELECT MAX(version) FROM pool_versions
      WHERE workspace_id = p.workspace_id AND name = p.name)
    AND v.definition IS NOT NULL`;

interface PoolRow {
  workspace_id: number;
  name: string;
  version: number;
  definition: string;
  disabled: number;
}

function poolRows(state: State, workspaceId: number): PoolRow[] {
  return state.sql.all<PoolRow>(`${POOLS} WHERE p.workspace_id = ? ORDER BY p.name`, workspaceId);
}

function poolRow(state: State, workspaceId: number, name: string): PoolRow | undefined {
  return state.sql.get<PoolRow>(
    `${POOLS} WHERE p.workspace_id = ? AND p.name = ?`,
    workspaceId,
    name,
  );
}

// Appends what the pool now is: its definition, or null once it's deleted. A
// pool made again with a name that's been used carries on that one's history.
// One that's made by going back to an earlier version says which.
function savePool(
  state: State,
  workspaceId: number,
  name: string,
  definition: string | null,
  restored: number | null = null,
): void {
  const now = state.now();
  state.sql.run(
    "INSERT INTO pools (workspace_id, name, created_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
    workspaceId,
    name,
    now,
  );
  state.sql.run(
    `INSERT INTO pool_versions (workspace_id, name, version, definition, created_at, created_by,
       restored)
     VALUES (?, ?, (SELECT COALESCE(MAX(version), 0) + 1 FROM pool_versions
       WHERE workspace_id = ? AND name = ?), ?, ?, ?, ?)`,
    workspaceId,
    name,
    workspaceId,
    name,
    definition,
    now,
    principalJson(state.actor),
    restored,
  );
  touchPool(state, workspaceId, name);
}

// What it had learnt about launching goes with it, as it would for a new pool,
// and so do its workers.
function deletePool(state: State, workspaceId: number, name: string): void {
  state.sql.run(
    `UPDATE pools SET launches = NULL
     WHERE workspace_id = ? AND name = ? AND launches IS NOT NULL`,
    workspaceId,
    name,
  );
  savePool(state, workspaceId, name, null);
  retireWorkers(state, workspaceId, name, "removed");
}

function touchPool(state: State, workspaceId: number, name: string): void {
  refreshPool(state, workspaceId, name);
  state.touchPool(workspaceId, name);
}

// What a pool's workers are started with: how they're launched, the modules
// they're told to host, and what their sessions provide and accept. The rest
// (how many there may be, how long one is kept) applies to workers as they are.
const startedWith = (pool: Obj): string =>
  canonical([
    pool["launcher"] ?? null,
    pool["modules"] ?? [],
    pool["provides"] ?? {},
    pool["accepts"] ?? {},
  ]);

// A pool that's kept keeps whether it's disabled, but not what it had failed
// at: it's been changed since. Nor its workers, where they were started with
// something else: they're taken out of service, for ones as it now is. One
// that's new is enabled, even with a name that was disabled when it was
// deleted, and so is one that's restored once deleted.
function save(
  state: State,
  workspaceId: number,
  name: string,
  pool: Obj,
  restored: number | null = null,
): void {
  const before = poolRow(state, workspaceId, name);
  savePool(state, workspaceId, name, canonical(pool), restored);
  forgetFailures(state, workspaceId, name);
  if (before && startedWith(readDefinition(before.definition)) !== startedWith(pool)) {
    retireWorkers(state, workspaceId, name, "replaced");
  }
}

// Takes a pool's workers out of service, as changing what they're started
// with does, for when that's changed somewhere a pool doesn't say: the image
// behind a tag, a task definition's latest revision, a function's code. And
// it's tried again at once, as it is when it's changed. False for a pool there
// isn't.
export function restartPool(state: State, workspaceId: number, name: string): boolean {
  if (!poolRow(state, workspaceId, name)) return false;
  forgetFailures(state, workspaceId, name);
  retireWorkers(state, workspaceId, name, "restarted");
  return true;
}

type Workspace = { id: number; name: string };

// A pool that can't be saved as it would be left, with what's wrong with it
// as `invalid`, in the shape a parse gives.
export type PoolError = { status: number; error: string; details?: Json } | { invalid: Json };

// Checking before saving
//
// A save that would have a pool launch something else takes its workers out
// of service for ones that have yet to be launched. So its launcher is asked
// first whether it could launch the pool as it would be left, and a save that
// it couldn't is refused, with nothing changed. That's for a pool that's new,
// or enabled again, or whose workers the save would replace; not one that's
// disabled, or has no launcher, which launches nothing.
//
// Only the host can ask a launcher, and it has to before the request, so a
// save is gone through twice: once to find what it would leave to be asked
// about (see `prefetch`), and then to be made, with the answers.

// Settles the pools a save is about to leave that are worth asking about: an
// error stops the save, before anything's changed. Every save goes through
// it, with none to ask about if that's so, which is what keeps one that's
// only being gone through from being made.
export type Gate = (workspace: Workspace, pools: [string, Obj][]) => PoolError | null;

// A save that isn't to be checked.
export const unchecked: Gate = () => null;

// What a check says that leaves it open whether a launch would work: the
// launcher couldn't be reached, or wouldn't say. A save isn't held up by that.
const UNSETTLED = new Set([
  "launch_request_failed",
  "launch_throttled",
  "launch_server_error",
  "launch_api_error",
  "check_crashed",
]);

// What there is to say of a pool that's saved all the same: that it couldn't be
// checked (`check_unavailable`), with the error if its launcher gave one.
export type SaveWarning = { pool: string; code: string; error?: string; detail?: string };

// For finding the checks a save needs, by going as far as it would without
// making it: each that has no result waiting is added to `needs`.
export function checksNeeded(
  state: State,
  needs: Extract<PoolCheck, { key: string }>[],
): Gate {
  return (workspace, pools) => {
    for (const [name, pool] of pools) {
      const check = definitionCheck(state, workspace.id, name, pool, false);
      if ("key" in check && !hasCheck(state, check.key)) needs.push(check);
    }
    return { status: 0, error: "unsaved" };
  };
}

// For making a save: refused if a launcher says a pool wouldn't launch, with
// what each said, and otherwise let through, with anything worth saying of it
// added to `warnings`.
export function checksPassed(state: State, warnings: SaveWarning[]): Gate {
  return (workspace, pools) => {
    const failed: Obj = {};
    const found: SaveWarning[] = [];
    for (const [name, pool] of pools) {
      const check = definitionCheck(state, workspace.id, name, pool, false);
      const result = "result" in check ? check.result : takeCheck(state, check.key);
      if (!result) {
        found.push({ pool: name, code: "check_unavailable" });
      } else if (!result.ok && UNSETTLED.has(result.error)) {
        const detail = result.detail ? { detail: result.detail } : {};
        found.push({ pool: name, code: "check_unavailable", error: result.error, ...detail });
      } else if (!result.ok) {
        failed[name] = { error: result.error, detail: result.detail ?? null };
      }
    }
    if (Object.keys(failed).length > 0) {
      return { status: 422, error: "check_failed", details: { pools: failed } };
    }
    warnings.push(...found);
    return null;
  };
}

// Whether a pool would launch anything, as it's defined.
const launches = (pool: Obj): boolean => isObj(pool["launcher"]);

// Whether saving a pool as this would have it launch something else: it's
// new, or its workers would be replaced. Not if it's disabled.
function relaunches(row: PoolRow | undefined, pool: Obj): boolean {
  if (!launches(pool)) return false;
  if (!row) return true;
  return row.disabled === 0 && startedWith(readDefinition(row.definition)) !== startedWith(pool);
}

const secretsNotFound = (names: string[]): PoolError => ({
  status: 400,
  error: "secrets_not_found",
  details: { secrets: names },
});

export function createPool(
  state: State,
  workspace: Workspace,
  name: string,
  pool: Obj,
  gate: Gate,
): PoolError | null {
  const missing = missingSecrets(state, workspace.name, pool);
  if (missing.length > 0) return secretsNotFound(missing);
  if (poolRow(state, workspace.id, name)) return { status: 409, error: "already_exists" };
  const refused = gate(workspace, relaunches(undefined, pool) ? [[name, pool]] : []);
  if (refused) return refused;
  save(state, workspace.id, name, pool);
  return null;
}

// A pool made from another: as that one is, or as it was at one of its
// versions (which may since have been deleted), with a patch on top, as an
// update would apply it. It's created as any pool is.
export function copyPool(
  state: State,
  workspace: Workspace,
  name: string,
  from: { name: string; version: number | null },
  patch: Obj,
  gate: Gate,
): PoolError | null {
  const source =
    from.version === null
      ? poolRow(state, workspace.id, from.name)
      : state.sql.get<{ definition: string | null }>(
          `SELECT definition FROM pool_versions
           WHERE workspace_id = ? AND name = ? AND version = ?`,
          workspace.id,
          from.name,
          from.version,
        );
  if (!source) return { status: 404, error: "not_found", details: { from: "not_found" } };
  if (source.definition === null) return { status: 409, error: "version_deleted" };
  const patched = applyPatch(readDefinition(source.definition), patch);
  if (patched === "type_change") return { status: 409, error: "type_change" };
  const parsed = parsePool(state, patched);
  if ("error" in parsed) return { invalid: parsed.error };
  return createPool(state, workspace, name, parsed.ok, gate);
}

// The checks are against the definition the patch leaves, not the patch: one
// that names no secret can still leave the pool naming one that's gone.
export function updatePool(
  state: State,
  workspace: Workspace,
  name: string,
  patch: Obj | null,
  gate: Gate,
): PoolError | null {
  const row = poolRow(state, workspace.id, name);
  if (!row) return { status: 404, error: "not_found" };
  if (patch === null) {
    const refused = gate(workspace, []);
    if (refused) return refused;
    deletePool(state, workspace.id, name);
    return null;
  }
  const patched = applyPatch(readDefinition(row.definition), patch);
  if (patched === "type_change") return { status: 409, error: "type_change" };
  // What the patch leaves is checked as a whole pool would be: a value is
  // only valid for some types, and a required setting can't be unset.
  const parsed = parsePool(state, patched);
  if ("error" in parsed) return { invalid: parsed.error };
  const pool = parsed.ok;
  const missing = missingSecrets(state, workspace.name, pool);
  if (missing.length > 0) return secretsNotFound(missing);
  if (canonical(pool) === row.definition) return null;
  const refused = gate(workspace, relaunches(row, pool) ? [[name, pool]] : []);
  if (refused) return refused;
  save(state, workspace.id, name, pool);
  return null;
}

// A pool that's enabled is asked about as a new one is: it's about to launch.
export function setPoolEnabled(
  state: State,
  workspace: Workspace,
  name: string,
  enabled: boolean,
  gate: Gate,
): PoolError | null {
  const row = poolRow(state, workspace.id, name);
  if (!row) return { status: 404, error: "not_found" };
  if ((row.disabled === 0) === enabled) return null;
  const pool = readDefinition(row.definition);
  const refused = gate(workspace, enabled && launches(pool) ? [[name, pool]] : []);
  if (refused) return refused;
  state.sql.run(
    `INSERT INTO pool_states (workspace_id, name, pool_version, state, created_at, created_by)
     VALUES (?, ?, ?, ?, ?, ?)`,
    workspace.id,
    name,
    row.version,
    enabled ? 0 : 1,
    state.now(),
    principalJson(state.actor),
  );
  touchPool(state, workspace.id, name);
  if (enabled) forgetFailures(state, workspace.id, name);
  return null;
}

// Versions
//
// Every save of a pool, and its deletion, is a version of it, and all of them
// are kept. So a pool can be read as it was, and put back to how it was, which
// is a save like any other: of an old definition, as a new version. Enabling
// or disabling it changes no setting, so isn't a version, and is only told
// of with the version it was at.

interface VersionRow {
  version: number;
  definition: string | null;
  created_at: number;
  created_by: string | null;
  restored: number | null;
}

interface StateRow {
  pool_version: number;
  state: number;
  created_at: number;
  created_by: string | null;
}

// What differs between two definitions, a setting at a time, by its path. A
// map is gone into, with one that isn't there taken as empty, so that a
// variable added to an environment that had none is that variable; anything
// else is the setting. Null for a setting that isn't set on that side.
function differences(before: Json, after: Json, path = "", out: Obj[] = []): Obj[] {
  const map = (value: Json) => value === null || isObj(value);
  if ((isObj(before) || isObj(after)) && map(before) && map(after)) {
    const from = isObj(before) ? before : {};
    const to = isObj(after) ? after : {};
    for (const key of [...new Set([...Object.keys(from), ...Object.keys(to)])].sort()) {
      differences(from[key] ?? null, to[key] ?? null, path ? `${path}.${key}` : key, out);
    }
  } else if (canonical(before) !== canonical(after)) {
    out.push({ path, before, after });
  }
  return out;
}

// How a version came about, going by the one before it.
function changeOf(row: VersionRow, previous: VersionRow | undefined): string {
  if (row.definition === null) return "deleted";
  if (row.restored !== null) return "restored";
  if (!previous || previous.definition === null) return "created";
  return "updated";
}

// A pool's versions, newest first, below a number if one's given, including
// those of a pool that's since been deleted: each with the pool as it then
// was (null where it was deleted), how it came about, what that changed from
// the version before, and each time the pool was enabled or disabled while it
// was at it, newest first. Undefined for a pool there's never been.
export function poolVersions(
  state: State,
  workspaceId: number,
  name: string,
  limit: number,
  before: number | null,
): Json[] | undefined {
  // (And the one before the last of them, to compare it with.)
  const rows = state.sql.all<VersionRow>(
    `SELECT version, definition, created_at, created_by, restored FROM pool_versions
     WHERE workspace_id = ? AND name = ? AND version < ? ORDER BY version DESC LIMIT ?`,
    workspaceId,
    name,
    before ?? Number.MAX_SAFE_INTEGER,
    limit + 1,
  );
  if (rows.length === 0 && before === null) return undefined;
  const page = rows.slice(0, limit);
  const states = new Map<number, Obj[]>();
  if (page.length > 0) {
    for (const row of state.sql.all<StateRow>(
      `SELECT pool_version, state, created_at, created_by FROM pool_states
       WHERE workspace_id = ? AND name = ? AND pool_version BETWEEN ? AND ?
       ORDER BY id DESC`,
      workspaceId,
      name,
      page[page.length - 1]!.version,
      page[0]!.version,
    )) {
      let list = states.get(row.pool_version);
      if (!list) states.set(row.pool_version, (list = []));
      list.push({
        state: row.state === 1 ? "disabled" : "active",
        createdAt: row.created_at,
        createdBy: parsePrincipal(row.created_by),
      });
    }
  }
  return page.map((row, index) => {
    const previous = rows[index + 1];
    const definition = row.definition === null ? null : readDefinition(row.definition);
    const earlier = previous?.definition ? readDefinition(previous.definition) : null;
    return {
      version: row.version,
      createdAt: row.created_at,
      createdBy: parsePrincipal(row.created_by),
      change: changeOf(row, previous),
      restoredFrom: row.restored,
      changes: definition && earlier ? differences(earlier, definition) : [],
      // (Not whether it's disabled, which isn't part of a version.)
      pool: definition && shownPool(definition, row.version),
      states: states.get(row.version) ?? [],
    };
  });
}

// Puts a pool back to how it was at one of its versions, as a new version of
// it, which is checked and saved as any other would be: it has to be valid as
// things now stand, its launcher is asked first if it would launch something
// else, and its workers are replaced if so. A pool that's been deleted is made
// again. Whether it changed anything, and the version the pool is then at.
export function restorePool(
  state: State,
  workspace: Workspace,
  name: string,
  version: number,
  gate: Gate,
): PoolError | { version: number; changed: boolean } {
  const target = state.sql.get<{ definition: string | null }>(
    "SELECT definition FROM pool_versions WHERE workspace_id = ? AND name = ? AND version = ?",
    workspace.id,
    name,
    version,
  );
  if (!target) return { status: 404, error: "not_found" };
  // (Deleting it is how a pool is put back to that.)
  if (target.definition === null) return { status: 409, error: "version_deleted" };
  const parsed = parsePool(state, readDefinition(target.definition));
  if ("error" in parsed) return { invalid: parsed.error };
  const pool = parsed.ok;
  const missing = missingSecrets(state, workspace.name, pool);
  if (missing.length > 0) return secretsNotFound(missing);
  const row = poolRow(state, workspace.id, name);
  if (row && canonical(pool) === row.definition) return { version: row.version, changed: false };
  const refused = gate(workspace, relaunches(row, pool) ? [[name, pool]] : []);
  if (refused) return refused;
  save(state, workspace.id, name, pool, version);
  return { version: poolRow(state, workspace.id, name)!.version, changed: true };
}

const poolsHash = (rows: PoolRow[]) =>
  sha256(rows.map((r) => `${r.name}:${r.definition}`).join("\0"));

// As the API gives a pool back, for export: empty tags are left out.
function configValue(definition: Obj): Obj {
  const { provides, accepts, launcher, ...rest } = definition;
  const config: Obj = { ...rest };
  if (isObj(provides) && Object.keys(provides).length > 0) config["provides"] = provides;
  if (isObj(accepts) && Object.keys(accepts).length > 0) config["accepts"] = accepts;
  if (launcher) config["launcher"] = launcher;
  return config;
}

export function getPools(state: State, workspaceId: number): { pools: Obj; hash: string } {
  const rows = poolRows(state, workspaceId);
  const pools: Obj = {};
  for (const row of rows) pools[row.name] = configValue(readDefinition(row.definition));
  return { pools, hash: poolsHash(rows) };
}

// Replaces every pool in the workspace at once, unless they've changed since the
// caller looked. A pool that's kept keeps whether it's disabled.
export function replacePools(
  state: State,
  workspace: Workspace,
  pools: { [name: string]: Obj },
  expected: string | null,
  gate: Gate,
): PoolError | null {
  for (const pool of Object.values(pools)) {
    const missing = missingSecrets(state, workspace.name, pool);
    if (missing.length > 0) return secretsNotFound(missing);
  }
  const rows = poolRows(state, workspace.id);
  if (expected !== null && poolsHash(rows) !== expected) {
    return {
      status: 412,
      error: "conflict",
      details: { message: "Pool configuration has changed" },
    };
  }
  // All of them or none: one that wouldn't launch stops the lot.
  const current = new Map(rows.map((r) => [r.name, r]));
  const changed = Object.entries(pools).filter(
    ([name, pool]) => current.get(name)?.definition !== canonical(pool),
  );
  const asked = changed.filter(([name, pool]) => relaunches(current.get(name), pool));
  const refused = gate(workspace, asked);
  if (refused) return refused;
  for (const row of rows) {
    if (Object.hasOwn(pools, row.name)) continue;
    deletePool(state, workspace.id, row.name);
  }
  for (const [name, pool] of changed) save(state, workspace.id, name, pool);
  return null;
}

export function parsePools(state: State, value: Json | undefined): Parsed<{ [name: string]: Obj }> {
  if (!isObj(value)) return { error: "invalid" };
  const pools: { [name: string]: Obj } = {};
  for (const [name, pool] of Object.entries(value)) {
    if (!validPoolName(name)) return { error: { [name]: "invalid_name" } };
    const parsed = parsePool(state, pool);
    if ("error" in parsed) return { error: { [name]: parsed.error } };
    pools[name] = parsed.ok;
  }
  return { ok: pools };
}

// A pool as it's shown, at one of its versions.
function shownPool(definition: Obj, version: number): Obj {
  const { modules, provides, accepts, launcher, ...settings } = definition;
  return {
    modules: modules ?? [],
    provides: provides ?? {},
    accepts: accepts ?? {},
    launcher: launcher ?? null,
    // Which of its versions this is, to tell a worker from an earlier one by.
    version,
    ...settings,
  };
}

// As the topics show a pool.
function poolValue(state: State, row: PoolRow): Json {
  const failing = poolFailing(state, row.workspace_id, row.name);
  return {
    ...shownPool(readDefinition(row.definition), row.version),
    state: row.disabled === 1 ? "disabled" : "active",
    // Only while its launches are failing.
    ...(failing ? { failing } : {}),
  };
}

export function poolsTopic(state: State, workspace: string) {
  return {
    root: [],
    full: () => {
      const id = liveWorkspaceId(state, workspace);
      if (id === undefined) return undefined;
      const value: Obj = {};
      for (const row of poolRows(state, id)) value[row.name] = poolValue(state, row);
      return value;
    },
    part: (name: string) => {
      const id = liveWorkspaceId(state, workspace);
      const row = id === undefined ? undefined : poolRow(state, id, name);
      return row && poolValue(state, row);
    },
  };
}

// The pool and the workers launched for it. A pool that's been removed, or not
// yet defined, is null, and its workers are still followed as they stop.
export function poolTopic(state: State, workspace: string, name: string) {
  return {
    root: [],
    full: () => {
      const id = liveWorkspaceId(state, workspace);
      if (id === undefined) return undefined;
      const row = poolRow(state, id, name);
      return { pool: row ? poolValue(state, row) : null, workers: workersValue(state, id, name) };
    },
  };
}
