// Values as workers send them, and as they're stored and published. The stored
// form is what the run topic shows, so reading a run involves no translation;
// the wire form is rebuilt when one goes back to a worker.

import { assetSummary } from "./assets.ts";
import { stepTarget } from "./runrows.ts";
import type { State } from "./state.ts";
import type { Json } from "./topics.ts";

export type Stored = { [key: string]: Json };

export function parseExecutionId(id: string) {
  const [run, step, attempt] = id.split(":");
  return { run: run!, step: Number(step), attempt: Number(attempt) };
}

function formatReference(reference: Json[], state: State): Json {
  switch (reference[0]) {
    case "fragment": {
      const [, format, blobKey, size, metadata] = reference;
      return { type: "fragment", format, blobKey, size, metadata } as Stored;
    }
    case "execution": {
      const id = reference[1] as string;
      const { run, step } = parseExecutionId(id);
      const row = stepTarget(state, run, step);
      return {
        type: "execution",
        executionId: id,
        module: row?.module ?? null,
        target: row?.target ?? null,
      };
    }
    case "asset": {
      const assetId = reference[1] as string;
      return { type: "asset", assetId, asset: assetSummary(state.sql, assetId) };
    }
    case "input":
      return { type: "input", inputId: reference[1] ?? null };
    default:
      return { type: reference[0] as string, id: reference[1] ?? null };
  }
}

function wireReference(reference: Stored): Json[] {
  switch (reference["type"]) {
    case "fragment":
      return [
        "fragment",
        reference["format"]!,
        reference["blobKey"]!,
        reference["size"]!,
        reference["metadata"]!,
      ];
    case "execution":
      return [
        "execution",
        reference["executionId"]!,
        reference["module"]!,
        reference["target"]!,
      ];
    case "asset": {
      const asset = reference["asset"] as Stored | null;
      return [
        "asset",
        reference["assetId"]!,
        asset?.["name"] ?? null,
        asset?.["totalCount"] ?? 0,
        asset?.["totalSize"] ?? 0,
      ];
    }
    case "input":
      return ["input", reference["inputId"]!];
    default:
      return [reference["type"] as string, reference["id"]!];
  }
}

// The runs a value as a worker sends it refers to, by its execution references:
// what formatting it reads. Nothing in its data is looked at.
export function referencedRuns(value: Json | undefined): string[] {
  if (!Array.isArray(value)) return [];
  const references = value[0] === "raw" ? value[2] : value[3];
  if (!Array.isArray(references)) return [];
  return references.flatMap((reference) =>
    Array.isArray(reference) && reference[0] === "execution" && typeof reference[1] === "string"
      ? [parseExecutionId(reference[1]).run]
      : [],
  );
}

export function formatValue(value: Json[], state: State): Stored {
  if (value[0] === "raw") {
    const references = (value[2] as Json[][]).map((r) => formatReference(r, state));
    return { type: "raw", data: value[1]!, references };
  }
  const references = (value[3] as Json[][]).map((r) => formatReference(r, state));
  return { type: "blob", key: value[1]!, size: value[2]!, references };
}

export function wireValue(value: Stored): Json[] {
  const references = (value["references"] as Stored[]).map(wireReference);
  return value["type"] === "raw"
    ? ["raw", value["data"]!, references]
    : ["blob", value["key"]!, value["size"]!, references];
}

// The executions a set of stored values refer to.
export function referencedExecutions(values: Stored[]): string[] {
  return values.flatMap((value) =>
    (value["references"] as Stored[])
      .filter((r) => r["type"] === "execution")
      .map((r) => r["executionId"] as string),
  );
}

// The execution references in the arguments a step waits for.
export function argumentReferences(args: Stored[], waitFor: number[] | undefined): Stored[] {
  const seen = new Map<string, Stored>();
  for (const index of waitFor ?? []) {
    const references = (args[index]?.["references"] ?? []) as Stored[];
    for (const reference of references) {
      if (reference["type"] === "execution") {
        seen.set(reference["executionId"] as string, reference);
      }
    }
  }
  return [...seen.values()];
}

function referenceKey(reference: Stored): Json[] {
  switch (reference["type"]) {
    case "fragment":
      return [1, reference["format"]!, reference["blobKey"]!, reference["metadata"]!];
    case "execution":
      return [2, reference["executionId"]!];
    case "asset":
      return [3, reference["assetId"]!];
    default:
      return [4, reference["inputId"] ?? reference["id"] ?? null];
  }
}

// What makes two values the same, for cache, defer and memo keys. A blob is its
// content hash, so the data itself needn't be involved.
export function valueKey(value: Stored): Json[] {
  const references = (value["references"] as Stored[]).map(referenceKey);
  return value["type"] === "raw"
    ? [1, value["data"]!, references]
    : [2, value["key"]!, references];
}

export const isNullValue = (value: Stored) =>
  value["type"] === "raw" &&
  value["data"] === null &&
  (value["references"] as Stored[]).length === 0;
