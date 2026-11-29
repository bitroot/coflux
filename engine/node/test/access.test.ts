// Scopes: the patterns that select workspaces, and what a grant of them reaches.

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  contains,
  covers,
  coversAny,
  specificity,
  validScope,
} from "../../core/src/auth.ts";

test("an exact scope selects that workspace and no other", () => {
  assert.ok(covers("development", "development"));
  assert.ok(!covers("development", "development/joe"));
  assert.ok(!covers("development", "development-2"));
});

test("a prefix scope selects what's under it, at any depth, but not what it names", () => {
  assert.ok(covers("development/*", "development/joe"));
  assert.ok(covers("development/*", "development/joe/feature-1"));
  assert.ok(!covers("development/*", "development"));
});

test("a prefix stops at a segment boundary", () => {
  assert.ok(!covers("development/*", "development-2/joe"));
  assert.ok(!covers("dev/*", "devops/thing"));
});

test("'*' selects every workspace", () => {
  assert.ok(covers("*", "development"));
  assert.ok(covers("*", "development/joe/feature-1"));
});

test("covering a workspace and everything under it takes both scopes", () => {
  const scopes = ["development", "development/*"];
  assert.ok(coversAny(scopes, "development"));
  assert.ok(coversAny(scopes, "development/joe"));
  assert.ok(!coversAny(scopes, "development-2"));
});

test("a scope contains itself, '*' contains everything, and nothing else contains '*'", () => {
  for (const scope of ["development", "development/*", "*"]) assert.ok(contains(scope, scope));
  assert.ok(contains("*", "development"));
  assert.ok(contains("*", "development/*"));
  assert.ok(!contains("development", "*"));
  assert.ok(!contains("development/*", "*"));
});

test("a prefix contains the scopes beneath it, but not the workspace it names", () => {
  assert.ok(contains("development/*", "development/joe"));
  assert.ok(contains("development/*", "development/joe/*"));
  assert.ok(contains("development/*", "development/joe/feature-1"));
  assert.ok(!contains("development/*", "development"));
});

test("an exact scope contains only itself", () => {
  assert.ok(!contains("development", "development/joe"));
  assert.ok(!contains("development", "development/*"));
});

test("containment stops at a segment boundary", () => {
  assert.ok(!contains("dev/*", "devops/*"));
  assert.ok(!contains("dev/*", "devops"));
});

// Holding one workspace is not holding a scope that reaches others.
test("covering a workspace is not containing a scope that names it", () => {
  assert.ok(covers("staging", "staging"));
  assert.ok(!contains("staging", "staging/*"));
});

test("a scope is '*', a workspace name, or one with '/*'", () => {
  for (const scope of ["*", "development", "development/joe", "development/*", "development/joe/*"]) {
    assert.ok(validScope(scope), scope);
  }
  for (const scope of ["", "/*", "development/", "not valid!", null, ["development"]]) {
    assert.ok(!validScope(scope), JSON.stringify(scope));
  }
});

test("the nearest scope wins: exact, then longer prefix, then '*'", () => {
  const nearest = (scopes: string[]) =>
    scopes.reduce((a, b) => (specificity(b) > specificity(a) ? b : a));
  const scopes = ["*", "development/*", "development/joe/*", "development/joe/feature-1"];
  assert.equal(nearest(scopes), "development/joe/feature-1");
  assert.equal(nearest(scopes.slice(0, 3)), "development/joe/*");
  assert.ok(specificity("development/joe") > specificity("development/joe/very/long/*"));
});
