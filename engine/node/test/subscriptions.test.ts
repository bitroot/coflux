import assert from "node:assert/strict";
import { test } from "node:test";
import { Harness } from "./harness.ts";

test("unsubscribing stops a channel's updates and no other's, and the topic can be taken up again", () => {
  const harness = new Harness();
  const a1 = harness.subscribe("a", 1, "workspaces");
  const a2 = harness.subscribe("a", 2, "workspaces");
  const b1 = harness.subscribe("b", 1, "workspaces");
  const framesTo = (conn: string, channel: number) =>
    harness.sent.filter((s) => s.conn === conn && s.frame[1] === channel).length;

  harness.engine.message("a", JSON.stringify([3, 1]));
  const before = framesTo("a", 1);
  harness.post("create_workspace", { name: "one" });
  assert.equal(framesTo("a", 1), before);
  assert.equal(Object.keys(a2()).length, 1);
  assert.equal(Object.keys(b1()).length, 1);

  // With everyone gone, a new subscriber is sent what's there now.
  harness.engine.message("a", JSON.stringify([3, 2]));
  harness.disconnect("b");
  harness.post("create_workspace", { name: "two" });
  assert.equal(Object.keys(harness.subscribe("c", 1, "workspaces")()).length, 2);
  assert.equal(Object.keys(a1()).length, 0);
});
