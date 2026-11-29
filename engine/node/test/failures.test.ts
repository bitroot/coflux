// An operation or a wake that throws, and what it leaves behind.

import assert from "node:assert/strict";
import { test } from "node:test";
import { setup } from "./harness.ts";

test("a failed operation sends nothing and leaves nothing behind", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const before = harness.sent.length;
  // Failing part way through, once the run is written.
  harness.sql.run(
    "CREATE TRIGGER fail BEFORE INSERT ON steps BEGIN SELECT RAISE(ABORT, 'failed'); END",
  );
  assert.throws(() => harness.submit(workspace));
  harness.sql.run("DROP TRIGGER fail");
  assert.equal(harness.sent.length, before);
  const { count } = harness.sql.get<{ count: number }>("SELECT count(*) AS count FROM runs")!;
  assert.equal(count, 0);
});

test("a wake that fails still sets the timer again", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  harness.submit(workspace);
  harness.disconnect("a");
  const deadline = harness.wakeAt!;
  const run = harness.sql.run.bind(harness.sql);
  harness.sql.run = (sql, ...params) => {
    if (sql.includes("expired_at = ?")) throw new Error("disk full");
    return run(sql, ...params);
  };
  harness.now = deadline;
  harness.wakeAt = null;
  assert.throws(() => harness.engine.wake(), /disk full/);
  // Held back, rather than set for a time that's already due, and longer each time.
  assert.equal(harness.wakeAt, deadline + 1000);
  harness.now = deadline + 1000;
  assert.throws(() => harness.engine.wake(), /disk full/);
  assert.equal(harness.wakeAt, deadline + 3000);

  harness.sql.run = run;
  harness.now = deadline + 3000;
  harness.engine.wake();
  assert.equal(
    harness.sql.get<{ n: number }>("SELECT COUNT(*) AS n FROM sessions WHERE expired_at IS NULL")!.n,
    0,
  );
});
