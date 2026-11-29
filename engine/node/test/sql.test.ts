import { test } from "node:test";
import { cases } from "@coflux/core/conformance";
import { NodeSql } from "../src/sql.ts";

for (const { name, run } of cases) {
  test(name, () => {
    const sql = new NodeSql(":memory:");
    try {
      run(sql);
    } finally {
      sql.close();
    }
  });
}
