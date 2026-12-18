const assert = require("node:assert/strict");
const test = require("node:test");
const { AirflowClient } = require("../src/airflowClient");

function fixtureClient() {
  const client = new AirflowClient({ owner: "Yona" });
  client.apiGetPaginated = async () => ({
    total_entries: 7,
    dags: [
      { dag_id: "alpha", owners: ["Shaun"] },
      { dag_id: "beta", owners: ["Yona"] },
      { dag_id: "gamma", owners: ["Team", "shaun.pan"] },
      { dag_id: "delta", owner: "Alice, Yona Zhu" },
      { dag_id: "epsilon", owners: ["Alice"] },
      { dag_id: "zeta", owners: ["Shaun"] },
      { dag_id: "empty", owners: [] },
    ],
  });
  return client;
}

test("Owner filter supports raw and slash-delimited regex expressions", async (t) => {
  const cases = [
    ["Shaun", ["alpha", "gamma", "zeta"]],
    ["^(shaun|yona)$", ["alpha", "beta", "zeta"]],
    ["^Yona", ["beta", "delta"]],
    ["\\.pan$", ["gamma"]],
    ["^Alice$", ["delta", "epsilon"]],
    ["/^shaun$/i", ["alpha", "zeta"]],
    ["/^shaun$/", []],
    ["/Shaun/g", ["alpha", "zeta"]],
    ["/Shaun/y", ["alpha", "zeta"]],
    ["^nobody$", []],
    ["", ["alpha", "beta", "delta", "empty", "epsilon", "gamma", "zeta"]],
    ["  ", ["alpha", "beta", "delta", "empty", "epsilon", "gamma", "zeta"]],
    [undefined, ["beta", "delta"]],
  ];
  for (const [owner, expected] of cases) {
    await t.test(String(owner), async () => {
      const result = await fixtureClient().listDags(owner);
      assert.deepEqual(result.dags.map((dag) => dag.dag_id), expected);
      assert.equal(result.total, expected.length);
      assert.equal(result.totalAirflow, 7);
    });
  }
});

test("invalid Owner expressions fail before requesting Airflow", async (t) => {
  for (const owner of ["[", "(Shaun", "\\", "/Shaun/z", "/Shaun/ii"]) {
    await t.test(owner, async () => {
      const client = fixtureClient();
      client.apiGetPaginated = async () => {
        assert.fail("An invalid pattern must not reach Airflow");
      };
      await assert.rejects(client.listDags(owner), {
        code: "INVALID_OWNER_REGEX",
        status: 400,
      });
    });
  }
});

test("listDagRuns pages from the requested offset, including servers with lower limits", async () => {
  const client = fixtureClient();
  let page;
  client.apiGet = async (path, query) => {
    assert.equal(path, "/api/v1/dags/a%2Fb/dagRuns");
    assert.deepEqual(query, { limit: 30, offset: 30, order_by: "-execution_date" });
    return page;
  };
  page = {
    dag_runs: [{ run_id: "a", logical_date: "2026-01-01" }, { run_id: "b", logical_date: "2026-01-02" }],
    total_entries: 42,
  };
  const first = await client.listDagRuns("a/b", "30", "30");
  assert.deepEqual(first.dag_runs.map(r => r.dag_run_id), ["b", "a"]);
  assert.equal(first.next_offset, 32);
  assert.equal(first.has_more, true);
  page.total_entries = 32;
  const last = await client.listDagRuns("a/b", 30, 30);
  assert.equal(last.next_offset, null);
  assert.equal(last.has_more, false);
  page = { dag_runs: [], total_entries: 42 };
  assert.equal((await client.listDagRuns("a/b", 30, 30)).has_more, false);
});

test("legacy DAG run listing keeps offset on fallback and supports absent totals", async () => {
  const client = fixtureClient();
  const queries = [];
  client.apiGet = async (_, query) => {
    queries.push(query);
    if (query.order_by) throw new Error("unsupported sort");
    return { dag_runs: [{ dag_run_id: "one" }] };
  };
  assert.equal((await client.listDagRuns("demo", 1, 3)).has_more, true);
  assert.deepEqual(queries[1], { limit: 1, offset: 3 });
  assert.equal((await client.listDagRuns("demo", 2)).has_more, false);
});

test("invalid run page parameters never reach Airflow", async () => {
  const client = fixtureClient();
  client.apiGet = async () => assert.fail("invalid request was sent");
  for (const [limit, offset] of [[0, 0], [101, 1], ["abc", 1], [2, -1], [5, 0.5], [25, "1e10"]]) {
    await assert.rejects(client.listDagRuns("demo", limit, offset), { status: 400 });
  }
});

test("tag catalogue covers DAGs outside the current Owner filter", async () => {
  const client = fixtureClient();
  client.apiGetPaginated = async () => ({ dags: [
    { dag_id: "a", owners: ["Yona"], tags: [{ name: "Listing" }] },
    { dag_id: "b", owners: ["Shaun"], tags: ["Paid Ads", "Listing"] },
  ] });
  const result = await client.listDags("Yona");
  assert.equal(result.dags.length, 1);
  assert.deepEqual(result.availableTags, ["Listing", "Paid Ads"]);
});

test("a timeout never switches sort order or doubles request time", async () => {
  const client = fixtureClient();
  let calls = 0;
  client.apiGet = async () => { calls++; throw new Error("timeout"); };
  await assert.rejects(client.listDagRuns("demo", 30, 30), /timeout/);
  assert.equal(calls, 1);
});
