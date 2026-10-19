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
