const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");
const { DagConfSheet } = require("../src/dagConfSheet");
const { DagConfCache, normalizeFields, parseSheet, planWrite } = require("../src/dagConfCache");

function sample() {
  return {
    sheetId: 0, rowCount: 1000,
    rows: [
      ["dag_name", "keys", "alias", "tips"],
      ["first", "shop", "Shop", "one\ntwo"],
      ["second", "category", "分类", ""],
      ["first", "region", "", ""],
    ],
  };
}

async function fixture(t, overrides = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dag-conf-"));
  const io = {
    reads: 0, writes: [], remote: sample(),
    async read() {
      this.reads++;
      return structuredClone(this.remote);
    },
    async write(sheet, changed) {
      this.writes.push({ sheet, changed });
      this.remote = structuredClone(sheet);
    },
    ...overrides,
  };
  const caches = [];
  t.after(async () => {
    await Promise.all(caches.map(c => c.close()));
    fs.rmSync(dir, { recursive: true, force: true });
  });
  async function boot(source = "a") {
    const cache = await DagConfCache.open(dir, { spreadsheetId: source, sheetName: "test" }, io);
    caches.push(cache);
    return cache;
  }
  return { io, boot, cache: await boot() };
}

test("sheet rows support sparse groups, aligned blanks, multiline tips and case-sensitive keys", () => {
  const sheet = sample();
  sheet.rows.splice(2, 0, ["", "", "", ""]);
  assert.deepEqual(parseSheet(sheet).get("first"), [
    { key: "shop", alias: "Shop", tips: "one\ntwo" },
    { key: "region", alias: "", tips: "" },
  ]);
  assert.equal(normalizeFields("a", [{ key: " x " }, { key: "X" }])[0].key, "x");
  for (const fields of [null, [{}], [{ key: "  " }], [{ key: "a" }, { key: " a " }],
    [{ key: "constructor" }], [{ key: "__proto__" }], [{ key: "b", tips: {} }],
    [{ key: "a", alias: "a".repeat(513) }], Array(129).fill({ key: "x" })]) {
    assert.throws(() => normalizeFields("first", fields), { code: "INVALID_DAG_CONF" });
  }
  assert.throws(() => normalizeFields("../wrong", []), { status: 400 });
  sheet.rows[0].reverse();
  assert.throws(() => parseSheet(sheet), /header/);
});

test("Sheet client reads just A:D in one request and writes literal values in one non-returning batch", async () => {
  const sheet = new DagConfSheet({ spreadsheetId: "mock", sheetName: "Team's tab" });
  const calls = [];
  const data = sample();
  sheet.request = async options => {
    calls.push(options);
    return { sheets: [{
      properties: { title: "Team's tab", sheetId: 0, gridProperties: { rowCount: 1000 } },
      data: [{ rowData: data.rows.map(row => ({
        values: row.map(stringValue => ({ userEnteredValue: { stringValue } })),
      })) }],
    }] };
  };
  assert.deepEqual(await sheet.read(), data);
  assert.equal(calls[0].params.ranges, "'Team''s tab'!A:D");
  const fields = [{ key: "edited", alias: "=raw", tips: "a\nb" }];
  const plan = planWrite(data, { dagId: "first", fields });
  assert.deepEqual(plan.changed, [1, 3]);
  assert.deepEqual(plan.sheet.rows[2], data.rows[2]);
  await sheet.write(plan.sheet, plan.changed);
  assert.equal(calls.length, 2);
  const write = calls[1];
  assert.equal(write.method, "POST");
  assert.ok(write.url.endsWith("mock:batchUpdate"));
  assert.equal(write.data.includeSpreadsheetInResponse, false);
  const updates = write.data.requests.filter(r => r.updateCells).map(r => r.updateCells);
  assert.deepEqual(updates.map(r => r.start.rowIndex), [1, 3]);
  assert.deepEqual(updates[0].rows[0].values[2].userEnteredValue, { stringValue: "=raw" });
  assert.deepEqual(updates[1].rows[0].values, [{}, {}, {}, {}]);
  assert.deepEqual(planWrite(plan.sheet, { dagId: "first", fields }).changed, []);
  await sheet.write(plan.sheet, []);
  assert.equal(calls.length, 2);
});

test("startup plus fixed 30-minute refresh; saves edit only one DAG, deleting all removes its mapping", async t => {
  const { io, cache } = await fixture(t);
  let tick;
  t.mock.method(global, "setInterval", (fn, delay) => {
    assert.equal(delay, 1800000);
    tick = fn;
    return { unref() {} };
  });
  await cache.start();
  const first = cache.mapping[0];
  await cache.save("first", [{ key: "a" }, { key: "b" }, { key: "c" }], first.revision);
  await cache.running;
  assert.deepEqual(cache.mapping[0].keys, ["a", "b", "c"]);
  assert.deepEqual(io.remote.rows[2], sample().rows[2]);
  assert.equal(io.reads, 1);
  await cache.save("first", [], cache.mapping[0].revision);
  await cache.running;
  assert.equal(cache.mapping.length, 1);
  assert.equal(cache.mapping[0].dag_name, "second");
  assert.equal(io.reads, 1);
  io.remote.rows[2][3] = "changed in Google";
  await tick();
  assert.equal(io.reads, 2);
  assert.deepEqual(cache.mapping[0].tips, ["changed in Google"]);
  assert.equal(io.writes.length, 2);
});

test("a late refresh cannot erase edits; obsolete editor revisions conflict and writes stay serialized", async t => {
  const { io, cache } = await fixture(t);
  await cache.start();
  const first = cache.mapping[0];
  let unblockRead, unblockWrite;
  let signalWrite;
  const writeStarted = new Promise(resolve => { signalWrite = resolve; });
  io.read = () => new Promise(resolve => { unblockRead = resolve; });
  io.write = (sheet, changed) => {
    io.writes.push({ sheet, changed });
    if (io.writes.length === 1) return new Promise(resolve => {
      unblockWrite = resolve;
      signalWrite();
    });
  };
  const syncing = cache.sync(true);
  await cache.save("first", [{ key: "local" }], first.revision);
  await assert.rejects(cache.save("first", [], first.revision), { status: 409 });
  assert.deepEqual(cache.mapping[0].keys, ["local"]);
  assert.equal(io.writes.length, 0);
  const remote = sample();
  remote.rows[2][2] = "External edit";
  unblockRead(remote);
  await writeStarted;
  await cache.save("first", [{ key: "newest" }], cache.mapping[0].revision);
  assert.equal(io.writes.length, 1);
  assert.deepEqual(cache.mapping[0].keys, ["newest"]);
  unblockWrite();
  await syncing;
  assert.equal(io.writes.length, 2);
  assert.equal(io.writes[1].sheet.rows[1][1], "newest");
  assert.equal(io.writes[1].sheet.rows[2][2], "External edit");
  assert.deepEqual(cache.status.pending, []);
});

test("transient write failure retries without reading Sheets or leaking remote diagnostics", async t => {
  let failures = 1;
  let retry;
  const { io, cache } = await fixture(t, {
    async write() {
      if (failures--) throw new Error("sensitive response contents");
    },
  });
  const warning = t.mock.method(console, "warn", () => {});
  await cache.start();
  t.mock.method(global, "setTimeout", (fn, delay) => {
    assert.equal(delay, 5000);
    retry = fn;
    return { unref() {} };
  });
  await cache.save("new", [{ key: "x" }], "");
  await cache.running;
  assert.equal(cache.status.writeFailed, true);
  assert.deepEqual(cache.status.pending, ["new"]);
  assert.doesNotMatch(JSON.stringify(warning.mock.calls[0].arguments), /sensitive/);
  retry();
  await cache.running;
  assert.equal(cache.status.writeFailed, false);
  assert.deepEqual(cache.status.pending, []);
  assert.equal(io.reads, 1);
});

test("offline restart retains last-known-good rows and unsynced changes, scoped to the Sheet", async t => {
  t.mock.method(console, "warn", () => {});
  const { io, cache, boot } = await fixture(t);
  await cache.start();
  const write = io.write;
  io.write = async () => { throw new Error("offline"); };
  await cache.save("second", [{ key: "after" }], cache.mapping[1].revision);
  await cache.running;
  await cache.close();

  const second = await boot();
  assert.deepEqual(second.mapping[1].keys, ["after"]);
  assert.deepEqual(second.status.pending, ["second"]);
  const elsewhere = await boot("b");
  assert.equal(elsewhere.status.ready, false);
  io.remote.rows[0][0] = "wrong header";
  await second.start();
  assert.equal(second.status.readFailed, true);
  assert.deepEqual(second.mapping[0].tips, ["one\ntwo", ""]);
  assert.deepEqual(second.status.pending, ["second"]);
  io.write = write;
  io.remote = sample();
  await second.sync(true);
  assert.equal(second.status.readFailed, false);
  assert.deepEqual(second.status.pending, []);
  assert.deepEqual(io.remote.rows[2], ["second", "after", "", ""]);
});

test("a lost acknowledgement followed by delete never leaves a phantom field on Sheets", async t => {
  t.mock.method(console, "warn", () => {});
  let retry;
  const { io, cache } = await fixture(t, {
    async write(sheet, changed) {
      for (const row of changed) this.remote.rows[row] = sheet.rows[row];
      this.writes.push(changed);
      if (this.writes.length === 1) throw new Error("lost acknowledgement");
    },
  });
  await cache.start();
  t.mock.method(global, "setTimeout", fn => {
    retry = fn;
    return { unref() {} };
  });
  await cache.save("new", [{ key: "test" }], "");
  await cache.running;
  const entry = cache.mapping.find(d => d.dag_name === "new");
  await cache.save("new", [], entry.revision);
  await cache.running;
  assert.deepEqual(cache.status.pending, ["new"]);
  assert.equal(cache.mapping.some(m => m.dag_name === "new"), false);
  retry();
  await cache.running;
  assert.equal(parseSheet(io.remote).has("new"), false);
  assert.equal(io.reads, 1);
  assert.deepEqual(cache.status.pending, []);
});

test("Google transport errors only expose sanitized status codes", async () => {
  const sheet = new DagConfSheet({ spreadsheetId: "mock", sheetName: "tab" });
  sheet.auth = { request: async () => {
    throw Object.assign(new Error("sensitive data"), { response: { status: 403 }, headers: "private" });
  } };
  await assert.rejects(sheet.read(), error => {
    assert.equal(error.code, 403);
    assert.doesNotMatch(error.message, /sensitive/);
    assert.equal(error.headers, undefined);
    return true;
  });
});
