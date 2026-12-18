const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

function browserFixture({ width = 1600, height = 900, fetch, seatalkSdk, search = "" } = {}) {
  const nodes = new Map();
  const listeners = new Map();
  const clearedIntervals = [];
  function node(id) {
    if (!nodes.has(id)) {
      nodes.set(id, {
        hidden: id !== "appShell",
        textContent: "",
        value: "",
        style: { setProperty() {} },
        children: [],
        addEventListener() {},
        querySelectorAll: () => [],
        querySelector: () => null,
        contains: () => false,
        classList: { toggle() {} },
        focus() { this.focused = true; },
        appendChild(child) { this.children.push(child); },
        replaceChildren() { this.children = []; },
      });
    }
    return nodes.get(id);
  }
  const window = {
    st: seatalkSdk,
    location: { search },
    innerWidth: width,
    innerHeight: height,
    matchMedia: () => ({ matches: window.innerWidth <= 900 }),
    clearTimeout() {},
    setTimeout() { return 1; },
    addEventListener(name, callback) { listeners.set(name, callback); },
    dispatchEvent(event) { listeners.get(event.type)?.(event); },
  };
  const document = {
    documentElement: {},
    body: { dataset: {} },
    addEventListener() {}, // Do not auto-run DOMContentLoaded; tests call init explicitly.
    getElementById: node,
    querySelectorAll: () => [...nodes.entries()]
      .filter(([id]) => id.endsWith("Modal")).map(([, element]) => element),
    createElement: () => ({ remove() {} }),
  };
  const context = vm.createContext({
    window,
    document,
    fetch: fetch || (async () => { throw new Error("Unexpected network request"); }),
    CustomEvent: class {
      constructor(type, options) { this.type = type; this.detail = options.detail; }
    },
    requestAnimationFrame: (callback) => callback(),
    setTimeout() { return 1; },
    clearInterval: (id) => clearedIntervals.push(id),
    CSS: { escape: String },
    URLSearchParams,
  });
  for (const file of ["apiClient.js", "renderer.js", "admin.js"]) {
    const source = fs.readFileSync(path.join(__dirname, "..", "public", file), "utf8");
    vm.runInContext(source, context, { filename: file });
  }
  const harness = vm.runInContext(`({
    state, elements, cacheElements, init, checkViewportSize,
    closeViewportWarning, showAccessDenied, maybeOpenGuideTips, showToast,
    loadWorkspace, applySettings, renderDagConfFields, buildDagRunConf,
    consumeRunPage, loadMoreRuns, getDagCategoryFilters, getVisibleDags,
    saveLastView, queuePreferences, flushPreferences, refreshSelectedDag
  })`, context);
  harness.cacheElements();
  harness.state.lastView.guideTipsSeen = true;
  return { ...harness, window, clearedIntervals };
}

test("mobile layout never displays the desktop viewport warning", () => {
  for (const [width, height] of [[390, 844], [844, 390], [390, 280], [900, 640]]) {
    const fixture = browserFixture({ width, height });
    fixture.checkViewportSize({ force: true });
    assert.equal(fixture.state.viewportIsTooSmall, false, `${width}x${height}`);
    assert.equal(fixture.elements.viewportWarningModal.hidden, true);
  }
});

test("desktop layout retains width and height warning thresholds", () => {
  for (const [width, height, shouldWarn] of [
    [901, 800, true], [1199, 800, true], [1400, 639, true],
    [1200, 640, false], [1600, 900, false],
  ]) {
    const fixture = browserFixture({ width, height });
    fixture.checkViewportSize({ force: true });
    assert.equal(fixture.elements.viewportWarningModal.hidden, !shouldWarn, `${width}x${height}`);
  }
});

test("entering mobile mode closes a desktop warning and resets its dismissal", () => {
  const fixture = browserFixture({ width: 1000, height: 800 });
  fixture.checkViewportSize();
  assert.equal(fixture.elements.viewportWarningModal.hidden, false);
  fixture.window.innerWidth = 390;
  fixture.checkViewportSize();
  assert.equal(fixture.elements.viewportWarningModal.hidden, true);
  assert.equal(fixture.state.viewportIsTooSmall, false);
  assert.equal(fixture.state.viewportWarningDismissed, false);
  fixture.window.innerWidth = 1000;
  fixture.checkViewportSize();
  assert.equal(fixture.elements.viewportWarningModal.hidden, false);
});

test("a dismissed desktop warning stays closed until the viewport recovers", () => {
  const fixture = browserFixture({ width: 1000, height: 800 });
  fixture.checkViewportSize();
  fixture.closeViewportWarning();
  fixture.checkViewportSize({ force: true });
  assert.equal(fixture.elements.viewportWarningModal.hidden, true);
  fixture.window.innerWidth = 1600;
  fixture.checkViewportSize();
  fixture.window.innerWidth = 1000;
  fixture.checkViewportSize();
  assert.equal(fixture.elements.viewportWarningModal.hidden, false);
});

test("denied users cannot keep viewing the workspace, polling, or opening warnings", () => {
  const fixture = browserFixture({ width: 1000, height: 800 });
  fixture.state.pollingTimer = 42;
  fixture.state.hasInitialized = true;
  fixture.state.lastView.guideTipsSeen = false;
  fixture.checkViewportSize();
  fixture.showAccessDenied("邮箱不符合访问条件");
  assert.equal(fixture.elements.appShell.hidden, true);
  assert.equal(fixture.elements.accessDeniedView.hidden, false);
  assert.equal(fixture.elements.accessDeniedView.focused, true);
  assert.equal(fixture.elements.accessDeniedMessage.textContent, "邮箱不符合访问条件");
  assert.deepEqual(fixture.clearedIntervals, [42]);
  fixture.checkViewportSize({ force: true });
  fixture.maybeOpenGuideTips();
  fixture.showToast("This should not appear");
  assert.equal(fixture.elements.viewportWarningModal.hidden, true);
  assert.equal(fixture.elements.guideTipsModal.hidden, true);
  assert.equal(fixture.elements.toastHost.children.length, 0);
});

test("an email-denied startup stops before requesting init or Airflow data", async () => {
  const calls = [];
  const message = "访问受限：仅允许邮箱包含 lovito 的用户查看任务中心。";
  const fixture = browserFixture({
    width: 390,
    height: 844,
    fetch: async (url) => {
      calls.push(url);
      if (url === "/api/auth/status") {
        return { ok: true, text: async () => JSON.stringify({ authenticated: false, devAuthAvailable: true }) };
      }
      if (url === "/api/auth/dev") {
        return { ok: false, status: 403, text: async () => JSON.stringify({ error: "EMAIL_NOT_ALLOWED", message }) };
      }
      throw new Error(`Unexpected API: ${url}`);
    },
  });
  await fixture.init();
  assert.deepEqual(calls, ["/api/auth/status", "/api/auth/dev"]);
  assert.equal(fixture.state.accessDenied, true);
  assert.equal(fixture.elements.appShell.hidden, true);
  assert.equal(fixture.elements.accessDeniedView.hidden, false);
  assert.equal(fixture.elements.accessDeniedMessage.textContent, message);
  assert.equal(fixture.elements.viewportWarningModal.hidden, true);
  assert.equal(fixture.elements.guideTipsModal.hidden, true);
});

test("clearing the Owner filter sends an explicit empty query instead of restoring the default", async () => {
  const calls = [];
  const fixture = browserFixture({
    fetch: async (url) => {
      calls.push(url);
      return { ok: true, text: async () => JSON.stringify({ authenticated: true, dags: [] }) };
    },
  });
  await fixture.window.airflowApp.listDags("");
  assert.deepEqual(calls, ["/api/auth/status", "/api/airflow/dags?owner="]);
});

function jsonResponse(data, status = 200) {
  return { ok: status >= 200 && status < 300, status, text: async () => JSON.stringify(data) };
}

test("each app candidate gets a fresh SDK token after a consuming 2002 rejection", async () => {
  let sdkCalls = 0;
  const unusedTokens = new Set();
  const loginBodies = [];
  const fixture = browserFixture({
    seatalkSdk: {
      clientInfo: { app: "SeaTalk" },
      getSSOToken: async () => {
        const token = `one-use-token-${++sdkCalls}`;
        unusedTokens.add(token);
        return token;
      },
    },
    fetch: async (url, options) => {
      if (url === "/api/auth/status") {
        return jsonResponse({ authenticated: false, seatalkAppCount: 2 });
      }
      assert.equal(url, "/api/auth/seatalk");
      const body = JSON.parse(options.body);
      loginBodies.push(body);
      if (!unusedTokens.delete(body.ssoToken)) {
        return jsonResponse({ error: "INVALID_SEATALK_SSO_TOKEN", message: "provider 2000" }, 401);
      }
      if (body.appIndex === 1) {
        return jsonResponse({ error: "INVALID_SEATALK_SSO_TOKEN", message: "provider 2002" }, 401);
      }
      return jsonResponse({ user: { email: "user@lovito.com" } });
    },
  });
  const result = await fixture.window.airflowApp.loginWithSeaTalk();
  assert.equal(result.authenticated, true);
  assert.equal(result.user.email, "user@lovito.com");
  assert.equal(sdkCalls, 2);
  assert.deepEqual(loginBodies, [
    { ssoToken: "one-use-token-1", appIndex: 1 },
    { ssoToken: "one-use-token-2", appIndex: 2 },
  ]);
});

test("a successful first app stops SDK requests immediately", async () => {
  let sdkCalls = 0;
  const fixture = browserFixture({
    seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => `fresh-${++sdkCalls}` },
    fetch: async (url, options) => {
      if (url === "/api/auth/status") return jsonResponse({ authenticated: false, seatalkAppCount: 2 });
      assert.equal(JSON.parse(options.body).appIndex, 1);
      return jsonResponse({ user: { email: "user@lovito.com" } });
    },
  });
  assert.equal((await fixture.window.airflowApp.loginWithSeaTalk()).authenticated, true);
  assert.equal(sdkCalls, 1);
});

test("an unavailable app uses a new token for the next candidate, never dev auth", async () => {
  let sdkCalls = 0;
  const loginBodies = [];
  const fixture = browserFixture({
    seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => `fresh-${++sdkCalls}` },
    fetch: async (url, options) => {
      if (url === "/api/auth/status") return jsonResponse({ authenticated: false, seatalkAppCount: 2, devAuthAvailable: true });
      assert.equal(url, "/api/auth/seatalk");
      const body = JSON.parse(options.body);
      loginBodies.push(body);
      return body.appIndex === 1
        ? jsonResponse({ error: "SEATALK_UNAVAILABLE", message: "temporarily unavailable" }, 502)
        : jsonResponse({ user: { email: "user@lovito.com" } });
    },
  });
  assert.equal((await fixture.window.airflowApp.loginWithSeaTalk()).authenticated, true);
  assert.equal(sdkCalls, 2);
  assert.notEqual(loginBodies[0].ssoToken, loginBodies[1].ssoToken);
});

test("Lovito email rejection does not try another app or request another SSO token", async () => {
  let sdkCalls = 0;
  const calls = [];
  const fixture = browserFixture({
    seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => `fresh-${++sdkCalls}` },
    fetch: async (url) => {
      calls.push(url);
      return url === "/api/auth/status"
        ? jsonResponse({ authenticated: false, seatalkAppCount: 2, devAuthAvailable: true })
        : jsonResponse({ error: "EMAIL_NOT_ALLOWED", message: "访问受限" }, 403);
    },
  });
  await fixture.init();
  assert.equal(sdkCalls, 1);
  assert.equal(fixture.state.accessDenied, true);
  assert.deepEqual(calls, ["/api/auth/status", "/api/auth/seatalk"]);
});

test("invalid SDK token formats fail before the authentication API is called", async () => {
  for (const token of ["", "  ", { token: "private-token" }]) {
    const calls = [];
    const fixture = browserFixture({
      seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => token },
      fetch: async (url) => {
        calls.push(url);
        return jsonResponse({ authenticated: false, seatalkAppCount: 2 });
      },
    });
    await assert.rejects(fixture.window.airflowApp.loginWithSeaTalk(), /SDK 未返回有效/);
    assert.deepEqual(calls, ["/api/auth/status"]);
  }
});

test("all rejected app candidates are bounded and cannot fall back to development auth", async () => {
  let sdkCalls = 0;
  const loginBodies = [];
  const fixture = browserFixture({
    seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => `fresh-${++sdkCalls}` },
    fetch: async (url, options) => {
      if (url === "/api/auth/status") return jsonResponse({ authenticated: false, seatalkAppCount: 2, devAuthAvailable: true });
      assert.equal(url, "/api/auth/seatalk");
      loginBodies.push(JSON.parse(options.body));
      return jsonResponse({ error: "INVALID_SEATALK_SSO_TOKEN", message: "verification rejected" }, 401);
    },
  });
  await assert.rejects(fixture.window.airflowApp.getInit(), { status: 401 });
  assert.equal(sdkCalls, 2);
  assert.deepEqual(loginBodies.map((body) => body.appIndex), [1, 2]);
  assert.equal(new Set(loginBodies.map((body) => body.ssoToken)).size, 2);
});

test("a pinned second-app entry verifies it directly using only one fresh token", async () => {
  let sdkCalls = 0;
  const fixture = browserFixture({
    search: "?seatalkApp=2",
    seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => `fresh-${++sdkCalls}` },
    fetch: async (url, options) => {
      if (url === "/api/auth/status") return jsonResponse({ authenticated: false, seatalkAppCount: 2 });
      assert.equal(url, "/api/auth/seatalk");
      assert.equal(JSON.parse(options.body).appIndex, 2);
      return jsonResponse({ user: { email: "user@lovito.com" } });
    },
  });
  assert.equal((await fixture.window.airflowApp.loginWithSeaTalk()).authenticated, true);
  assert.equal(sdkCalls, 1);
});

test("invalid pinned app entries stop before requesting an SSO token", async () => {
  for (const value of ["0", "3", "bad", "", "1.5"]) {
    let sdkCalls = 0;
    const fixture = browserFixture({
      search: `?seatalkApp=${value}`,
      seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => `fresh-${++sdkCalls}` },
      fetch: async (url) => {
        assert.equal(url, "/api/auth/status");
        return jsonResponse({ authenticated: false, seatalkAppCount: 2 });
      },
    });
    await assert.rejects(fixture.window.airflowApp.loginWithSeaTalk(), /入口参数无效/);
    assert.equal(sdkCalls, 0);
  }
});

test("a repeated SDK token is never submitted to the next app", async () => {
  let sdkCalls = 0;
  const loginBodies = [];
  const fixture = browserFixture({
    seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => { sdkCalls += 1; return "repeated-token"; } },
    fetch: async (url, options) => {
      if (url === "/api/auth/status") return jsonResponse({ authenticated: false, seatalkAppCount: 2, devAuthAvailable: true });
      assert.equal(url, "/api/auth/seatalk");
      loginBodies.push(JSON.parse(options.body));
      return jsonResponse({ error: "INVALID_SEATALK_SSO_TOKEN", message: "verification rejected" }, 401);
    },
  });
  await assert.rejects(fixture.window.airflowApp.loginWithSeaTalk(), /重复返回已使用/);
  assert.equal(sdkCalls, 2);
  assert.deepEqual(loginBodies, [{ ssoToken: "repeated-token", appIndex: 1 }]);
});

test("a pinned failed app cannot fall back to another app or development auth", async () => {
  let sdkCalls = 0;
  const loginBodies = [];
  const fixture = browserFixture({
    search: "?seatalkApp=1",
    seatalkSdk: { clientInfo: { app: "seatalk" }, getSSOToken: async () => `fresh-${++sdkCalls}` },
    fetch: async (url, options) => {
      if (url === "/api/auth/status") return jsonResponse({ authenticated: false, seatalkAppCount: 2, devAuthAvailable: true });
      assert.equal(url, "/api/auth/seatalk");
      loginBodies.push(JSON.parse(options.body));
      return jsonResponse({ error: "INVALID_SEATALK_SSO_TOKEN", message: "verification rejected" }, 401);
    },
  });
  await assert.rejects(fixture.window.airflowApp.loginWithSeaTalk(), { status: 401 });
  assert.equal(sdkCalls, 1);
  assert.equal(loginBodies.length, 1);
});

function workspaceFixture(view = {}, isAdmin = true) {
  const f = browserFixture({ width: 390 });
  f.state.isMobileViewport = true;
  f.window.airflowApp.saveState = async () => {};
  f.loadWorkspace({
    config: {
      serviceId: "main", owner: "Shaun", services: [{ id: "main" }],
      canToggleDag: isAdmin, authUser: { isAdmin }, dagConfStatus: { ready: true },
      dagConfFieldMapping: [{ dag_name: "demo", keys: ["site"], alias: ["站点"], tips: ["BR"] }],
    },
    state: view,
  });
  return f;
}

test("loadWorkspace restores empty owner, query, mobile view and toggles; help is seen only once", async () => {
  const f = workspaceFixture({ owner: "", dagSearch: "ABC", mobileView: "log", autoTail: false });
  const saved = [];
  f.window.airflowApp.saveState = async patch => saved.push(patch);
  assert.equal(f.elements.ownerInput.value, "");
  assert.equal(f.elements.dagSearchInput.value, "ABC");
  assert.equal(f.state.dagSearch, "abc");
  assert.equal(f.state.autoTail, false);
  assert.equal(f.state.mobileView, "log");
  f.maybeOpenGuideTips();
  assert.equal(f.elements.guideTipsModal.hidden, false);
  await f.flushPreferences();
  assert.equal(saved.length, 1);
  assert.equal(saved[0].guideTipsSeen, true);
  f.elements.guideTipsModal.hidden = true;
  f.maybeOpenGuideTips();
  assert.equal(f.elements.guideTipsModal.hidden, true);
});

test("preference queue coalesces rapid state changes without reverting the latest run", async () => {
  const f = workspaceFixture();
  const saved = [];
  let unblock;
  f.window.airflowApp.saveState = patch => {
    saved.push(patch);
    if (saved.length === 1) return new Promise(resolve => { unblock = resolve; });
  };
  f.queuePreferences({ selectedDagRunId: "old" });
  f.queuePreferences({ selectedDagRunId: "next" });
  f.queuePreferences({ guideTipsSeen: true });
  f.queuePreferences({ selectedDagRunId: "new" });
  assert.equal(saved.length, 1);
  unblock();
  await f.flushPreferences();
  f.queuePreferences({ selectedDagRunId: "new" });
  assert.equal(saved.length, 2);
  assert.equal(saved[1].selectedDagRunId, "new");
  assert.equal(saved[1].guideTipsSeen, true);
});

test("refreshing controls enforces live roles, excludes emails and falls back when the active tag is hidden", () => {
  const f = workspaceFixture({ dagCategory: "tag:paid-ads" });
  f.state.dags = [
    { dag_id: "d", owners: [], tags: ["Paid_ads", "Paid Ads", "demo@lovito.test"] },
    { dag_id: "e", owners: [], tags: ["Listing", "Paid Ads"] },
  ];
  assert.deepEqual(Array.from(f.getDagCategoryFilters(), c => c.count), [2, 2, 1, 0]);
  f.applySettings({ authUser: { isAdmin: false }, visibleTags: ["tag:listing"] });
  assert.equal(f.elements.manageUsersButton.hidden, true);
  assert.equal(f.elements.manageTagsButton.hidden, true);
  assert.equal(f.elements.editDagConfButton.hidden, true);
  assert.equal(f.state.dagCategory, "all");
  assert.deepEqual(Array.from(f.getDagCategoryFilters(), c => c.key), ["all", "tag:listing", "other"]);
  assert.doesNotMatch(f.elements.dagList.innerHTML, /Paid Ads|demo@/);
  assert.equal(f.getVisibleDags().length, 2);
  f.state.dagCategory = "other";
  assert.equal(f.getVisibleDags()[0].dag_id, "d");
  f.applySettings({ authUser: { isAdmin: true }, visibleTags: [] });
  assert.equal(f.elements.manageUsersButton.hidden, false);
  assert.deepEqual(Array.from(f.getDagCategoryFilters(), c => c.key), ["all", "other"]);
});

test("background configuration updates preserve drafts and escape HTML in labels and tips", () => {
  const f = workspaceFixture();
  f.state.selectedDag = { dag_id: "demo" };
  f.renderDagConfFields();
  const fields = f.elements.mappedConfFields;
  fields.querySelectorAll = () => [{ dataset: { confKey: "site" }, value: 'BR" onclick="bad' }];
  const original = fields.innerHTML;
  f.applySettings({ dagConfFieldMapping: [{
    dag_name: "demo", keys: ["site"], alias: ['<title>"'], tips: ["<script>alert(1)</script>"],
  }] });
  assert.equal(f.elements.applyConfButton.hidden, false);
  assert.equal(fields.innerHTML, original);
  assert.equal(f.buildDagRunConf().site, 'BR" onclick="bad');
  f.renderDagConfFields({ force: true });
  assert.equal(f.elements.applyConfButton.hidden, true);
  assert.match(fields.innerHTML, /&lt;title&gt;&quot;/);
  assert.match(fields.innerHTML, /&lt;script&gt;/);
  assert.match(fields.innerHTML, /BR&quot; onclick=&quot;bad/);
  assert.doesNotMatch(fields.innerHTML, /<script>| onclick="bad/);
  f.applySettings({ dagConfFieldMapping: [] }, { forceConf: true });
  assert.equal(f.elements.confJsonField.hidden, false);
  assert.equal(fields.hidden, true);
  assert.equal(f.elements.editDagConfButton.hidden, false);
});

test("pagination deduplicates overlapping pages and stops if an upstream service ignores offset", () => {
  const f = workspaceFixture();
  const page = { ids: new Set(), offset: 0 };
  const consume = (...ids) => f.consumeRunPage(page, {
    dag_runs: ids.map(dag_run_id => ({ dag_run_id })), has_more: true,
  });
  assert.equal(consume("a", "b").length, 2);
  assert.equal(consume("b", "c").length, 1);
  assert.equal(page.offset, 4);
  assert.equal(page.more, true);
  assert.equal(consume("b", "c").length, 0);
  assert.equal(page.more, false);
});

test("scroll requests are single-flight, retryable and discarded after changing DAG", async () => {
  const f = workspaceFixture();
  let release, calls = 0;
  f.state.runPage = { dagId: "demo", ids: new Set(), more: true, offset: 30 };
  f.window.airflowApp.listDagRuns = async (dag, limit, offset) => {
    calls++;
    assert.equal(dag, "demo");
    assert.equal(limit, 30);
    assert.equal(offset, 30);
    if (calls === 1) throw new Error("network");
    return new Promise(resolve => { release = resolve; });
  };
  await f.loadMoreRuns();
  assert.equal(f.state.runPage.error, true);
  const pending = f.loadMoreRuns();
  await f.loadMoreRuns();
  assert.equal(calls, 2);
  f.state.runPage = { dagId: "other", ids: new Set(), more: false, offset: 0 };
  release({ dag_runs: [{ dag_run_id: "stale" }] });
  await pending;
  assert.equal(f.state.dagRuns.length, 0);
  assert.equal(f.state.runPage.offset, 0);
});

test("restore a run beyond page one by ID, including the mapped task and previous try", async () => {
  const view = {
    selectedDagId: "demo", selectedDagRunId: "old", selectedTaskId: "mapped", mapIndex: 2,
    tryNumber: 1, mobileView: "detail", logScrollTop: 165, logScrollLeft: 23, autoTail: false,
  };
  const f = workspaceFixture(view);
  f.state.selectedDag = { dag_id: "demo", owners: [] };
  let requests = 0, logged;
  Object.assign(f.window.airflowApp, {
    listTasks: async () => ({ tasks: [] }),
    listDagRuns: async () => {
      requests++;
      return { dag_runs: [{ dag_run_id: "new", state: "success" }], has_more: true };
    },
    getDagRun: async (_, runId) => ({ dag_run_id: runId, state: "success" }),
    listTaskInstances: async () => ({
      task_instances: [1, 2].map(map_index => ({ task_id: "mapped", map_index, try_number: 3 })),
    }),
    listTaskTries: async () => ({ task_tries: [3, 2, 1].map(try_number => ({ try_number })) }),
    getTaskLog: async params => { logged = params; return { log: "ready" }; },
  });
  await f.refreshSelectedDag({ restoreState: view });
  assert.equal(f.state.selectedRun.dag_run_id, "old");
  assert.equal(logged.mapIndex, 2);
  assert.equal(logged.tryNumber, 1);
  assert.equal(f.elements.logViewer.scrollTop, 165);
  assert.equal(f.elements.logViewer.scrollLeft, 23);
  assert.equal(f.state.mobileView, "detail");
  assert.equal(f.state.runPage.offset, 1);
  assert.equal(requests, 1);
});

test("after restart a read may reauthenticate, but triggering never silently replays", async () => {
  const calls = [];
  const fixture = browserFixture({
    fetch: async url => {
      calls.push(url);
      if (url === "/api/auth/status") return jsonResponse({ authenticated: true, user: { email: "a@lovito.test" } });
      if (url === "/api/settings" && calls.filter(c => c === "/api/settings").length === 2) return jsonResponse({ ok: true });
      return jsonResponse({ error: "UNAUTHENTICATED" }, 401);
    },
  });
  const api = fixture.window.airflowApp;
  assert.equal((await api.getSettings()).ok, true);
  await assert.rejects(api.triggerDag("a", {}), /重新登录/);
  assert.equal(calls.filter(url => url.endsWith("/dag-runs")).length, 1);
});
