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
        children: [],
        addEventListener() {},
        querySelectorAll: () => [],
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
    URLSearchParams,
  });
  for (const file of ["apiClient.js", "renderer.js"]) {
    const source = fs.readFileSync(path.join(__dirname, "..", "public", file), "utf8");
    vm.runInContext(source, context, { filename: file });
  }
  const harness = vm.runInContext(`({
    state, elements, cacheElements, init, checkViewportSize,
    closeViewportWarning, showAccessDenied, maybeOpenGuideTips, showToast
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
