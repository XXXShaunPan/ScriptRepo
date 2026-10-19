const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

function browserFixture({ width = 1600, height = 900, fetch } = {}) {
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
