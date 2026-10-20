const assert = require("node:assert/strict");
const test = require("node:test");
const { SeaTalkAuth, publicUser } = require("../server/seatalkAuth");

const apps = [
  { appId: "primary-app", appSecret: "primary-fixture-secret" },
  { appId: "secondary-app", appSecret: "secondary-fixture-secret" },
];

function mockSeaTalk(t, { unavailable = [], rejectAll = false, email } = {}) {
  const calls = [];
  t.mock.method(global, "fetch", async (url, options) => {
    const body = JSON.parse(options.body);
    const requestUrl = new URL(url);
    calls.push({ url: requestUrl, body, headers: options.headers });
    const reply = (data, status = 200) => ({
      ok: status >= 200 && status < 300,
      status,
      text: async () => JSON.stringify(data),
    });
    if (requestUrl.pathname === "/auth/app_access_token") {
      const app = apps.find((item) => item.appId === body.app_id);
      assert.equal(body.app_secret, app.appSecret);
      if (unavailable.includes(app.appId)) {
        // Simulate upstream echoing a secret; it must never reach logs or HTTP errors.
        throw new Error(`Network failure: ${app.appSecret}`);
      }
      return reply({
        code: 0,
        app_access_token: `${app.appId}-access-token`,
        expire: Math.floor(Date.now() / 1000) + 3600,
      });
    }
    assert.equal(requestUrl.pathname, "/sso/v2/verify");
    const accessToken = (options.headers.Authorization || "").replace(/^Bearer /, "") ||
      requestUrl.searchParams.get("app_access_token");
    const app = apps.find((item) => `${item.appId}-access-token` === accessToken);
    if (!rejectAll && app && body.token === `${app.appId}-sso`) {
      return reply({
        code: 0,
        profile: {
          employee_code: "123456",
          username: "fixture.user",
          email: email || "fixture.user@lovito.com",
          name: "Fixture User",
        },
      });
    }
    return reply({ code: 1, errMsg: `Invalid ${body.token} ${apps[0].appSecret}` });
  });
  return calls;
}

test("legacy single-app configuration remains compatible", async (t) => {
  const calls = mockSeaTalk(t);
  const auth = new SeaTalkAuth(apps[0]);
  assert.equal(auth.isConfigured(), true);
  const user = await auth.verifySSOToken("primary-app-sso");
  assert.equal(user.seatalkAppId, "primary-app");
  assert.equal(user.email, "fixture.user@lovito.com");
  assert.equal(calls.length, 2);
});

test("secondary App token is tried with its own credentials without replacing the primary", async (t) => {
  const calls = mockSeaTalk(t);
  const auth = new SeaTalkAuth({ apps });
  const secondary = await auth.verifySSOToken("secondary-app-sso");
  assert.equal(secondary.seatalkAppId, "secondary-app");
  const primary = await auth.verifySSOToken("primary-app-sso");
  assert.equal(primary.seatalkAppId, "primary-app");
  const tokenRequests = calls.filter((call) => call.url.pathname === "/auth/app_access_token");
  assert.deepEqual(tokenRequests.map((call) => call.body.app_id), ["primary-app", "secondary-app"]);
  const published = publicUser(secondary);
  assert.equal("seatalkAppId" in published, false);
  assert.equal("appSecret" in published, false);
});

test("App Access Token caches and concurrent refreshes are isolated by app", async (t) => {
  const calls = mockSeaTalk(t);
  const auth = new SeaTalkAuth({ apps });
  await Promise.all(Array.from({ length: 3 }, () => auth.verifySSOToken("secondary-app-sso")));
  function tokenCount(appId) {
    return calls.filter((call) => call.body.app_id === appId).length;
  }
  assert.equal(tokenCount("primary-app"), 1);
  assert.equal(tokenCount("secondary-app"), 1);
  auth.clients[1].appAccessTokenExpiresAt = Date.now() - 1;
  await auth.verifySSOToken("secondary-app-sso");
  assert.equal(tokenCount("primary-app"), 1);
  assert.equal(tokenCount("secondary-app"), 2);
});

test("an unavailable primary app does not prevent secondary App login", async (t) => {
  mockSeaTalk(t, { unavailable: ["primary-app"] });
  const auth = new SeaTalkAuth({ apps });
  assert.equal((await auth.verifySSOToken("secondary-app-sso")).seatalkAppId, "secondary-app");
  assert.equal(auth.clients[0].appAccessTokenPromise, null);
});

test("rejected primary credentials do not prevent trying the secondary app", async (t) => {
  mockSeaTalk(t);
  const workingFetch = global.fetch;
  t.mock.method(global, "fetch", (url, options) => {
    if (JSON.parse(options.body).app_id === "primary-app") {
      return Promise.resolve({
        ok: false, status: 401,
        text: async () => JSON.stringify({ code: 1, message: apps[0].appSecret }),
      });
    }
    return workingFetch(url, options);
  });
  const auth = new SeaTalkAuth({ apps });
  assert.equal((await auth.verifySSOToken("secondary-app-sso")).seatalkAppId, "secondary-app");
});

test("legacy query-parameter verification fallback remains supported", async (t) => {
  mockSeaTalk(t);
  const workingFetch = global.fetch;
  t.mock.method(global, "fetch", (url, options) => {
    if (new URL(url).pathname === "/sso/v2/verify" && options.headers.Authorization) {
      return Promise.resolve({ ok: false, status: 401, text: async () => '{"code":1}' });
    }
    return workingFetch(url, options);
  });
  const auth = new SeaTalkAuth(apps[0]);
  assert.equal((await auth.verifySSOToken("primary-app-sso")).seatalkAppId, "primary-app");
});

test("request timeout is bounded and allows the next app to be tried", async (t) => {
  const calls = mockSeaTalk(t);
  const workingFetch = global.fetch;
  t.mock.method(global, "fetch", (url, options) => {
    const body = JSON.parse(options.body);
    if (body.app_id === "primary-app") {
      return new Promise((_resolve, reject) => {
        options.signal.addEventListener("abort", () => reject(new Error("timed out")), { once: true });
      });
    }
    return workingFetch(url, options);
  });
  const auth = new SeaTalkAuth({ apps, requestTimeoutMs: 10 });
  assert.equal((await auth.verifySSOToken("secondary-app-sso")).seatalkAppId, "secondary-app");
  assert.equal(calls[0].body.app_id, "secondary-app");
});

test("invalid tokens are rejected without logging or echoing credentials", async (t) => {
  mockSeaTalk(t, { rejectAll: true });
  const logs = [];
  for (const method of ["info", "warn", "error", "log"]) {
    t.mock.method(console, method, (...args) => logs.push(args));
  }
  const auth = new SeaTalkAuth({ apps });
  await assert.rejects(auth.verifySSOToken("private-sso-fixture"), (error) => {
    assert.equal(error.status, 401);
    assert.equal(error.code, "INVALID_SEATALK_SSO_TOKEN");
    const output = JSON.stringify(error) + error.message;
    for (const value of ["private-sso-fixture", ...apps.map((app) => app.appSecret)]) {
      assert.equal(output.includes(value), false);
    }
    return true;
  });
  assert.deepEqual(logs, []);
});

test("all unavailable apps return a sanitized service error", async (t) => {
  mockSeaTalk(t, { unavailable: apps.map((app) => app.appId) });
  const auth = new SeaTalkAuth({ apps });
  await assert.rejects(auth.verifySSOToken("primary-app-sso"), (error) => {
    assert.equal(error.status, 502);
    assert.equal(error.code, "SEATALK_UNAVAILABLE");
    assert.equal(error.message.includes("fixture-secret"), false);
    return true;
  });
});

test("missing tokens and unconfigured auth never make upstream requests", async (t) => {
  t.mock.method(global, "fetch", async () => assert.fail("No request expected"));
  await assert.rejects(new SeaTalkAuth({ apps }).verifySSOToken(""), {
    status: 400, code: "MISSING_SEATALK_SSO_TOKEN",
  });
  const auth = new SeaTalkAuth();
  assert.equal(auth.isConfigured(), false);
  await assert.rejects(auth.verifySSOToken("fixture"), {
    status: 503, code: "SEATALK_NOT_CONFIGURED",
  });
});

test("non-object profiles are never treated as authenticated users", async (t) => {
  t.mock.method(global, "fetch", async (url) => ({
    ok: true,
    status: 200,
    text: async () => JSON.stringify(url.endsWith("/auth/app_access_token")
      ? { code: 0, app_access_token: "fixture-access-token" }
      : { code: 0, profile: "not-a-profile" }),
  }));
  await assert.rejects(new SeaTalkAuth({ apps }).verifySSOToken("fixture"), {
    status: 401, code: "INVALID_SEATALK_SSO_TOKEN",
  });
});
