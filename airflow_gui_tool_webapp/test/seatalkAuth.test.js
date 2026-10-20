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
  const secondary = await auth.verifySSOToken("secondary-app-sso", 2);
  assert.equal(secondary.seatalkAppId, "secondary-app");
  assert.equal(secondary.seatalkAppIndex, 2);
  const primary = await auth.verifySSOToken("primary-app-sso", 1);
  assert.equal(primary.seatalkAppId, "primary-app");
  const tokenRequests = calls.filter((call) => call.url.pathname === "/auth/app_access_token");
  assert.deepEqual(tokenRequests.map((call) => call.body.app_id), ["secondary-app", "primary-app"]);
  const published = publicUser(secondary);
  assert.equal("seatalkAppId" in published, false);
  assert.equal("seatalkAppIndex" in published, false);
  assert.equal("appSecret" in published, false);
});

test("App Access Token caches and concurrent refreshes are isolated by app", async (t) => {
  const calls = mockSeaTalk(t);
  const auth = new SeaTalkAuth({ apps });
  await Promise.all(Array.from({ length: 3 }, () => auth.verifySSOToken("secondary-app-sso", 2)));
  function tokenCount(appId) {
    return calls.filter((call) => call.body.app_id === appId).length;
  }
  assert.equal(tokenCount("primary-app"), 0);
  assert.equal(tokenCount("secondary-app"), 1);
  auth.clients[1].appAccessTokenExpiresAt = Date.now() - 1;
  await auth.verifySSOToken("secondary-app-sso", 2);
  assert.equal(tokenCount("primary-app"), 0);
  assert.equal(tokenCount("secondary-app"), 2);
});

test("an unavailable primary app does not prevent secondary App login", async (t) => {
  mockSeaTalk(t, { unavailable: ["primary-app"] });
  const auth = new SeaTalkAuth({ apps });
  await assert.rejects(auth.verifySSOToken("primary-app-sso", 1), { status: 502 });
  assert.equal((await auth.verifySSOToken("secondary-app-sso", 2)).seatalkAppId, "secondary-app");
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
  await assert.rejects(auth.verifySSOToken("primary-app-sso", 1), { status: 502 });
  assert.equal((await auth.verifySSOToken("secondary-app-sso", 2)).seatalkAppId, "secondary-app");
});

test("verification never replays a rejected token through a query-parameter fallback", async (t) => {
  mockSeaTalk(t);
  const workingFetch = global.fetch;
  const verifyCalls = [];
  t.mock.method(global, "fetch", (url, options) => {
    if (new URL(url).pathname === "/sso/v2/verify") {
      verifyCalls.push({ url, headers: options.headers });
      return Promise.resolve({ ok: false, status: 401, text: async () => '{"code":1}' });
    }
    return workingFetch(url, options);
  });
  const auth = new SeaTalkAuth(apps[0]);
  await assert.rejects(auth.verifySSOToken("primary-app-sso"), { status: 401 });
  assert.equal(verifyCalls.length, 1);
  assert.equal(new URL(verifyCalls[0].url).search, "");
  assert.equal(verifyCalls[0].headers.Authorization, "Bearer primary-app-access-token");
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
  await assert.rejects(auth.verifySSOToken("primary-app-sso", 1), { status: 502 });
  assert.equal((await auth.verifySSOToken("secondary-app-sso", 2)).seatalkAppId, "secondary-app");
  assert.equal(calls[0].body.app_id, "secondary-app");
});

test("invalid tokens are rejected without logging or echoing credentials", async (t) => {
  mockSeaTalk(t, { rejectAll: true });
  const logs = [];
  for (const method of ["info", "warn", "error", "log"]) {
    t.mock.method(console, method, (...args) => logs.push(args));
  }
  const auth = new SeaTalkAuth({ apps });
  await assert.rejects(auth.verifySSOToken("private-sso-fixture", 1), (error) => {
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
  for (const appIndex of [1, 2]) {
    await assert.rejects(auth.verifySSOToken(`private-sso-${appIndex}`, appIndex), (error) => {
      assert.equal(error.status, 502);
      assert.equal(error.code, "SEATALK_UNAVAILABLE");
      assert.equal(error.message.includes("fixture-secret"), false);
      return true;
    });
  }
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
  await assert.rejects(new SeaTalkAuth({ apps }).verifySSOToken("fixture", 1), {
    status: 401, code: "INVALID_SEATALK_SSO_TOKEN",
  });
});

function jsonReply(data, status = 200) {
  return { ok: status >= 200 && status < 300, status, text: async () => JSON.stringify(data) };
}

test("SeaTalk code 100 refreshes a rejected App Access Token exactly once", async (t) => {
  let tokenRequests = 0;
  const transports = [];
  t.mock.method(global, "fetch", async (url, options) => {
    if (new URL(url).pathname === "/auth/app_access_token") {
      tokenRequests += 1;
      return jsonReply({ code: 0, app_access_token: `access-${tokenRequests}` });
    }
    transports.push(options.headers.Authorization);
    return options.headers.Authorization === "Bearer access-1"
      ? jsonReply({ code: 100, message: "app access token is expired or invalid" })
      : jsonReply({ code: 0, profile: { email: "user@lovito.com" } });
  });
  const user = await new SeaTalkAuth(apps[0]).verifySSOToken("private-sso");
  assert.equal(user.email, "user@lovito.com");
  assert.equal(tokenRequests, 2);
  assert.deepEqual(transports, ["Bearer access-1", "Bearer access-2"]);
});

test("concurrent code 100 failures share one refresh without clearing a newer token", async (t) => {
  let tokenRequests = 0;
  t.mock.method(global, "fetch", async (url, options) => {
    if (new URL(url).pathname === "/auth/app_access_token") {
      tokenRequests += 1;
      return jsonReply({ code: 0, app_access_token: "fresh-access" });
    }
    return options.headers.Authorization === "Bearer stale-access"
      ? jsonReply({ code: 100 })
      : jsonReply({ code: 0, profile: { email: "user@lovito.com" } });
  });
  const auth = new SeaTalkAuth(apps[0]);
  auth.clients[0].appAccessToken = "stale-access";
  auth.clients[0].appAccessTokenExpiresAt = Date.now() + 60000;
  const users = await Promise.all(Array.from({ length: 3 }, () => auth.verifySSOToken("private-sso")));
  assert.equal(users.length, 3);
  assert.equal(tokenRequests, 1);
});

test("persistent App Access Token rejection is not mislabeled as invalid user SSO", async (t) => {
  let tokenRequests = 0;
  t.mock.method(global, "fetch", async (url) => {
    if (new URL(url).pathname === "/auth/app_access_token") {
      tokenRequests += 1;
      return jsonReply({ code: 0, app_access_token: "fixture-access" });
    }
    return jsonReply({ code: 100 });
  });
  await assert.rejects(new SeaTalkAuth(apps[0]).verifySSOToken("private-sso"), (error) => {
    assert.equal(error.status, 502);
    assert.equal(error.code, "SEATALK_UNAVAILABLE");
    assert.deepEqual(error.authDiagnostics.map((item) => item.providerCode), [100, 100]);
    return true;
  });
  assert.equal(tokenRequests, 2);
});

test("code 2000 verifies only the chosen app and exposes only safe diagnostics", async (t) => {
  const verifyCalls = [];
  t.mock.method(global, "fetch", async (url, options) => {
    const body = JSON.parse(options.body);
    if (new URL(url).pathname === "/auth/app_access_token") {
      return jsonReply({ code: 0, app_access_token: `${body.app_id}-access-token` });
    }
    verifyCalls.push({ url, headers: options.headers });
    return jsonReply({
      code: 2000,
      message: `Invalid ${body.token} ${apps[0].appSecret}`,
      debug: { token: body.token, app_secret: apps[1].appSecret },
    });
  });
  const auth = new SeaTalkAuth({ apps });
  for (const appIndex of [1, 2]) {
    await assert.rejects(auth.verifySSOToken(`private-sso-${appIndex}`, appIndex), (error) => {
      assert.equal(error.status, 401);
      assert.deepEqual(error.authDiagnostics, [{
        app: appIndex, stage: "verify_sso", transport: "bearer", httpStatus: 200,
        providerCode: 2000, profileReceived: false,
      }]);
      const serialized = JSON.stringify(error);
      for (const value of ["private-sso", ...apps.flatMap((app) => [app.appId, app.appSecret])]) {
        assert.equal(serialized.includes(value), false);
      }
      return true;
    });
  }
  assert.equal(verifyCalls.length, 2);
  assert.equal(verifyCalls.every((call) => call.headers.Authorization), true);
  assert.equal(verifyCalls.every((call) => new URL(call.url).search === ""), true);
});

test("provider response must have code zero; arbitrary code strings are not logged", async (t) => {
  t.mock.method(global, "fetch", async (url) => {
    return new URL(url).pathname === "/auth/app_access_token"
      ? jsonReply({ code: 0, app_access_token: "fixture-access" })
      : jsonReply({ code: "private-sso", profile: { email: "user@lovito.com" } });
  });
  await assert.rejects(new SeaTalkAuth(apps[0]).verifySSOToken("private-sso"), (error) => {
    assert.equal(error.status, 401);
    assert.equal(error.authDiagnostics.every((item) => item.providerCode === null), true);
    assert.equal(JSON.stringify(error).includes("private-sso"), false);
    return true;
  });
});

test("code zero without a profile remains denied and can be diagnosed", async (t) => {
  t.mock.method(global, "fetch", async (url) => {
    return new URL(url).pathname === "/auth/app_access_token"
      ? jsonReply({ code: "0", app_access_token: "fixture-access" })
      : jsonReply({ code: "0" });
  });
  await assert.rejects(new SeaTalkAuth(apps[0]).verifySSOToken("private-sso"), (error) => {
    assert.equal(error.status, 401);
    assert.equal(error.authDiagnostics.every((item) => item.providerCode === 0 && !item.profileReceived), true);
    return true;
  });
});

test("multi-app callers must select a configured index before any upstream request", async (t) => {
  t.mock.method(global, "fetch", async () => assert.fail("No upstream request expected"));
  const auth = new SeaTalkAuth({ apps });
  assert.equal(auth.configuredAppCount, 2);
  await assert.rejects(auth.verifySSOToken("private-sso"), {
    status: 400, code: "SEATALK_APP_SELECTION_REQUIRED",
  });
  for (const appIndex of [null, "1", 0, -1, 1.5, 3]) {
    await assert.rejects(auth.verifySSOToken("private-sso", appIndex), {
      status: 400, code: "INVALID_SEATALK_APP_INDEX",
    });
  }
});

test("code 2002 stops immediately without query retry, token refresh, or another app", async (t) => {
  const calls = [];
  t.mock.method(global, "fetch", async (url, options) => {
    calls.push({ url, body: JSON.parse(options.body) });
    return new URL(url).pathname === "/auth/app_access_token"
      ? jsonReply({ code: 0, app_access_token: "private-access" })
      : jsonReply({ code: 2002, message: "private-sso private-secret" });
  });
  await assert.rejects(new SeaTalkAuth({ apps }).verifySSOToken("private-sso", 1), (error) => {
    assert.equal(error.status, 401);
    assert.deepEqual(error.authDiagnostics.map((item) => [item.app, item.providerCode]), [[1, 2002]]);
    return true;
  });
  assert.equal(calls.length, 2);
  assert.equal(calls[0].body.app_id, "primary-app");
  assert.equal(new URL(calls[1].url).search, "");
});
