const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");
const request = require("supertest");
const vm = require("node:vm");
const { createApp } = require("../server/index");
const { SeaTalkAuth, hasLovitoEmail } = require("../server/seatalkAuth");
const { AirflowClient } = require("../src/airflowClient");
const {
  parseEnvContent,
  normalizeAirflowService,
  parseDagConfMappingFromEnv,
} = require("../src/config");

function testConfig({ admins = [], allowDevAuth = true } = {}) {
  const service = normalizeAirflowService({
    id: "main",
    name: "Test Airflow",
    alias: "Test",
    baseUrl: "http://airflow.example.test",
    username: "airflow-user",
    password: "airflow-password",
    owner: "Shaun",
  });
  return {
    app: { title: "Lovito 任务中心" },
    auth: {
      sessionSecret: "test-secret",
      allowDevAuth,
      devUser: {
        employeeCode: "dev",
        email: "dev@lovito.com",
        name: "Dev User",
      },
    },
    seatalk: {
      appId: "",
      appSecret: "",
      apiBaseUrl: "https://openapi.seatalk.io",
      adminEmployeeCodes: admins,
    },
    airflow: service,
    airflowServices: [service],
    defaultAirflowServiceId: service.id,
    cookieDir: fs.mkdtempSync(path.join(os.tmpdir(), "airflow-webapp-test-")),
  };
}

function mockAirflowClient(overrides = {}) {
  return {
    publicConfig: {
      serviceId: "main",
      serviceName: "Test Airflow",
      serviceLabel: "Test",
      baseUrl: "http://airflow.example.test",
      username: "airflow-user",
      owner: "Shaun",
    },
    listDags: async (owner) => ({
      owner,
      total: 1,
      totalAirflow: 1,
      dags: [{ dag_id: "demo_dag", owners: ["Shaun"], tags: [] }],
    }),
    triggerDag: async (dagId, conf, runId) => ({
      dag_id: dagId,
      dag_run_id: runId || "manual__test",
      conf,
      state: "queued",
    }),
    ...overrides,
  };
}

test("parses multiline env JSON values", () => {
  const env = parseEnvContent(`A=1\nDAG_CONF_FIELD_MAPPING=[\n{\"dag_name\":\"d\",\"keys\":[\"site\"]}\n]\n`);
  assert.equal(env.A, "1");
  const mapping = parseDagConfMappingFromEnv(env);
  assert.deepEqual(mapping, [
    { dag_name: "d", keys: ["site"], alias: ["site"] },
  ]);
});

test("rejects API init before authentication", async () => {
  const app = await createApp({
    config: testConfig({ allowDevAuth: false }),
    airflowClientFactory: () => mockAirflowClient(),
  });

  const response = await request(app).get("/api/init");
  assert.equal(response.status, 401);
});

test("allows dev-authenticated read-only DAG listing", async () => {
  const app = await createApp({
    config: testConfig(),
    airflowClientFactory: () => mockAirflowClient(),
  });
  const agent = request.agent(app);

  await agent.post("/api/auth/dev").expect(200);
  const response = await agent.get("/api/airflow/dags?owner=Shaun").expect(200);

  assert.equal(response.body.total, 1);
  assert.equal(response.body.dags[0].dag_id, "demo_dag");
});

test("normal users can trigger and kill tasks but cannot toggle DAGs or manage settings", async () => {
  const app = await createApp({
    config: testConfig({ admins: [] }),
    airflowClientFactory: () => mockAirflowClient({
      terminateTask: async ({ taskId }) => ({ taskId }),
      setDagPaused: () => assert.fail("User must not reach Airflow"),
    }),
  });
  const agent = request.agent(app);

  await agent.post("/api/auth/dev").expect(200);
  await agent
    .post("/api/airflow/dags/demo_dag/dag-runs")
    .send({ conf: {}, runId: "manual__allowed" })
    .expect(200);
  await agent.post("/api/airflow/tasks/terminate").send({ taskId: "demo" })
    .expect(200, { taskId: "demo" });
  await agent.patch("/api/airflow/dags/demo/paused").send({ isPaused: true }).expect(403);
  await agent.get("/api/admin/users").expect(403);
  await agent.patch("/api/admin/users/any").send({ role: "admin" }).expect(403);
  await agent.put("/api/admin/tags").send({ visibleTags: [] }).expect(403);
  await agent.put("/api/admin/dag-conf/demo").send({ fields: [] }).expect(403);
});

test("allows admin trigger requests", async () => {
  const app = await createApp({
    config: testConfig({ admins: ["dev"] }),
    airflowClientFactory: () => mockAirflowClient(),
  });
  const agent = request.agent(app);

  await agent.post("/api/auth/dev").expect(200);
  const response = await agent
    .post("/api/airflow/dags/demo_dag/dag-runs")
    .send({ conf: { site: "BR" }, runId: "manual__ok" })
    .expect(200);

  assert.equal(response.body.dag_run_id, "manual__ok");
  assert.deepEqual(response.body.conf, { site: "BR" });
});

test("uses SeaTalk username before numeric employee code", async () => {
  const app = await createApp({
    config: testConfig({ admins: ["shaun.pan"] }),
    seatalkAuth: {
      verifySSOToken: async () => ({
        employeeCode: "123456",
        username: "shaun.pan",
        email: "shaun.pan@lovito.com",
        name: "Shaun Pan",
      }),
      isConfigured: () => true,
    },
    airflowClientFactory: () => mockAirflowClient(),
  });
  const agent = request.agent(app);

  const authResponse = await agent
    .post("/api/auth/seatalk")
    .send({ ssoToken: "test-token" })
    .expect(200);
  const initResponse = await agent.get("/api/init").expect(200);

  assert.equal(authResponse.body.user.username, "shaun.pan");
  assert.equal(authResponse.body.user.isAdmin, true);
  assert.equal(initResponse.body.config.systemUsername, "shaun.pan");
  assert.equal(initResponse.body.config.canToggleDag, true);
});

test("requires a valid email containing lovito, not a matching name or username", () => {
  for (const email of [
    "yona.zhu@lovitomobile-external.com",
    "shaun.pan@lovito.com",
    "  SHAUN.PAN@LOVITO.COM  ",
  ]) {
    assert.equal(hasLovitoEmail({ email }), true, email);
  }
  for (const email of [undefined, null, "", "user@example.com", "lovito", "a@@lovito.com"]) {
    assert.equal(
      hasLovitoEmail({ email, username: "lovito", name: "Lovito" }),
      false,
      String(email),
    );
  }
  assert.equal(hasLovitoEmail(null), false);
});

test("allows verified Lovito and Lovito external SeaTalk emails", async (t) => {
  for (const email of [
    "yona.zhu@lovitomobile-external.com",
    "shaun.pan@lovito.com",
    "SHAUN.PAN@LOVITO.COM",
  ]) {
    await t.test(email, async () => {
      const app = await createApp({
        config: testConfig({ allowDevAuth: false }),
        seatalkAuth: {
          isConfigured: () => true,
          verifySSOToken: async () => ({ employeeCode: "user", email }),
        },
        airflowClientFactory: () => mockAirflowClient(),
      });
      const agent = request.agent(app);
      await agent.post("/api/auth/seatalk").send({ ssoToken: "verified-token" }).expect(200);
      const status = await agent.get("/api/auth/status").expect(200);
      assert.equal(status.body.authenticated, true);
      await agent.get("/api/init").expect(200);
      await agent.get("/api/airflow/dags").expect(200);
    });
  }
});

test("rejects disallowed SeaTalk emails even for admins and ignores client-provided email", async (t) => {
  for (const email of ["user@example.com", undefined, "", "not-an-email-lovito"]) {
    await t.test(String(email), async () => {
      let clientCreated = false;
      const app = await createApp({
        config: testConfig({ admins: ["admin"], allowDevAuth: false }),
        seatalkAuth: {
          isConfigured: () => true,
          verifySSOToken: async () => ({ employeeCode: "admin", email }),
        },
        airflowClientFactory: () => {
          clientCreated = true;
          return mockAirflowClient();
        },
      });
      const agent = request.agent(app);
      const response = await agent.post("/api/auth/seatalk").send({
        ssoToken: "verified-token",
        email: "shaun.pan@lovito.com",
      }).expect(403);
      assert.equal(response.body.error, "EMAIL_NOT_ALLOWED");
      const status = await agent.get("/api/auth/status").expect(200);
      assert.equal(status.body.authenticated, false);
      assert.equal(status.body.user, null);
      await agent.get("/api/init").expect(401);
      await agent.get("/api/airflow/dags").expect(401);
      assert.equal(clientCreated, false);
    });
  }
});

test("development auth cannot bypass the Lovito email restriction", async () => {
  const config = testConfig({ admins: ["dev"] });
  config.auth.devUser.email = "dev@example.com";
  const app = await createApp({
    config,
    airflowClientFactory: () => mockAirflowClient(),
  });
  const agent = request.agent(app);
  const response = await agent.post("/api/auth/dev")
    .send({ email: "dev@lovito.com" }).expect(403);
  assert.equal(response.body.error, "EMAIL_NOT_ALLOWED");
  await agent.get("/api/init").expect(401);
});

test("rechecks legacy sessions before any API data or operation is accessible", async (t) => {
  let clientCreated = false;
  const app = await createApp({
    config: testConfig({ admins: ["dev"] }),
    airflowClientFactory: () => {
      clientCreated = true;
      return mockAirflowClient();
    },
  });
  // Test-only route simulating a session issued before email checks existed.
  app.post("/__test__/legacy-session", (req, res) => {
    req.session.user = { employeeCode: "dev", email: req.body.email };
    req.session.viewState = { privateValue: "must-not-be-returned" };
    res.sendStatus(200);
  });
  const routes = [
    ["get", "/api/auth/status"],
    ["get", "/api/init"],
    ["get", "/api/airflow/dags"],
    ["get", "/api/airflow/dags/demo/code"],
    ["get", "/api/airflow/logs"],
    ["get", "/api/state"],
    ["post", "/api/reload-dag-conf-mapping"],
    ["post", "/api/airflow/dags/demo/dag-runs"],
    ["patch", "/api/airflow/dags/demo/paused"],
    ["post", "/api/airflow/tasks/terminate"],
  ];
  for (const [method, route] of routes) {
    await t.test(`${method.toUpperCase()} ${route}`, async () => {
      const agent = request.agent(app);
      await agent.post("/__test__/legacy-session")
        .send({ email: "old@example.com" }).expect(200);
      const response = await agent[method](route).expect(403);
      assert.equal(response.body.error, "EMAIL_NOT_ALLOWED");
      assert.equal(response.text.includes("must-not-be-returned"), false);
      const status = await agent.get("/api/auth/status").expect(200);
      assert.equal(status.body.authenticated, false);
    });
  }
  const missingEmailAgent = request.agent(app);
  await missingEmailAgent.post("/__test__/legacy-session").send({}).expect(200);
  await missingEmailAgent.get("/api/init").expect(403);
  assert.equal(clientCreated, false);
});

test("DAG listing applies Owner regex and returns 400 for an invalid pattern", async () => {
  const config = testConfig();
  const client = new AirflowClient(config.airflow);
  client.apiGetPaginated = async () => ({
    total_entries: 3,
    dags: [
      { dag_id: "a", owners: ["Shaun"] },
      { dag_id: "b", owners: ["Yona"] },
      { dag_id: "c", owners: ["Other"] },
    ],
  });
  const app = await createApp({ config, airflowClientFactory: () => client });
  const agent = request.agent(app);
  await agent.post("/api/auth/dev").expect(200);
  const response = await agent.get("/api/airflow/dags")
    .query({ owner: "^(shaun|yona)$" }).expect(200);
  assert.deepEqual(response.body.dags.map((dag) => dag.dag_id), ["a", "b"]);
  const unfiltered = await agent.get("/api/airflow/dags")
    .query({ owner: "" }).expect(200);
  assert.equal(unfiltered.body.dags.length, 3);
  const invalid = await agent.get("/api/airflow/dags")
    .query({ owner: "[" }).expect(400);
  assert.equal(invalid.body.error, "INVALID_OWNER_REGEX");
});

test("both SeaTalk Apps can authenticate while credentials stay server-only", async (t) => {
  const config = testConfig({ allowDevAuth: false });
  config.seatalk.apps = [
    { appId: "first", appSecret: "first-server-only-secret" },
    { appId: "second", appSecret: "second-server-only-secret" },
  ];
  t.mock.method(global, "fetch", async (url, options) => {
    const body = JSON.parse(options.body);
    const data = url.endsWith("/auth/app_access_token")
      ? { code: 0, app_access_token: `${body.app_id}-access` }
      : options.headers.Authorization === `Bearer ${body.token}-access`
        ? { code: 0, profile: { employee_code: "user", email: "user@lovito.com" } }
        : { code: 1, message: "Wrong app" };
    return { ok: true, status: 200, text: async () => JSON.stringify(data) };
  });
  const app = await createApp({ config, airflowClientFactory: () => mockAirflowClient() });
  for (const [index, appId] of ["first", "second"].entries()) {
    const agent = request.agent(app);
    const status = await agent.get("/api/auth/status").expect(200);
    assert.equal(status.body.seatalkConfigured, true);
    assert.equal(status.body.seatalkAppCount, 2);
    assert.equal(status.headers["cache-control"], "no-store");
    const login = await agent.post("/api/auth/seatalk").send({ ssoToken: appId, appIndex: index + 1 }).expect(200);
    const init = await agent.get("/api/init").expect(200);
    assert.equal(init.body.config.seatalk.configured, true);
    for (const response of [status, login, init]) {
      for (const secret of config.seatalk.apps.map((item) => item.appSecret)) {
        assert.equal(response.text.includes(secret), false);
      }
      assert.equal(response.text.includes("seatalkAppId"), false);
      assert.equal(response.text.includes("-access"), false);
    }
  }
});

test("a verified second-App profile still requires a Lovito email", async () => {
  const config = testConfig({ admins: ["admin"], allowDevAuth: false });
  const seatalkAuth = new SeaTalkAuth({ apps: [
    { appId: "first", appSecret: "fixture-first" },
    { appId: "second", appSecret: "fixture-second" },
  ] });
  seatalkAuth.clients[0].verifySSOToken = async () => {
    throw Object.assign(new Error("Wrong app"), { code: "INVALID_SEATALK_SSO_TOKEN" });
  };
  seatalkAuth.clients[1].verifySSOToken = async () => ({ employeeCode: "admin", email: "admin@example.com" });
  const app = await createApp({ config, seatalkAuth, airflowClientFactory: () => {
    assert.fail("Denied users must not reach Airflow");
  } });
  const agent = request.agent(app);
  const login = await agent.post("/api/auth/seatalk").send({
    ssoToken: "fixture-second-app-token", email: "admin@lovito.com", appIndex: 2,
  }).expect(403);
  assert.equal(login.body.error, "EMAIL_NOT_ALLOWED");
  await agent.get("/api/init").expect(401);
});

test("fresh-token browser flow authenticates through Express after the first app consumes a token with code 2002", async (t) => {
  const config = testConfig({ allowDevAuth: false });
  config.seatalk.apps = [
    { appId: "first", appSecret: "first-fixture-secret" },
    { appId: "second", appSecret: "second-fixture-secret" },
  ];
  const unusedTokens = new Set();
  const verificationTokens = [];
  const selectedApps = [];
  let sdkCalls = 0;
  t.mock.method(console, "error", () => {});
  t.mock.method(global, "fetch", async (url, options) => {
    assert.equal(new URL(url).hostname, "openapi.seatalk.io");
    const body = JSON.parse(options.body);
    let data;
    if (new URL(url).pathname === "/auth/app_access_token") {
      data = { code: 0, app_access_token: `${body.app_id}-access` };
    } else {
      assert.equal(new URL(url).search, "");
      verificationTokens.push(body.token);
      if (!unusedTokens.delete(body.token)) {
        data = { code: 2000 };
      } else if (options.headers.Authorization === "Bearer first-access") {
        data = { code: 2002 };
      } else {
        assert.equal(options.headers.Authorization, "Bearer second-access");
        data = { code: 0, profile: { employee_code: "user", email: "user@lovito.com" } };
      }
    }
    return { ok: true, status: 200, text: async () => JSON.stringify(data) };
  });
  const app = await createApp({ config, airflowClientFactory: () => mockAirflowClient() });
  const agent = request.agent(app);
  const window = {
    st: {
      clientInfo: { app: "seatalk" },
      getSSOToken: async () => {
        const token = `one-use-token-${++sdkCalls}`;
        unusedTokens.add(token);
        return token;
      },
    },
    dispatchEvent() {},
  };
  const context = vm.createContext({
    window,
    URLSearchParams,
    fetch: async (url, options = {}) => {
      const call = agent[(options.method || "get").toLowerCase()](url);
      if (options.body) {
        const body = JSON.parse(options.body);
        if (url === "/api/auth/seatalk") selectedApps.push(body.appIndex);
        call.send(body);
      }
      const response = await call;
      return {
        ok: response.status >= 200 && response.status < 300,
        status: response.status,
        text: async () => response.text,
      };
    },
  });
  vm.runInContext(fs.readFileSync(path.join(__dirname, "../public/apiClient.js"), "utf8"), context);
  const init = await window.airflowApp.getInit();
  assert.equal(init.config.authUser.email, "user@lovito.com");
  assert.equal(sdkCalls, 2);
  assert.deepEqual(selectedApps, [1, 2]);
  assert.deepEqual(verificationTokens, ["one-use-token-1", "one-use-token-2"]);
  const status = await agent.get("/api/auth/status").expect(200);
  assert.equal(status.body.authenticated, true);
});

test("SSO failure logs provider codes per app but never logs credentials or exposes diagnostics to clients", async (t) => {
  const config = testConfig({ allowDevAuth: false });
  config.seatalk.apps = [
    { appId: "private-app-one", appSecret: "private-secret-one" },
    { appId: "private-app-two", appSecret: "private-secret-two" },
  ];
  const logs = [];
  t.mock.method(console, "error", (...args) => logs.push(args));
  t.mock.method(global, "fetch", async (url) => ({
    ok: true, status: 200,
    text: async () => JSON.stringify(url.endsWith("/auth/app_access_token")
      ? { code: 0, app_access_token: "private-access-token" }
      : { code: 2000, message: "private-sso-token private-secret-one private-app-two" }),
  }));
  const app = await createApp({ config, airflowClientFactory: () => assert.fail("No Airflow access expected") });
  const agent = request.agent(app);
  for (const appIndex of [1, 2]) {
    const failure = await agent.post("/api/auth/seatalk").send({ ssoToken: `private-sso-token-${appIndex}`, appIndex }).expect(401);
    assert.equal(failure.body.error, "INVALID_SEATALK_SSO_TOKEN");
    assert.equal(failure.text.includes("authDiagnostics"), false);
    assert.equal(failure.text.includes("providerCode"), false);
  }
  assert.equal(logs.length, 2);
  assert.equal(logs.every((entry) => entry[0] === "[SeaTalk SSO] authentication failed:"), true);
  const details = logs.flatMap((entry) => JSON.parse(entry[1]).attempts);
  assert.deepEqual(details.map((item) => [item.app, item.providerCode]), [[1, 2000], [2, 2000]]);
  for (const value of ["private-sso-token", "private-access-token", ...config.seatalk.apps.flatMap((app) => [app.appId, app.appSecret])]) {
    assert.equal(JSON.stringify(logs).includes(value), false);
  }
  await agent.get("/api/init").expect(401);
});

test("successful SeaTalk login logs only the permitted identity and verified app once", async (t) => {
  const logs = [];
  t.mock.method(console, "info", (...args) => logs.push(args));
  const config = testConfig({ admins: ["fixture.user"], allowDevAuth: false });
  config.seatalk.apps = [
    { appId: "private-first-app", appSecret: "private-first-secret" },
    { appId: "private-second-app", appSecret: "private-second-secret" },
  ];
  const expectedUser = {
    employeeCode: "123456",
    username: "fixture.user",
    email: "fixture.user@lovito.com",
    name: "Fixture User\nSecond Line",
    isAdmin: true,
  };
  const seatalkAuth = new SeaTalkAuth(config.seatalk);
  for (const client of seatalkAuth.clients) {
    client.verifySSOToken = async () => ({
      ...expectedUser,
      seatalkAppIndex: 999, // The wrapper must replace this with the verified index.
      token: "private-profile-token",
      appSecret: "private-profile-secret",
      raw: { access_token: "private-access-token", password: "private-password" },
    });
  }
  const app = await createApp({ config, seatalkAuth, airflowClientFactory: () => mockAirflowClient() });
  for (const appIndex of [1, 2]) {
    await t.test(`configured app ${appIndex}`, async () => {
      const agent = request.agent(app);
      const response = await agent.post("/api/auth/seatalk").send({
        ssoToken: "private-sso-token", appIndex,
        email: "spoofed@lovito.com", username: "spoofed-user",
      }).expect(200);
      assert.deepEqual(response.body.user, expectedUser);
      assert.equal(logs.length, appIndex);
      const [prefix, line] = logs[appIndex - 1];
      assert.equal(prefix, "[SeaTalk SSO] authentication succeeded:");
      assert.equal(line.includes("\n"), false);
      const logged = JSON.parse(line);
      assert.equal(Number.isFinite(Date.parse(logged.timestamp)), true);
      assert.deepEqual(Object.keys(logged).sort(), ["app", "authMode", "timestamp", "user"]);
      assert.equal(logged.authMode, "seatalk");
      assert.equal(logged.app, appIndex);
      assert.deepEqual(logged.user, expectedUser);
      const forbidden = [
        "private-sso-token", "private-profile-token", "private-profile-secret",
        "private-access-token", "private-password", "spoofed-user", "spoofed@lovito.com",
        ...config.seatalk.apps.flatMap((item) => [item.appId, item.appSecret]),
      ];
      for (const value of forbidden) assert.equal(line.includes(value), false);
      assert.equal(line.includes("raw"), false);
      assert.equal(line.includes("seatalkAppId"), false);
      assert.equal(line.includes(response.headers["set-cookie"][0].split(";")[0]), false);
      await agent.get("/api/auth/status").expect(200);
      await agent.get("/api/init").expect(200);
      await agent.get("/api/airflow/dags").expect(200);
      assert.equal(logs.length, appIndex);
    });
  }
});

test("development login logs the public user with an explicit dev mode and no app", async (t) => {
  const logs = [];
  t.mock.method(console, "info", (...args) => logs.push(args));
  const config = testConfig();
  config.auth.devUser.raw = { token: "private-dev-token" };
  config.auth.devUser.appSecret = "private-dev-secret";
  const app = await createApp({ config, airflowClientFactory: () => mockAirflowClient() });
  const agent = request.agent(app);
  const response = await agent.post("/api/auth/dev").expect(200);
  assert.equal(logs.length, 1);
  assert.equal(logs[0][0], "[Dev Auth] authentication succeeded:");
  const logged = JSON.parse(logs[0][1]);
  assert.equal(logged.authMode, "dev");
  assert.equal(logged.app, null);
  assert.deepEqual(logged.user, response.body.user);
  assert.equal(logs[0][1].includes("private-dev-"), false);
  await agent.get("/api/auth/status").expect(200);
  await agent.get("/api/init").expect(200);
  assert.equal(logs.length, 1);
});

test("SSO or development email rejection never logs authentication success", async (t) => {
  const logs = [];
  t.mock.method(console, "info", (...args) => logs.push(args));
  const config = testConfig();
  config.auth.devUser.email = "dev@example.com";
  const app = await createApp({
    config,
    seatalkAuth: {
      isConfigured: () => true,
      verifySSOToken: async () => ({ employeeCode: "user", email: "user@example.com" }),
    },
    airflowClientFactory: () => assert.fail("Denied users must not reach Airflow"),
  });
  const agent = request.agent(app);
  await agent.post("/api/auth/seatalk").send({ ssoToken: "private-sso-token" }).expect(403);
  await agent.post("/api/auth/dev").expect(403);
  assert.deepEqual(logs, []);
  await agent.get("/api/init").expect(401);
});

test("failed SSO verification never produces an authentication success log", async (t) => {
  const logs = [];
  t.mock.method(console, "info", (...args) => logs.push(args));
  t.mock.method(console, "error", () => {});
  const app = await createApp({
    config: testConfig({ allowDevAuth: false }),
    seatalkAuth: {
      isConfigured: () => true,
      verifySSOToken: async () => {
        throw Object.assign(new Error("Verification rejected"), {
          status: 401, code: "INVALID_SEATALK_SSO_TOKEN", authDiagnostics: [],
        });
      },
    },
    airflowClientFactory: () => assert.fail("Failed authentication must not reach Airflow"),
  });
  const agent = request.agent(app);
  await agent.post("/api/auth/seatalk").send({ ssoToken: "private-sso-token" }).expect(401);
  await agent.get("/api/init").expect(401);
  assert.deepEqual(logs, []);
});

test("session persistence failure returns an error without logging a successful login", async (t) => {
  const logs = [];
  t.mock.method(console, "info", (...args) => logs.push(args));
  t.mock.method(console, "error", () => {});
  const app = await createApp({
    config: testConfig(),
    airflowClientFactory: () => mockAirflowClient(),
  });
  let store;
  app.get("/__test__/session-store", (req, res) => {
    store = req.sessionStore;
    res.sendStatus(200);
  });
  const agent = request.agent(app);
  await agent.get("/__test__/session-store").expect(200);
  t.mock.method(store, "set", (_sessionId, _session, callback) => {
    callback(new Error("Session persistence failed"));
  });
  await agent.post("/api/auth/dev").timeout(1000).expect(500);
  const status = await agent.get("/api/auth/status").expect(200);
  assert.equal(status.body.authenticated, false);
  assert.deepEqual(logs, []);
});

function durableApp(t, { sheetClient, overrides = {} } = {}) {
  const config = testConfig({ admins: ["admin"], allowDevAuth: false });
  config.dataDir = config.cookieDir;
  t.after(() => fs.rmSync(config.dataDir, { recursive: true, force: true }));
  if (sheetClient) config.dagConfSheet = {
    spreadsheetId: "mock", sheetName: "dag_run_conf", credentialsPath: "private-do-not-return",
  };
  const second = { ...config.airflow, id: "second", name: "Second" };
  config.airflowServices.push(second);
  const seatalkAuth = {
    isConfigured: () => true,
    verifySSOToken: async (token, appIndex) => ({
      employeeCode: token + "-" + appIndex,
      username: token, email: token + "@lovito.test", name: "admin",
      raw: { appSecret: "private-profile-secret" },
    }),
  };
  async function boot() {
    const app = await createApp({ config, seatalkAuth, sheetClient,
      airflowClientFactory: service => mockAirflowClient({
        publicConfig: { serviceId: service.id },
        setDagPaused: async (dag, isPaused) => ({ dag, isPaused }),
        ...overrides,
      }),
    });
    t.after(() => app.locals.dagConf.close?.());
    return app;
  }
  async function login(app, username, appIndex = 1) {
    const agent = request.agent(app);
    await agent.post("/api/auth/seatalk").send({ ssoToken: username, appIndex }).expect(200);
    return agent;
  }
  return { boot, login, config };
}

test("preferences survive restarts, empty filters, multiple services and a second SSO app", async t => {
  const { boot, login, config } = durableApp(t);
  const app = await boot();
  const alice = await login(app, "alice");
  const bob = await login(app, "bob");
  const patch = {
    selectedDagId: "first", selectedDagRunId: "manual__older-than-first-page",
    selectedTaskId: "t1", tryNumber: 4, mapIndex: 0, autoTail: false, autoFollowTask: false,
    owner: "", dagCategory: "tag:buyer", dagSearch: "listing", mobileView: "detail",
    logScrollTop: 250, logScrollLeft: 18,
    workspaceLayout: { dag: 310, detail: 540 }, guideTipsSeen: true,
  };
  await alice.post("/api/state").send({
    ...patch, role: "admin", isAdmin: true, user: "bob", conf: { secret: "do-not-persist" },
  }).expect(200);
  await alice.get("/api/admin/users").expect(403); // A matching display name is not an admin identity.
  await bob.get("/api/state").expect(200, {});
  const switchTo = id => alice.post("/api/airflow/switch-service").send({ serviceId: id });
  const switched = (await switchTo("second").expect(200)).body;
  assert.equal(switched.state.guideTipsSeen, true);
  assert.equal(switched.state.selectedDagId, undefined);
  assert.deepEqual(switched.state.workspaceLayout, patch.workspaceLayout);
  await alice.post("/api/state").send({ airflowServiceId: "main", owner: "stale" }).expect(409);
  await alice.post("/api/state").send({ selectedDagId: "second-view", owner: "Another" }).expect(200);
  await switchTo("absent").expect(400);

  const newApp = await boot();
  const user = await login(newApp, "ALICE", 2);
  const init = (await user.get("/api/init").expect(200)).body;
  assert.equal(init.config.serviceId, "second");
  assert.equal(init.state.selectedDagId, "second-view");
  assert.equal(init.config.authUser.isAdmin, false);
  const restored = (await user.post("/api/airflow/switch-service").send({ serviceId: "main" }).expect(200)).body.state;
  for (const [key, value] of Object.entries(patch)) assert.deepEqual(restored[key], value, key);
  const filePath = path.join(config.dataDir, "hub-state.json");
  const snapshot = fs.readFileSync(filePath, "utf8");
  for (const secret of ["private-profile-secret", "do-not-persist", "test-secret", "airflow-password"]) {
    assert.equal(snapshot.includes(secret), false);
  }
  assert.equal(Object.keys(JSON.parse(snapshot).users).length, 2);
  if (process.platform !== "win32") assert.equal(fs.statSync(filePath).mode & 0o777, 0o600);
  await user.delete("/api/state").expect(200, {});
  await user.get("/api/state").expect(200, {});
});

test("concurrent disjoint preferences merge and a malformed state file is never overwritten", async t => {
  const { boot, login, config } = durableApp(t);
  const app = await boot();
  const user = await login(app, "alice");
  const patches = [{ dagSearch: "ads" }, { autoTail: false }, { guideTipsSeen: true }, { owner: "" }];
  await Promise.all(patches.map(patch => user.post("/api/state").send(patch).expect(200)));
  const reloaded = await login(await boot(), "alice");
  const state = (await reloaded.get("/api/state")).body;
  for (const [key, value] of Object.entries(Object.assign({}, ...patches))) assert.equal(state[key], value);
  const file = path.join(config.dataDir, "hub-state.json");
  fs.writeFileSync(file, '{"incomplete":');
  await assert.rejects(boot(), /hub-state.json/);
  assert.equal(fs.readFileSync(file, "utf8"), '{"incomplete":');
});

test("only admins see user profiles, role changes apply to existing sessions and protect the last admin", async t => {
  const { boot, login } = durableApp(t);
  const app = await boot();
  const admin = await login(app, "admin");
  const other = await login(app, "other");
  const usersUrl = "/api/admin/users";
  await request(app).get(usersUrl).expect(401);
  await other.get(usersUrl).expect(403);
  await other.post("/api/state").send({ dagSearch: "private-search" }).expect(200);
  const usersResponse = await admin.get(usersUrl).expect(200);
  assert.equal(usersResponse.body.users.length, 2);
  assert.doesNotMatch(usersResponse.text, /private-search|private-profile-secret/);
  const getUrl = name => usersUrl + "/" + usersResponse.body.users.find(u => u.username === name).id;
  const adminUrl = getUrl("admin");
  const otherUrl = getUrl("other");
  const toggle = "/api/airflow/dags/demo/paused";
  await admin.patch(adminUrl).send({ role: "user" }).expect(409);
  await admin.patch(otherUrl).send({ role: "root" }).expect(400);
  await admin.patch(usersUrl + "/missing").send({ role: "admin" }).expect(404);
  await admin.patch(otherUrl).send({ role: "admin" }).expect(200);
  await other.patch(toggle).send({ isPaused: true }).expect(200);
  assert.equal((await other.get("/api/settings")).body.authUser.isAdmin, true);
  await other.patch(adminUrl).send({ role: "user" }).expect(200);
  await admin.patch(toggle).send({ isPaused: true }).expect(403);
  await admin.patch(adminUrl).send({ role: "admin" }).expect(403);
  assert.equal((await admin.get("/api/auth/status")).body.user.isAdmin, false);
  const restarted = await boot();
  await (await login(restarted, "admin")).get(usersUrl).expect(403);
  const promoted = await login(restarted, "other");
  await promoted.get(usersUrl).expect(200);
  await promoted.patch(otherUrl).send({ role: "user" }).expect(409);
});

test("visible tag allow-list is global per service, empty and automatic are distinct", async t => {
  const { boot, login } = durableApp(t);
  const app = await boot();
  const admin = await login(app, "admin");
  const viewer = await login(app, "viewer");
  const url = "/api/admin/tags";
  const update = (serviceId, visibleTags) => admin.put(url).send({ serviceId, visibleTags });
  await update("second", []).expect(409);
  await update("main", ["not-a-tag"]).expect(400);
  await update("main", ["tag:paid-ads", "tag:paid-ads"]).expect(200);
  assert.deepEqual((await viewer.get("/api/settings")).body.visibleTags, ["tag:paid-ads"]);
  await admin.post("/api/airflow/switch-service").send({ serviceId: "second" }).expect(200);
  assert.equal((await admin.get("/api/init")).body.config.visibleTags, null);
  await update("second", []).expect(200);
  const next = await boot();
  const nextAdmin = await login(next, "admin");
  assert.deepEqual((await nextAdmin.get("/api/settings")).body.visibleTags, []);
  assert.deepEqual((await (await login(next, "viewer")).get("/api/settings")).body.visibleTags, ["tag:paid-ads"]);
  await nextAdmin.put(url).send({ serviceId: "second", visibleTags: null }).expect(200);
  assert.equal((await nextAdmin.get("/api/settings")).body.visibleTags, null);
});

test("run listing forwards the offset and limit to the active Airflow service", async t => {
  const { boot, login } = durableApp(t, { overrides: {
    listDagRuns: async (dagId, limit, offset) => ({ dagId, limit, offset, has_more: true }),
  } });
  const user = await login(await boot(), "alice");
  await user.get("/api/airflow/dags/a%20b/dag-runs?limit=30&offset=60").expect(200, {
    dagId: "a b", limit: "30", offset: "60", has_more: true,
  });
});

test("startup, views and confirmation never wait for Google; only startup and the timer read Sheets", async t => {
  let releaseRead, releaseWrite, reads = 0, writes = 0;
  const pendingRead = new Promise(resolve => { releaseRead = resolve; });
  const pendingWrite = new Promise(resolve => { releaseWrite = resolve; });
  const { boot, login } = durableApp(t, { sheetClient: {
    read: () => { reads++; return pendingRead; },
    write: () => { writes++; return pendingWrite; },
  } });
  t.after(() => { releaseRead(); releaseWrite(); });
  const app = await boot();
  const admin = await login(app, "admin");
  const viewer = await login(app, "viewer");
  const cache = app.locals.dagConf;
  const init = (await admin.get("/api/init").timeout(1000).expect(200)).body;
  assert.equal(init.config.dagConfStatus.ready, false);
  const url = "/api/admin/dag-conf/demo";
  const body = { revision: "", fields: [{ key: "shop", alias: "店铺", tips: "a\nb" }] };
  await admin.put(url).send(body).expect(503);
  releaseRead({ sheetId: 0, rowCount: 1000, rows: [["dag_name", "keys", "alias", "tips"]] });
  await cache.running;
  await viewer.put(url).send(body).expect(403);
  const saved = await admin.put(url).send(body).timeout(1000).expect(202);
  assert.deepEqual(saved.body.dagConfStatus.pending, ["demo"]);
  assert.doesNotMatch(saved.text, /private-do-not-return/);
  assert.equal(writes, 1);
  await admin.put(url).send(body).expect(409);
  const result = await viewer.get("/api/settings").timeout(1000).expect(200);
  assert.deepEqual(result.body.dagConfFieldMapping[0].alias, ["店铺"]);
  assert.deepEqual(result.body.dagConfFieldMapping[0].tips, ["a\nb"]);
  await viewer.post("/api/reload-dag-conf-mapping").expect(200);
  await viewer.get("/api/airflow/dags?owner=").expect(200);
  await viewer.get("/api/init").expect(200);
  await viewer.post("/api/airflow/switch-service").send({ serviceId: "second" }).expect(200);
  assert.equal(reads, 1);
  releaseWrite();
  await cache.running;
  assert.deepEqual(cache.status.pending, []);
  assert.equal(reads, 1);
});
