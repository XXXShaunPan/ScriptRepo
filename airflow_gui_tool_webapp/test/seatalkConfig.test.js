const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { spawnSync } = require("node:child_process");
const test = require("node:test");
const { parseSeaTalkApps, parseEnvContent } = require("../src/config");

test("SeaTalk configuration combines the legacy pair with additional apps", () => {
  assert.deepEqual(parseSeaTalkApps({}), []);
  assert.deepEqual(parseSeaTalkApps({
    SEATALK_APP_ID: " original ",
    SEATALK_APP_SECRET: " original-secret ",
    SEATALK_APPS: JSON.stringify([{ appId: "new", appSecret: "new-secret" }]),
  }), [
    { appId: "original", appSecret: "original-secret" },
    { appId: "new", appSecret: "new-secret" },
  ]);
});

test("additional apps work without legacy credentials, including multiline env JSON", () => {
  const env = parseEnvContent(`SEATALK_APPS=[\n{"appId":"new","appSecret":"fixture-secret"}\n]\n`);
  assert.deepEqual(parseSeaTalkApps(env), [{ appId: "new", appSecret: "fixture-secret" }]);
});

test("malformed app configuration fails closed without including secrets in errors", async (t) => {
  const cases = [
    { SEATALK_APP_ID: "original" },
    { SEATALK_APP_SECRET: "sensitive-fixture" },
    { SEATALK_APPS: '[{"appSecret":"sensitive-fixture"}' },
    { SEATALK_APPS: '{"appId":"id","appSecret":"sensitive-fixture"}' },
    { SEATALK_APPS: '[{"appId":"id"}]' },
    { SEATALK_APPS: '[{"appId":"","appSecret":"sensitive-fixture"}]' },
    { SEATALK_APPS: '[{"appId":"id","appSecret":123}]' },
    { SEATALK_APPS: '[null]' },
    { SEATALK_APPS: '[{"appId":"id","appSecret":"sensitive-fixture"},{"appId":"id","appSecret":"other"}]' },
    {
      SEATALK_APP_ID: "id", SEATALK_APP_SECRET: "sensitive-fixture",
      SEATALK_APPS: '[{"appId":"id","appSecret":"other"}]',
    },
  ];
  for (const [index, env] of cases.entries()) {
    await t.test(`invalid configuration ${index + 1}`, () => {
      assert.throws(() => parseSeaTalkApps(env), (error) => {
        assert.equal(error.message.includes("sensitive-fixture"), false);
        return true;
      });
    });
  }
});

function isolatedConfig(t, files, extraEnv = {}) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "seatalk-config-test-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  fs.mkdirSync(path.join(root, "src"));
  fs.copyFileSync(path.join(__dirname, "../src/config.js"), path.join(root, "src/config.js"));
  for (const [name, content] of Object.entries(files)) {
    const target = path.join(root, name);
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.writeFileSync(target, content);
  }
  const result = spawnSync(process.execPath, ["-e", `
    const config = require(${JSON.stringify(path.join(root, "src/config.js"))});
    console.log(JSON.stringify({
      appIds: config.seatalk.apps.map(app => app.appId),
      allowDevAuth: config.auth.allowDevAuth
    }));
  `], {
    cwd: root,
    env: { PATH: process.env.PATH, NODE_ENV: "development", ...extraEnv },
    encoding: "utf8",
  });
  return { result, root };
}

test(".env.local adds an App and automatically disables implicit dev auth", (t) => {
  const { result } = isolatedConfig(t, {
    ".env.local": 'SEATALK_APPS=[{"appId":"new","appSecret":"local-fixture-secret"}]\n',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), { appIds: ["new"], allowDevAuth: false });
});

test(".env.local preserves the original app, and explicit dev auth remains respected", (t) => {
  const { result } = isolatedConfig(t, {
    ".env": "SEATALK_APP_ID=original\nSEATALK_APP_SECRET=original-secret\nALLOW_DEV_AUTH=true\n",
    ".env.local": 'SEATALK_APPS=[{"appId":"new","appSecret":"local-secret"}]\n',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), { appIds: ["original", "new"], allowDevAuth: true });
});

test("explicit env files override .env.local and process environment overrides both", (t) => {
  const files = {
    ".env": 'SEATALK_APPS=[{"appId":"base","appSecret":"base-secret"}]\n',
    ".env.local": 'SEATALK_APPS=[{"appId":"local","appSecret":"local-secret"}]\n',
    "explicit.env": 'SEATALK_APPS=[{"appId":"explicit","appSecret":"explicit-secret"}]\n',
  };
  const local = isolatedConfig(t, files);
  assert.equal(local.result.status, 0);
  assert.deepEqual(JSON.parse(local.result.stdout).appIds, ["local"]);
  const explicit = isolatedConfig(t, files, { AIRFLOW_WEBAPP_ENV_PATH: "explicit.env" });
  assert.equal(explicit.result.status, 0);
  assert.deepEqual(JSON.parse(explicit.result.stdout).appIds, ["explicit"]);
  const processEnv = isolatedConfig(t, files, {
    AIRFLOW_WEBAPP_ENV_PATH: "explicit.env",
    SEATALK_APPS: '[{"appId":"process","appSecret":"process-secret"}]',
  });
  assert.equal(processEnv.result.status, 0);
  assert.deepEqual(JSON.parse(processEnv.result.stdout).appIds, ["process"]);
});
