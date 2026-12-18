const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const express = require("express");
const session = require("express-session");
const config = require("../src/config");
const { AirflowClient } = require("../src/airflowClient");
const { StateStore } = require("../src/stateStore");
const { DagConfCache } = require("../src/dagConfCache");
const { DagConfSheet } = require("../src/dagConfSheet");
const {
  SeaTalkAuth,
  hasLovitoEmail,
  publicUser,
} = require("./seatalkAuth");
const packageJson = require("../package.json");
const SESSION_COOKIE_NAME = "lovito_task_hub.sid";

function rejectEmailAccess(req, res) {
  req.session.destroy(() => {
    res.clearCookie(SESSION_COOKIE_NAME);
    res.status(403).json({
      error: "EMAIL_NOT_ALLOWED",
      message: "访问受限：仅允许邮箱包含 lovito 的用户查看任务中心。",
    });
  });
}

async function completeLogin(req, res, appConfig, profile, authMode) {
  const { stateStore } = req.app.locals;
  req.session.user = profile;
  req.session.authMode = authMode;
  const saved = stateStore.readState(profile);
  req.session.airflowServiceId = findAirflowService(appConfig, saved.airflowServiceId).id;
  try {
    await new Promise((resolve, reject) => {
      req.session.save((error) => error ? reject(error) : resolve());
    });
  } catch (error) {
    // Do not report a successful login (or retry persisting it on response end)
    // if the session store did not save the authenticated identity.
    req.session = null;
    throw error;
  }

  let user;
  try {
    user = await stateStore.visit(profile);
  } catch (error) {
    req.session.destroy(() => {});
    throw error;
  }
  console.info(
    authMode === "seatalk"
      ? "[SeaTalk SSO] authentication succeeded:"
      : "[Dev Auth] authentication succeeded:",
    JSON.stringify({
      timestamp: new Date().toISOString(),
      authMode,
      app: authMode === "seatalk" && Number.isInteger(profile.seatalkAppIndex)
        ? profile.seatalkAppIndex : null,
      user,
    }),
  );
  res.json({ user });
}

function safeFilePart(value) {
  return (
    String(value || "airflow")
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 48) || "airflow"
  );
}

function serviceHash(service) {
  return crypto
    .createHash("sha1")
    .update(`${service.baseUrl}|${service.username}`)
    .digest("hex")
    .slice(0, 12);
}

function cookieStorePathForService(appConfig, service) {
  const fileName = `${safeFilePart(service.id)}-${serviceHash(service)}.json`;
  return path.join(appConfig.cookieDir, fileName);
}

function publicAirflowServices(appConfig) {
  return appConfig.airflowServices.map((service) => ({
    id: service.id,
    name: service.name,
    alias: service.alias,
    label: service.label,
    baseUrl: service.baseUrl,
    username: service.username,
    owner: service.owner,
  }));
}

function findAirflowService(appConfig, serviceId) {
  return (
    appConfig.airflowServices.find((service) => service.id === serviceId) ||
    appConfig.airflowServices.find(
      (service) => service.id === appConfig.defaultAirflowServiceId,
    ) ||
    appConfig.airflowServices[0]
  );
}

function asyncHandler(handler) {
  return (req, res, next) => {
    Promise.resolve(handler(req, res, next)).catch(next);
  };
}

function requireAuth(req, res, next) {
  if (!req.session.user) {
    res.status(401).json({
      error: "UNAUTHENTICATED",
      message: "Please open this WebApp in SeaTalk and sign in first.",
    });
    return;
  }
  next();
}

function requireAdmin(req, res, next) {
  req.app.locals.stateStore.assertAdmin(req.session.user);
  next();
}

function activeServiceId(appConfig, req) {
  return req.session.airflowServiceId || appConfig.defaultAirflowServiceId;
}

function workspaceSettings(req, serviceId) {
  const { stateStore, dagConf, tagCatalog } = req.app.locals;
  const authUser = stateStore.identity(req.session.user);
  return {
    serviceId,
    authUser,
    canToggleDag: authUser.isAdmin,
    visibleTags: stateStore.visibleTags(serviceId),
    ...(authUser.isAdmin && { availableTags: tagCatalog.get(serviceId) }),
    dagConfFieldMapping: dagConf.mapping,
    dagConfStatus: dagConf.status,
  };
}

function publicConfig(appConfig, req, getClient, seatalkAuth) {
  const service = findAirflowService(
    appConfig,
    activeServiceId(appConfig, req),
  );
  const client = getClient(service.id);
  const settings = workspaceSettings(req, service.id);
  const user = settings.authUser;
  return {
    ...client.publicConfig,
    services: publicAirflowServices(appConfig),
    ...settings,
    appVersion: packageJson.version,
    update: {
      mode: "web",
      checkOnStart: false,
      checkIntervalHours: 0,
    },
    systemUsername:
      user?.username ||
      (user?.email ? String(user.email).split("@")[0] : "") ||
      user?.name ||
      user?.employeeCode ||
      "",
    defaultServiceId: appConfig.defaultAirflowServiceId,
    seatalk: {
      configured: seatalkAuth.isConfigured(),
      devAuthAvailable: Boolean(appConfig.auth.allowDevAuth),
    },
  };
}

async function createApp(options = {}) {
  const appConfig = options.config || config;
  if (!appConfig.auth.sessionSecret) {
    throw new Error("SESSION_SECRET is required in production");
  }

  fs.mkdirSync(appConfig.cookieDir, { recursive: true });

  const dataDir = appConfig.dataDir || appConfig.cookieDir;
  const stateStore = await StateStore.open(dataDir, profile =>
    publicUser(profile, appConfig.seatalk.adminEmployeeCodes));
  const sheet = appConfig.dagConfSheet;
  const dagConf = sheet
    ? await DagConfCache.open(dataDir, sheet, options.sheetClient || new DagConfSheet(sheet))
    : { mapping: options.dagConfFieldMapping || [], status: { ready: false, pending: [] } };
  const seatalkAuth =
    options.seatalkAuth || new SeaTalkAuth(appConfig.seatalk || {});
  const clientCache = new Map();
  const airflowClientFactory =
    options.airflowClientFactory ||
    ((service) =>
      new AirflowClient({
        ...service,
        serviceId: service.id,
        serviceName: service.name,
        cookieStorePath: cookieStorePathForService(appConfig, service),
      }));

  function getClient(serviceId) {
    const service = findAirflowService(appConfig, serviceId);
    if (!clientCache.has(service.id)) {
      clientCache.set(service.id, airflowClientFactory(service));
    }
    return clientCache.get(service.id);
  }

  function getRequestClient(req) {
    return getClient(activeServiceId(appConfig, req));
  }

  const app = express();
  app.locals.stateStore = stateStore;
  app.locals.dagConf = dagConf;
  app.locals.tagCatalog = new Map();
  // Service readiness and all browser requests are independent of Google latency.
  dagConf.start?.();
  app.disable("x-powered-by");
  app.use(express.json({ limit: "2mb" }));
  app.use(
    session({
      name: SESSION_COOKIE_NAME,
      secret: appConfig.auth.sessionSecret,
      resave: false,
      saveUninitialized: false,
      cookie: {
        httpOnly: true,
        sameSite: "lax",
        secure: process.env.NODE_ENV === "production",
        maxAge: 7 * 24 * 60 * 60 * 1000,
      },
    }),
  );

  // Recheck existing sessions too, including sessions created before this rule.
  app.use("/api", (req, res, next) => {
    if (req.session.user && !hasLovitoEmail(req.session.user)) {
      rejectEmailAccess(req, res);
      return;
    }
    next();
  });

  app.get("/api/auth/status", (req, res) => {
    res.set("Cache-Control", "no-store");
    res.json({
      authenticated: Boolean(req.session.user),
      user: stateStore.identity(req.session.user),
      seatalkConfigured: seatalkAuth.isConfigured(),
      seatalkAppCount: seatalkAuth.configuredAppCount ?? (seatalkAuth.isConfigured() ? 1 : 0),
      devAuthAvailable: Boolean(appConfig.auth.allowDevAuth),
    });
  });

  app.post(
    "/api/auth/dev",
    asyncHandler(async (req, res) => {
      if (!appConfig.auth.allowDevAuth) {
        res.status(403).json({
          error: "DEV_AUTH_DISABLED",
          message: "Development auth is disabled.",
        });
        return;
      }
      const user = {
        ...appConfig.auth.devUser,
        employeeCode: String(appConfig.auth.devUser.employeeCode || "dev"),
      };
      if (!hasLovitoEmail(user)) {
        rejectEmailAccess(req, res);
        return;
      }
      await completeLogin(req, res, appConfig, user, "dev");
    }),
  );

  app.post(
    "/api/auth/seatalk",
    asyncHandler(async (req, res) => {
      const profile = await seatalkAuth.verifySSOToken(
        req.body?.ssoToken,
        req.body?.appIndex,
      );
      if (!hasLovitoEmail(profile)) {
        rejectEmailAccess(req, res);
        return;
      }
      await completeLogin(req, res, appConfig, profile, "seatalk");
    }),
  );

  app.post("/api/auth/logout", (req, res) => {
    req.session.destroy(() => {
      res.json({ ok: true });
    });
  });

  app.get(
    "/api/init",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.set("Cache-Control", "no-store");
      await stateStore.visit(req.session.user, { onlyIfStale: true });
      res.json({
        config: publicConfig(appConfig, req, getClient, seatalkAuth),
        state: stateStore.readState(req.session.user, activeServiceId(appConfig, req)),
      });
    }),
  );

  app.get("/api/settings", requireAuth, (req, res) => {
    res.set("Cache-Control", "private, no-cache");
    res.json(workspaceSettings(req, activeServiceId(appConfig, req)));
  });

  // Old WebViews still POST on refresh; this is strictly a memory read.
  app.post("/api/reload-dag-conf-mapping", requireAuth, (_req, res) => {
    res.json({ dagConfFieldMapping: dagConf.mapping });
  });

  app.get("/api/admin/users", requireAuth, requireAdmin, (_req, res) => {
    res.set("Cache-Control", "no-store");
    res.json({ users: stateStore.listUsers() });
  });

  app.patch("/api/admin/users/:id", requireAuth, requireAdmin, asyncHandler(async (req, res) => {
    const user = await stateStore.setRole(req.session.user, req.params.id, req.body?.role);
    res.json({ user, authUser: stateStore.identity(req.session.user) });
  }));

  app.put("/api/admin/tags", requireAuth, requireAdmin, asyncHandler(async (req, res) => {
    const serviceId = activeServiceId(appConfig, req);
    if (req.body?.serviceId !== serviceId) {
      return res.status(409).json({ error: "SERVICE_CHANGED", message: "当前 Airflow 服务已切换。" });
    }
    const visibleTags = await stateStore.setVisibleTags(req.session.user, serviceId, req.body?.visibleTags);
    res.json({ serviceId, visibleTags });
  }));

  app.put("/api/admin/dag-conf/:dagId", requireAuth, requireAdmin, asyncHandler(async (req, res) => {
    if (!dagConf.save) {
      return res.status(503).json({ error: "DAG_CONF_UNAVAILABLE", message: "未配置 Google Sheet。" });
    }
    await dagConf.save(req.params.dagId, req.body?.fields, req.body?.revision);
    res.status(202).json(workspaceSettings(req, activeServiceId(appConfig, req)));
  }));

  app.post(
    "/api/airflow/switch-service",
    requireAuth,
    asyncHandler(async (req, res) => {
      const service = findAirflowService(appConfig, req.body?.serviceId);
      if (service.id !== req.body?.serviceId) {
        return res.status(400).json({ error: "UNKNOWN_SERVICE", message: "未找到该 Airflow 服务。" });
      }
      const state = await stateStore.savePatch(req.session.user, service.id, {});
      req.session.airflowServiceId = service.id;
      res.json({
        config: publicConfig(appConfig, req, getClient, seatalkAuth),
        state,
      });
    }),
  );

  app.post(
    "/api/airflow/relogin",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(await getRequestClient(req).relogin());
    }),
  );

  app.get(
    "/api/airflow/dags",
    requireAuth,
    asyncHandler(async (req, res) => {
      const result = await getRequestClient(req).listDags(req.query.owner);
      const { availableTags, ...list } = result;
      app.locals.tagCatalog.set(activeServiceId(appConfig, req), availableTags);
      res.json(stateStore.identity(req.session.user).isAdmin ? result : list);
    }),
  );

  app.patch(
    "/api/airflow/dags/:dagId/paused",
    requireAuth,
    requireAdmin,
    asyncHandler(async (req, res) => {
      res.json(
        await getRequestClient(req).setDagPaused(
          req.params.dagId,
          req.body?.isPaused,
        ),
      );
    }),
  );

  app.get(
    "/api/airflow/dags/:dagId/code",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(await getRequestClient(req).getDagCode(req.params.dagId));
    }),
  );

  app.get(
    "/api/airflow/dags/:dagId/tasks",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(await getRequestClient(req).listTasks(req.params.dagId));
    }),
  );

  app.get(
    "/api/airflow/dags/:dagId/dag-runs",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(
        await getRequestClient(req).listDagRuns(
          req.params.dagId,
          req.query.limit,
          req.query.offset,
        ),
      );
    }),
  );

  app.post(
    "/api/airflow/dags/:dagId/dag-runs",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(
        await getRequestClient(req).triggerDag(
          req.params.dagId,
          req.body?.conf || {},
          req.body?.runId || "",
        ),
      );
    }),
  );

  app.get(
    "/api/airflow/dags/:dagId/dag-runs/:dagRunId",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(
        await getRequestClient(req).getDagRun(
          req.params.dagId,
          req.params.dagRunId,
        ),
      );
    }),
  );

  app.get(
    "/api/airflow/dags/:dagId/dag-runs/:dagRunId/task-instances",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(
        await getRequestClient(req).listTaskInstances(
          req.params.dagId,
          req.params.dagRunId,
        ),
      );
    }),
  );

  app.get(
    "/api/airflow/dags/:dagId/dag-runs/:dagRunId/task-instances/:taskId/tries",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(
        await getRequestClient(req).listTaskTries(
          req.params.dagId,
          req.params.dagRunId,
          req.params.taskId,
          req.query.mapIndex,
        ),
      );
    }),
  );

  app.post(
    "/api/airflow/tasks/terminate",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(await getRequestClient(req).terminateTask(req.body || {}));
    }),
  );

  app.get(
    "/api/airflow/logs",
    requireAuth,
    asyncHandler(async (req, res) => {
      res.json(await getRequestClient(req).getTaskLog(req.query));
    }),
  );

  app.get("/api/state", requireAuth, (req, res) => {
    res.json(stateStore.readState(req.session.user, activeServiceId(appConfig, req)));
  });

  app.post("/api/state", requireAuth, asyncHandler(async (req, res) => {
    const serviceId = activeServiceId(appConfig, req);
    if (req.body?.airflowServiceId && req.body.airflowServiceId !== serviceId) {
      return res.status(409).json({ error: "SERVICE_CHANGED", message: "当前 Airflow 服务已切换。" });
    }
    res.json(await stateStore.savePatch(req.session.user, serviceId, req.body || {}));
  }));

  app.delete("/api/state", requireAuth, asyncHandler(async (req, res) => {
    res.json(await stateStore.clearState(req.session.user));
  }));

  app.post("/api/notify", requireAuth, (_req, res) => {
    res.json({ ok: true });
  });

  app.get("/api/update/check", requireAuth, (_req, res) => {
    res.json({
      enabled: false,
      hasUpdate: false,
      currentVersion: packageJson.version,
      message: "WebApp 版本由部署流程更新，无需桌面自动更新。",
    });
  });

  app.use(express.static(path.join(__dirname, "..", "public")));

  app.use((req, res, next) => {
    if (req.path.startsWith("/api/")) {
      res.status(404).json({ error: "NOT_FOUND", message: "API not found" });
      return;
    }
    next();
  });

  app.use((error, _req, res, _next) => {
    if (Array.isArray(error.authDiagnostics)) {
      console.error("[SeaTalk SSO] authentication failed:", JSON.stringify({
        code: error.code,
        attempts: error.authDiagnostics,
      }));
    } else if (!error.status || error.status >= 500) {
      console.error(error);
    }
    res.status(error.status || 500).json({
      error: error.code || "INTERNAL_ERROR",
      message: error.message || "Internal server error",
    });
  });

  return app;
}

if (require.main === module) {
  createApp()
    .then((app) => {
      const { host, port } = config.server;
      const server = app.listen(port, host, () => {
        console.log(`SeaTalk SSO configured apps: ${config.seatalk.apps.length}`);
        console.log(
          `Lovito Task Hub WebApp listening at http://${host}:${port}`,
        );
      });
      const shutdown = () => {
        server.close();
        server.closeIdleConnections?.();
        app.locals.dagConf.close?.();
      };
      process.once("SIGTERM", shutdown);
      process.once("SIGINT", shutdown);
    })
    .catch((error) => {
      console.error(error);
      process.exitCode = 1;
    });
}

module.exports = {
  createApp,
};
