(function () {
  const sdk = window.st || null;
  let authPromise = null;
  let authStatus = null;

  function encodePart(value) {
    return encodeURIComponent(String(value || ""));
  }

  function queryString(params = {}, { keepEmpty = false } = {}) {
    const search = new URLSearchParams();
    Object.entries(params).forEach(([key, value]) => {
      if (value !== undefined && value !== null && (keepEmpty || value !== "")) {
        search.set(key, String(value));
      }
    });
    const text = search.toString();
    return text ? `?${text}` : "";
  }

  async function requestJson(path, options = {}) {
    const response = await fetch(path, {
      credentials: "same-origin",
      headers: {
        Accept: "application/json",
        ...(options.body ? { "Content-Type": "application/json" } : {}),
        ...(options.headers || {}),
      },
      ...options,
      body:
        options.body && typeof options.body !== "string"
          ? JSON.stringify(options.body)
          : options.body,
    });
    const text = await response.text();
    let data = {};
    try {
      data = text ? JSON.parse(text) : {};
    } catch {
      data = { message: text };
    }
    if (!response.ok) {
      const error = new Error(data.message || `${response.status} ${response.statusText}`);
      error.status = response.status;
      error.payload = data;
      if (response.status === 403 && data.error === "EMAIL_NOT_ALLOWED") {
        authStatus = null;
        authPromise = null;
        window.dispatchEvent(
          new CustomEvent("airflow:access-denied", {
            detail: { message: error.message },
          }),
        );
      }
      throw error;
    }
    return data;
  }

  async function getAuthStatus({ force = false } = {}) {
    if (!authStatus || force) {
      authStatus = await requestJson("/api/auth/status", { cache: "no-store" });
    }
    return authStatus;
  }

  function isSeaTalkRuntime() {
    const appName = sdk?.clientInfo?.app;
    return String(appName || "").toLowerCase() === "seatalk";
  }

  async function getSeaTalkToken() {
    if (!sdk?.getSSOToken) {
      throw new Error("当前页面没有加载 SeaTalk Web SDK");
    }
    const token = await sdk.getSSOToken();
    if (typeof token !== "string" || !token.trim()) {
      throw new Error("SeaTalk SDK 未返回有效的 SSO Token，请关闭页面后从工作区重新打开。");
    }
    return token;
  }

  async function loginWithSeaTalk() {
    const status = await getAuthStatus({ force: true });
    if (status.authenticated) {
      return status;
    }

    if (isSeaTalkRuntime()) {
      const appCount = Number.isSafeInteger(status.seatalkAppCount) && status.seatalkAppCount > 0
        ? status.seatalkAppCount : 1;
      const pinnedApp = new URLSearchParams(window.location?.search || "").get("seatalkApp");
      const selectedApp = pinnedApp === null ? null : Number(pinnedApp);
      if (pinnedApp !== null && (
        !/^[1-9]\d*$/.test(pinnedApp) || !Number.isSafeInteger(selectedApp) || selectedApp > appCount
      )) {
        throw new Error("SeaTalk App 入口参数无效，请检查入口 URL 中的 seatalkApp 序号。");
      }
      const candidates = selectedApp === null
        ? Array.from({ length: appCount }, (_, index) => index + 1)
        : [selectedApp];
      const usedTokens = new Set();
      for (const [attempt, appIndex] of candidates.entries()) {
        // A rejected verification may consume the SSO token. Every app candidate
        // gets its own SDK request instead of replaying the previous token.
        const ssoToken = await getSeaTalkToken();
        if (usedTokens.has(ssoToken)) {
          throw new Error(
            "SeaTalk SDK 重复返回已使用的 SSO Token，请重新打开页面，或在对应 App 入口 URL 指定 seatalkApp 序号。",
          );
        }
        usedTokens.add(ssoToken);
        try {
          const result = await requestJson("/api/auth/seatalk", {
            method: "POST",
            body: { ssoToken, appIndex },
          });
          authStatus = {
            authenticated: true,
            user: result.user,
            seatalkConfigured: true,
            devAuthAvailable: status.devAuthAvailable,
          };
          return authStatus;
        } catch (error) {
          const candidateFailed =
            (error.status === 401 || error.status === 502) &&
            ["INVALID_SEATALK_SSO_TOKEN", "SEATALK_UNAVAILABLE", "SEATALK_APP_ACCESS_TOKEN_REJECTED"]
              .includes(error.payload?.error);
          if (!candidateFailed || attempt === candidates.length - 1) {
            // In particular, EMAIL_NOT_ALLOWED must never try another candidate.
            throw error;
          }
        }
      }
      throw new Error("SeaTalk 登录验证未通过，请从对应 App 重新打开。");
    }

    if (status.devAuthAvailable) {
      const result = await requestJson("/api/auth/dev", {
        method: "POST",
        body: {},
      });
      authStatus = {
        authenticated: true,
        user: result.user,
        seatalkConfigured: status.seatalkConfigured,
        devAuthAvailable: true,
      };
      return authStatus;
    }

    throw new Error("请在 SeaTalk Workspace 内打开本 WebApp 完成登录。");
  }

  async function ensureAuthenticated() {
    if (!authPromise) {
      authPromise = loginWithSeaTalk().catch((error) => {
        authPromise = null;
        throw error;
      });
    }
    return authPromise;
  }

  async function authenticatedRequest(path, options) {
    const previous = await ensureAuthenticated();
    try {
      return await requestJson(path, options);
    } catch (error) {
      if (error.status !== 401 || error.payload?.error !== "UNAUTHENTICATED") throw error;
      // A process restart drops sessions, not preferences. Share a fresh SSO
      // handshake, never reload the WebView or automatically replay an action.
      if (previous === authStatus) {
        authPromise = null;
        authStatus = null;
      }
      const next = await ensureAuthenticated();
      if (previous.user?.email?.toLowerCase() !== next.user?.email?.toLowerCase()) {
        const message = "登录账号已改变，请重新打开任务中心。";
        window.dispatchEvent(new CustomEvent("airflow:access-denied", { detail: { message } }));
        throw new Error(message);
      }
      if (options?.method && path !== "/api/state") {
        throw new Error("已重新登录，请确认后重试。");
      }
      return requestJson(path, options);
    }
  }

  async function notify(message) {
    if (sdk?.toast && isSeaTalkRuntime()) {
      try {
        await sdk.toast({ message: String(message || "") });
      } catch {
        // The in-page toast still handles feedback if SeaTalk toast fails.
      }
    }
    return authenticatedRequest("/api/notify", {
      method: "POST",
      body: { message },
    }).catch(() => ({ ok: false }));
  }

  function downloadTextFile(fileName, content) {
    const blob = new Blob([`${String(content || "").trimEnd()}\n`], {
      type: "text/x-python;charset=utf-8",
    });
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = fileName || "new_dag.py";
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
  }

  function normalizeDagFileName(fileName, dagId) {
    const fallbackName = dagId ? `${dagId}_dag` : "new_dag";
    const baseName =
      String(fileName || fallbackName)
        .trim()
        .replace(/\.py$/i, "")
        .replace(/[^A-Za-z0-9_.-]+/g, "_")
        .replace(/^_+|_+$/g, "") || "new_dag";
    return `${baseName}.py`;
  }

  window.airflowApp = {
    loginWithSeaTalk,
    getInit: async () => authenticatedRequest("/api/init"),
    getSettings: () => authenticatedRequest("/api/settings", { cache: "no-cache" }),
    listUsers: () => authenticatedRequest("/api/admin/users", { cache: "no-store" }),
    setUserRole: (id, role) =>
      authenticatedRequest(`/api/admin/users/${encodePart(id)}`, {
        method: "PATCH", body: { role },
      }),
    setVisibleTags: (serviceId, visibleTags) =>
      authenticatedRequest("/api/admin/tags", {
        method: "PUT", body: { serviceId, visibleTags },
      }),
    saveDagConf: (dagId, fields, revision) =>
      authenticatedRequest(`/api/admin/dag-conf/${encodePart(dagId)}`, {
        method: "PUT", body: { fields, revision },
      }),
    checkUpdate: async () => authenticatedRequest("/api/update/check"),
    downloadUpdate: async () => {
      throw new Error("WebApp 版本由部署流程更新，无需下载桌面更新包。");
    },
    installUpdate: async () => {
      throw new Error("WebApp 版本由部署流程更新，无需安装桌面更新包。");
    },
    onUpdateEvent: () => () => {},
    switchAirflowService: async (serviceId) =>
      authenticatedRequest("/api/airflow/switch-service", {
        method: "POST",
        body: { serviceId },
      }),
    relogin: async () =>
      authenticatedRequest("/api/airflow/relogin", { method: "POST" }),
    saveDagFile: async (payload = {}) => {
      const fileName = normalizeDagFileName(payload.fileName, payload.dagId);
      downloadTextFile(fileName, payload.code || "");
      return { downloaded: true, filePath: fileName };
    },
    getDagCode: async (dagId) =>
      authenticatedRequest(`/api/airflow/dags/${encodePart(dagId)}/code`),
    listDags: async (owner) =>
      authenticatedRequest(
        `/api/airflow/dags${queryString({ owner }, { keepEmpty: true })}`,
      ),
    setDagPaused: async (dagId, isPaused) =>
      authenticatedRequest(`/api/airflow/dags/${encodePart(dagId)}/paused`, {
        method: "PATCH",
        body: { isPaused },
      }),
    listTasks: async (dagId) =>
      authenticatedRequest(`/api/airflow/dags/${encodePart(dagId)}/tasks`),
    listDagRuns: async (dagId, limit, offset = 0) =>
      authenticatedRequest(
        `/api/airflow/dags/${encodePart(dagId)}/dag-runs${queryString({ limit, offset })}`,
      ),
    getDagRun: async (dagId, dagRunId) =>
      authenticatedRequest(
        `/api/airflow/dags/${encodePart(dagId)}/dag-runs/${encodePart(dagRunId)}`,
      ),
    listTaskInstances: async (dagId, dagRunId) =>
      authenticatedRequest(
        `/api/airflow/dags/${encodePart(dagId)}/dag-runs/${encodePart(
          dagRunId,
        )}/task-instances`,
      ),
    listTaskTries: async (dagId, dagRunId, taskId, mapIndex) =>
      authenticatedRequest(
        `/api/airflow/dags/${encodePart(dagId)}/dag-runs/${encodePart(
          dagRunId,
        )}/task-instances/${encodePart(taskId)}/tries${queryString({ mapIndex })}`,
      ),
    triggerDag: async (dagId, conf, runId) =>
      authenticatedRequest(`/api/airflow/dags/${encodePart(dagId)}/dag-runs`, {
        method: "POST",
        body: { conf, runId },
      }),
    terminateTask: async (params) =>
      authenticatedRequest("/api/airflow/tasks/terminate", {
        method: "POST",
        body: params,
      }),
    getTaskLog: async (params) =>
      authenticatedRequest(`/api/airflow/logs${queryString(params)}`),
    saveState: async (patch) =>
      authenticatedRequest("/api/state", { method: "POST", body: patch, keepalive: true }),
    clearState: async () =>
      authenticatedRequest("/api/state", { method: "DELETE" }),
    notify,
  };
})();
