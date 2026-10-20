function authError(status, code, message, authDiagnostics = []) {
  return Object.assign(new Error(message), { status, code, authDiagnostics });
}

function providerCode(data) {
  const value = data?.code;
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }
  return typeof value === "string" && /^\d{1,8}$/.test(value)
    ? Number(value)
    : null;
}

function responseDiagnostic(stage, response, data, transport) {
  // Never copy response messages, profiles, URLs, credentials or tokens to logs.
  return {
    stage,
    ...(transport ? { transport } : {}),
    httpStatus: response.status,
    providerCode: providerCode(data),
    ...(stage === "verify_sso" ? { profileReceived: Boolean(data?.profile) } : {}),
  };
}

class SeaTalkAppAuth {
  constructor(seatalkConfig = {}) {
    this.appId = seatalkConfig.appId || "";
    this.appSecret = seatalkConfig.appSecret || "";
    this.apiBaseUrl = String(
      seatalkConfig.apiBaseUrl || "https://openapi.seatalk.io",
    ).replace(/\/+$/, "");
    this.appAccessToken = "";
    this.appAccessTokenExpiresAt = 0;
    this.appAccessTokenPromise = null;
    this.requestTimeoutMs = seatalkConfig.requestTimeoutMs || 10000;
  }

  isConfigured() {
    return Boolean(this.appId && this.appSecret);
  }

  async postJson(url, body, headers = {}) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), this.requestTimeoutMs);
    try {
      const response = await fetch(url, {
        method: "POST",
        headers: {
          Accept: "application/json",
          "Content-Type": "application/json",
          ...headers,
        },
        body: JSON.stringify(body),
        signal: controller.signal,
      });
      const text = await response.text();
      let data = {};
      try {
        data = text ? JSON.parse(text) : {};
      } catch {
        // A failed response body may contain credentials; do not retain it.
      }
      return { response, data };
    } catch {
      throw authError(
        502,
        "SEATALK_UNAVAILABLE",
        "SeaTalk 认证服务暂时不可用，请稍后重试。",
        [{
          stage: new URL(url).pathname.endsWith("/auth/app_access_token")
            ? "app_access_token" : "verify_sso",
          outcome: "network_error",
        }],
      );
    } finally {
      clearTimeout(timeout);
    }
  }

  async getAppAccessToken() {
    if (!this.isConfigured()) {
      throw new Error("SeaTalk SSO is not configured");
    }
    if (this.appAccessToken && Date.now() < this.appAccessTokenExpiresAt) {
      return this.appAccessToken;
    }

    if (!this.appAccessTokenPromise) {
      this.appAccessTokenPromise = this.requestAppAccessToken().finally(() => {
        this.appAccessTokenPromise = null;
      });
    }
    return this.appAccessTokenPromise;
  }

  async requestAppAccessToken() {
    const { response, data } = await this.postJson(
      `${this.apiBaseUrl}/auth/app_access_token`,
      {
        app_id: this.appId,
        app_secret: this.appSecret,
      },
    );

    if (!response.ok || providerCode(data) !== 0 || !data?.app_access_token) {
      throw authError(
        502,
        "SEATALK_UNAVAILABLE",
        "SeaTalk App 认证失败，请检查服务端配置。",
        [responseDiagnostic("app_access_token", response, data)],
      );
    }

    this.appAccessToken = data.app_access_token;
    const expireSeconds = Number(data.expire || 0);
    this.appAccessTokenExpiresAt = expireSeconds
      ? Math.max(0, expireSeconds * 1000 - 60 * 1000)
      : Date.now() + 55 * 60 * 1000;
    return this.appAccessToken;
  }

  async verifySSOToken(ssoToken, allowAccessTokenRefresh = true) {
    const token = String(ssoToken || "").trim();
    if (!token) {
      throw new Error("Missing SeaTalk SSO token");
    }

    const appAccessToken = await this.getAppAccessToken();
    const { response, data } = await this.postJson(
      `${this.apiBaseUrl}/sso/v2/verify`,
      { token },
      { Authorization: `Bearer ${appAccessToken}` },
    );
    const code = providerCode(data);
    const diagnostics = [responseDiagnostic("verify_sso", response, data, "bearer")];
    if (
      response.ok &&
      code === 0 &&
      data.profile &&
      typeof data.profile === "object" &&
      !Array.isArray(data.profile)
    ) {
      return this.normalizeProfile(data.profile);
    }

    if (code === 100 && response.status < 500) {
      // App authentication failed before SSO verification; refresh once for this app.
      if (allowAccessTokenRefresh) {
        if (this.appAccessToken === appAccessToken) {
          this.appAccessToken = "";
          this.appAccessTokenExpiresAt = 0;
        }
        try {
          return await this.verifySSOToken(token, false);
        } catch (error) {
          error.authDiagnostics = [...diagnostics, ...(error.authDiagnostics || [])];
          throw error;
        }
      }
      throw authError(
        502,
        "SEATALK_APP_ACCESS_TOKEN_REJECTED",
        "SeaTalk 拒绝了服务端 App Access Token，请检查 App 配置。",
        diagnostics,
      );
    }

    // Do not replay an SSO token after code 2002 (or any other verification
    // rejection). Another candidate must receive a new token from the SDK.
    const unavailable = response.status >= 500 || response.status === 429;
    throw authError(
      unavailable ? 502 : 401,
      unavailable ? "SEATALK_UNAVAILABLE" : "INVALID_SEATALK_SSO_TOKEN",
      unavailable
        ? "SeaTalk 认证服务暂时不可用，请稍后重试。"
        : "SeaTalk 登录验证未通过，请从已配置的 App 重新打开。",
      diagnostics,
    );
  }

  normalizeProfile(profile = {}) {
    const email = normalizeIdentity(profile.email);
    const username = pickFirstIdentity(
      profile.username,
      profile.user_name,
      profile.userName,
      profile.login_name,
      profile.loginName,
      profile.account,
      profile.account_name,
      profile.accountName,
      profile.email && String(profile.email).split("@")[0],
    );
    const name = pickFirstIdentity(
      profile.name,
      profile.display_name,
      profile.displayName,
      profile.real_name,
      profile.realName,
      profile.nick_name,
      profile.nickName,
      profile.nickname,
    );
    return {
      employeeCode: pickFirstIdentity(
        profile.employee_code,
        profile.employeeCode,
        profile.code,
      ),
      username,
      email,
      name,
      raw: profile,
    };
  }
}

class SeaTalkAuth {
  constructor(seatalkConfig = {}) {
    const apps = seatalkConfig.apps?.length
      ? seatalkConfig.apps
      : [seatalkConfig];
    this.clients = apps
      .filter((app) => app.appId && app.appSecret)
      .map((app) => new SeaTalkAppAuth({
        apiBaseUrl: seatalkConfig.apiBaseUrl,
        requestTimeoutMs: seatalkConfig.requestTimeoutMs,
        appId: app.appId,
        appSecret: app.appSecret,
      }));
  }

  isConfigured() {
    return this.clients.length > 0;
  }

  get configuredAppCount() {
    return this.clients.length;
  }

  async verifySSOToken(ssoToken, appIndex) {
    const token = String(ssoToken || "").trim();
    if (!token) {
      throw authError(400, "MISSING_SEATALK_SSO_TOKEN", "缺少 SeaTalk SSO Token。");
    }
    if (!this.isConfigured()) {
      throw authError(503, "SEATALK_NOT_CONFIGURED", "服务端尚未配置 SeaTalk SSO。");
    }
    if (appIndex === undefined && this.clients.length > 1) {
      throw authError(
        400,
        "SEATALK_APP_SELECTION_REQUIRED",
        "SeaTalk 登录流程已更新，请刷新页面后从工作区重新打开。",
      );
    }
    const selectedApp = appIndex === undefined ? 1 : appIndex;
    if (!Number.isInteger(selectedApp) || selectedApp < 1 || selectedApp > this.clients.length) {
      throw authError(400, "INVALID_SEATALK_APP_INDEX", "SeaTalk App 选择无效，请刷新页面后重试。");
    }
    const client = this.clients[selectedApp - 1];
    try {
      const user = await client.verifySSOToken(token);
      // Keep the verified source on the server; publicUser omits this field.
      return { ...user, seatalkAppId: client.appId, seatalkAppIndex: selectedApp };
    } catch (error) {
      const unavailable = error.code !== "INVALID_SEATALK_SSO_TOKEN";
      const diagnostics = (error.authDiagnostics || [{ stage: "unknown" }])
        .map((detail) => ({ app: selectedApp, ...detail }));
      throw authError(
        unavailable ? 502 : 401,
        unavailable ? "SEATALK_UNAVAILABLE" : "INVALID_SEATALK_SSO_TOKEN",
        unavailable
          ? "SeaTalk 认证服务暂时不可用，请稍后重试。"
          : "SeaTalk 登录验证未通过，请从已配置的 App 重新打开。",
        diagnostics,
      );
    }
  }
}

function normalizeIdentity(value) {
  return String(value || "").trim();
}

function pickFirstIdentity(...values) {
  for (const value of values) {
    const normalized = normalizeIdentity(value);
    if (normalized) {
      return normalized;
    }
  }
  return "";
}

function identityKey(value) {
  return normalizeIdentity(value).toLowerCase();
}

function hasLovitoEmail(user) {
  const email = normalizeIdentity(user?.email);
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) && /lovito/i.test(email);
}

function userIdentityCandidates(user = {}) {
  const email = normalizeIdentity(user.email);
  return [
    user.employeeCode,
    user.username,
    email,
    email && email.split("@")[0],
    user.name,
  ]
    .map(identityKey)
    .filter(Boolean);
}

function isAdminUser(user, adminEmployeeCodes = []) {
  const allowed = new Set(adminEmployeeCodes.map(identityKey).filter(Boolean));
  return userIdentityCandidates(user).some((candidate) =>
    allowed.has(candidate),
  );
}

function publicUser(user = {}, adminEmployeeCodes = []) {
  if (!user.employeeCode && !user.username && !user.email && !user.name) {
    return null;
  }
  return {
    employeeCode: user.employeeCode || "",
    username: user.username || "",
    email: user.email || "",
    name: user.name || user.username || user.email || user.employeeCode || "",
    isAdmin: isAdminUser(user, adminEmployeeCodes),
  };
}

module.exports = {
  SeaTalkAuth,
  hasLovitoEmail,
  isAdminUser,
  publicUser,
  userIdentityCandidates,
};
