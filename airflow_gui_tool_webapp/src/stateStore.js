const path = require("node:path");
const { createHash } = require("node:crypto");
const { JsonStore } = require("./jsonStore");

function error(status, code, message) {
  return Object.assign(new Error(message), { status, code });
}

// A verified address is required by the login gate and stable across SeaTalk apps.
// Never take a user id, identity, role or an Airflow service from a preference patch.
function userId(profile) {
  return createHash("sha256").update(profile.email.trim().toLowerCase()).digest("hex");
}

function applyPreferences(user, serviceId, patch) {
  const prefs = user.preferences;
  const view = user.views["service:" + serviceId] ||= {};
  prefs.airflowServiceId = serviceId;
  for (const key of ["guideTipsSeen", "autoTail", "autoFollowTask"]) {
    if (typeof patch[key] === "boolean") prefs[key] = patch[key];
  }
  if (["dag", "detail", "log"].includes(patch.mobileView)) prefs.mobileView = patch.mobileView;
  if (patch.workspaceLayout) {
    const { dag, detail } = patch.workspaceLayout;
    if ([dag, detail].every(n => Number.isFinite(n) && n > 0 && n <= 32768)) {
      prefs.workspaceLayout = { dag: Math.round(dag), detail: Math.round(detail) };
    }
  }
  for (const key of [
    "owner", "dagSearch", "dagCategory", "selectedDagId", "selectedDagRunId",
    "selectedTaskId", "executionDate",
  ]) {
    if (typeof patch[key] === "string" && patch[key].length <= 1024) view[key] = patch[key];
  }
  for (const [key, min] of [
    ["tryNumber", 1], ["mapIndex", -1], ["logOffset", 0], ["logScrollTop", 0], ["logScrollLeft", 0],
  ]) {
    if (Number.isSafeInteger(patch[key]) && patch[key] >= min) view[key] = patch[key];
  }
  prefs.updatedAt = new Date().toISOString();
  return { ...prefs, ...view };
}

class StateStore {
  static async open(dir, publicIdentity) {
    const file = await JsonStore.open(path.join(dir, "hub-state.json"), {
      version: 1, users: {}, tags: {},
    });
    if (!file.data.users || !file.data.tags) throw new Error("Invalid hub-state.json");
    return new StateStore(file, publicIdentity);
  }

  constructor(file, publicIdentity) {
    this.file = file;
    this.publicIdentity = publicIdentity;
  }

  identity(profile, data = this.file.data) {
    if (!profile) return null;
    const identity = this.publicIdentity(profile);
    const role = data.users[userId(profile)]?.role;
    if (role) identity.isAdmin = role === "admin";
    return identity;
  }

  visit(profile, { onlyIfStale = false } = {}) {
    const id = userId(profile);
    if (onlyIfStale && Date.now() - Date.parse(this.file.data.users[id]?.lastSeenAt) < 60000) {
      return this.identity(profile);
    }
    return this.file.update(data => {
      const now = new Date().toISOString();
      const record = data.users[id] ||= {
        id, firstSeenAt: now, views: {}, preferences: {},
      };
      const { employeeCode, username, email, name } = this.publicIdentity(profile);
      record.profile = { employeeCode, username, email, name };
      record.lastSeenAt = now;
      return this.identity(record.profile, data);
    });
  }

  listUsers(data = this.file.data) {
    return Object.values(data.users).map(({ id, profile, firstSeenAt, lastSeenAt }) => {
      const { isAdmin } = this.identity(profile, data);
      return { ...profile, id, firstSeenAt, lastSeenAt, role: isAdmin ? "admin" : "user" };
    }).sort((a, b) => b.lastSeenAt.localeCompare(a.lastSeenAt));
  }

  assertAdmin(profile, data = this.file.data) {
    if (!this.identity(profile, data)?.isAdmin) {
      throw error(403, "FORBIDDEN", "此操作仅限管理员。");
    }
  }

  setRole(actor, id, role) {
    return this.file.update(data => {
      this.assertAdmin(actor, data);
      if (!["admin", "user"].includes(role)) {
        throw error(400, "INVALID_ROLE", "身份必须是管理员或用户。");
      }
      if (!Object.hasOwn(data.users, id)) throw error(404, "UNKNOWN_USER", "未找到该用户。");
      data.users[id].role = role;
      const users = this.listUsers(data);
      if (!users.some(user => user.role === "admin")) {
        throw error(409, "LAST_ADMIN", "至少需要保留一名管理员。");
      }
      return users.find(user => user.id === id);
    });
  }

  visibleTags(serviceId) {
    // null = automatically include new tags. [] deliberately hides every tag.
    return this.file.data.tags["service:" + serviceId] ?? null;
  }

  setVisibleTags(actor, serviceId, tags) {
    return this.file.update(data => {
      this.assertAdmin(actor, data);
      if (tags !== null && (!Array.isArray(tags) || tags.length > 2000 ||
        tags.some(t => typeof t !== "string" || !/^tag:[a-z0-9\u4e00-\u9fa5-]{1,512}$/.test(t)))) {
        throw error(400, "INVALID_TAGS", "标签列表无效。");
      }
      data.tags["service:" + serviceId] = tags === null ? null : [...new Set(tags)];
      return data.tags["service:" + serviceId];
    });
  }

  readState(profile, serviceId) {
    const record = this.file.data.users[userId(profile)];
    if (!record?.preferences?.airflowServiceId) return {};
    const active = serviceId || record.preferences.airflowServiceId;
    return {
      ...record.preferences, ...record.views["service:" + active],
      ...(active && { airflowServiceId: active }),
    };
  }

  savePatch(profile, serviceId, patch) {
    return this.file.update(data => applyPreferences(data.users[userId(profile)], serviceId, patch));
  }

  clearState(profile) {
    return this.file.update(data => {
      const user = data.users[userId(profile)];
      user.views = {};
      user.preferences = {};
      return {};
    });
  }
}

module.exports = { StateStore };
