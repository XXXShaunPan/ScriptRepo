const path = require("node:path");
const { createHash } = require("node:crypto");
const { JsonStore } = require("./jsonStore");

const REFRESH_MS = 30 * 60 * 1000;
const HEADER = ["dag_name", "keys", "alias", "tips"];

function hash(value) {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex");
}

function invalid(message) {
  throw Object.assign(new Error(message), { status: 400, code: "INVALID_DAG_CONF" });
}

function normalizeFields(dagId, fields) {
  if (typeof dagId !== "string" || !/^[\w.-]{1,250}$/.test(dagId) ||
      !Array.isArray(fields) || fields.length > 128) {
    invalid("DAG 名称无效或字段数超过 128。");
  }
  const seen = new Set();
  return fields.map((item, i) => {
    const key = typeof item?.key === "string" ? item.key.trim() : "";
    const alias = item?.alias ?? "";
    const tips = item?.tips ?? "";
    if (!key || key.length > 255 || /[\u0000-\u001f]/.test(key) ||
        ["__proto__", "constructor", "prototype"].includes(key)) {
      invalid("第 " + (i + 1) + " 行的 keys 不能为空、含控制字符或使用保留名称。");
    }
    if (seen.has(key)) invalid("第 " + (i + 1) + " 行的 keys 重复。");
    if (typeof alias !== "string" || alias.length > 512 ||
        typeof tips !== "string" || tips.length > 50000) {
      invalid("第 " + (i + 1) + " 行的 alias 或 tips 无效或过长。");
    }
    seen.add(key);
    return { key, alias: alias.trim(), tips };
  });
}

function parseSheet(sheet) {
  if (!Number.isInteger(sheet?.sheetId) || !Number.isInteger(sheet.rowCount) ||
      !HEADER.every((name, i) => sheet.rows[0]?.[i]?.trim() === name)) {
    throw new Error("Invalid dag_run_conf sheet header");
  }
  const groups = new Map();
  for (const row of sheet.rows.slice(1)) {
    if (row.every(text => !text.trim())) continue;
    const [dagId, key, alias, tips] = row;
    if (!groups.has(dagId)) groups.set(dagId, []);
    groups.get(dagId).push({ key, alias, tips });
  }
  for (const [id, fields] of groups) groups.set(id, normalizeFields(id, fields));
  return groups;
}

function planWrite(sheet, { dagId, fields }) {
  const rows = [...sheet.rows];
  const indexes = [];
  rows.forEach((row, i) => {
    if (i && row[0] === dagId) indexes.push(i);
  });
  const changed = [];
  for (let i = 0; i < Math.max(indexes.length, fields.length); i++) {
    const index = indexes[i] ?? rows.length;
    const f = fields[i];
    const row = f ? [dagId, f.key, f.alias, f.tips] : ["", "", "", ""];
    if (row.every((value, col) => value === rows[index]?.[col])) continue;
    rows[index] = row;
    changed.push(index);
  }
  return { sheet: { ...sheet, rows }, changed };
}

function currentMapping(data) {
  const groups = data.sheet ? parseSheet(data.sheet) : new Map();
  for (const { dagId, fields } of data.pending) groups.set(dagId, fields);
  return [...groups].filter(([, fields]) => fields.length).map(([dagId, fields]) => ({
    dag_name: dagId,
    keys: fields.map(f => f.key),
    alias: fields.map(f => f.alias),
    tips: fields.map(f => f.tips),
    revision: hash(fields),
  }));
}

// The local snapshot contains the last confirmed sheet layout and a durable,
// per-DAG outbox. Edits never wait behind a network operation.
class DagConfCache {
  static async open(dir, source, client) {
    const name = "dag-conf-" + hash([source.spreadsheetId, source.sheetName]).slice(0, 16) + ".json";
    const file = await JsonStore.open(path.join(dir, name), {
      version: 1, sheet: null, lastReadAt: null, pending: [],
    });
    return new DagConfCache(file, client);
  }

  constructor(file, client) {
    this.file = file;
    this.client = client;
    this.retryMs = 5000;
    this.writable = false;
  }

  get mapping() {
    if (this.generation !== this.file.data) {
      this.cachedMapping = currentMapping(this.file.data);
      this.generation = this.file.data;
    }
    return this.cachedMapping;
  }

  get status() {
    const { sheet, lastReadAt, pending } = this.file.data;
    return {
      ready: Boolean(sheet), lastReadAt,
      readFailed: Boolean(this.readFailed),
      writeFailed: Boolean(this.retry),
      pending: [...new Set(pending.map(item => item.dagId))],
    };
  }

  start() {
    this.interval = setInterval(() => this.sync(true), REFRESH_MS);
    this.interval.unref();
    return this.sync(true);
  }

  close() {
    this.closed = true;
    clearInterval(this.interval);
    clearTimeout(this.retry);
    return this.running;
  }

  async save(dagId, fields, revision) {
    const normalized = normalizeFields(dagId, fields);
    await this.file.update(data => {
      if (!data.sheet) {
        throw Object.assign(new Error("配置尚未载入，请稍后再试。"), {
          status: 503, code: "DAG_CONF_UNAVAILABLE",
        });
      }
      const current = currentMapping(data).find(m => m.dag_name === dagId);
      if (revision !== (current?.revision || "")) {
        throw Object.assign(new Error("该 DAG 的配置已变更，请重新打开编辑器后再保存。"), {
          status: 409, code: "DAG_CONF_CONFLICT",
        });
      }
      // The head may already have reached Sheets even if the response timed
      // out. Finish it idempotently before applying a newer edit or deletion.
      data.pending = data.pending.filter((item, i) => i === 0 || item.dagId !== dagId);
      data.pending.push({ dagId, fields: normalized });
    });
    this.sync();
  }

  // Only start() and its 30-minute timer may request a read. Serialize remote
  // operations so a late sheet response can never overwrite a newer local edit.
  sync(read = false) {
    if (this.closed) return;
    if (read) this.readRequested = true;
    if (!this.running) {
      this.running = this.drain().finally(() => {
        this.running = null;
        if (this.readRequested || this.canWrite()) this.sync();
      });
    }
    return this.running;
  }

  canWrite() {
    return this.writable && !this.retry && this.file.data.pending.length > 0;
  }

  async drain() {
    while (!this.closed && (this.readRequested || this.canWrite())) {
      if (this.readRequested) {
        this.readRequested = false;
        try {
          const sheet = await this.client.read();
          parseSheet(sheet); // Reject partial/invalid configurations as a unit.
          await this.file.update(data => {
            data.sheet = sheet;
            data.lastReadAt = new Date().toISOString();
          });
          this.readFailed = false;
          this.writable = true;
        } catch (error) {
          this.readFailed = true;
          this.writable = false;
          console.warn("[DAG conf] Sheets read failed; keeping local snapshot.", error.response?.status || error.code || "");
        }
        continue;
      }

      const { sheet, pending: [item] } = this.file.data;
      try {
        const plan = planWrite(sheet, item);
        await this.client.write(plan.sheet, plan.changed);
        await this.file.update(data => {
          data.sheet = plan.sheet;
          data.sheet.rowCount = Math.max(plan.sheet.rowCount, plan.sheet.rows.length);
          data.pending.shift();
        });
        this.retryMs = 5000;
      } catch (error) {
        if (this.closed) break;
        console.warn("[DAG conf] Sheets write failed; retry scheduled.", error.response?.status || error.code || "");
        this.retry = setTimeout(() => {
          this.retry = null;
          this.sync();
        }, this.retryMs);
        this.retry.unref();
        this.retryMs = Math.min(this.retryMs * 2, 5 * 60 * 1000);
      }
    }
  }
}

module.exports = { DagConfCache, REFRESH_MS, normalizeFields, parseSheet, planWrite };
