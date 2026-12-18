const fs = require("node:fs/promises");
const path = require("node:path");
const { randomUUID } = require("node:crypto");

// One process owns a data directory. Readers never wait on an in-progress write;
// writers publish a complete generation only after it has been atomically saved.
class JsonStore {
  static async open(file, initial) {
    await fs.mkdir(path.dirname(file), { recursive: true, mode: 0o700 });
    let data = initial;
    try {
      data = JSON.parse(await fs.readFile(file, "utf8"));
      if (data?.version !== initial.version) throw new Error("Unsupported snapshot version");
    } catch (error) {
      if (error.code !== "ENOENT") {
        // Never overwrite corrupt data or silently restore a revoked administrator.
        throw new Error("Cannot load " + path.basename(file) + "; check the snapshot before restarting.");
      }
    }
    return new JsonStore(file, data);
  }

  constructor(file, data) {
    this.file = file;
    this.data = data;
    this.idle = Promise.resolve();
  }

  update(change) {
    const result = this.idle.then(async () => {
      const draft = structuredClone(this.data);
      const value = change(draft);
      const tmp = this.file + "." + randomUUID() + ".tmp";
      try {
        const handle = await fs.open(tmp, "wx", 0o600);
        try {
          await handle.writeFile(JSON.stringify(draft) + "\n");
          await handle.sync();
        } finally {
          await handle.close();
        }
        await fs.rename(tmp, this.file);
      } catch (error) {
        await fs.unlink(tmp).catch(() => {});
        console.error("[Task Hub] Snapshot write failed:", path.basename(this.file), error.code);
        throw Object.assign(new Error("本地存储暂不可用，未保存，请重试。"), {
          code: "STORAGE_FAILED", status: 503,
        });
      }
      this.data = draft;
      return value;
    });
    this.idle = result.catch(() => {});
    return result;
  }
}

module.exports = { JsonStore };
