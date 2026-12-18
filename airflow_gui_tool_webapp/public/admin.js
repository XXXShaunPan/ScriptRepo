// Management dialogs share the workspace's existing backdrop, controls and icons.
window.hubAdmin = (() => {
  let modal, body, feedback, save, cancel;
  let active = null;

  function bind() {
    modal = elements.adminModal;
    body = $("adminBody");
    feedback = $("adminFeedback");
    save = $("saveAdminButton");
    cancel = $("cancelAdminButton");
    elements.manageUsersButton.addEventListener("click", openUsers);
    elements.manageTagsButton.addEventListener("click", openTags);
    elements.editDagConfButton.addEventListener("click", openConf);
    modal.addEventListener("click", event => {
      if (event.target === modal || event.target.closest("[data-admin-close]")) close();
    });
    modal.addEventListener("keydown", event => {
      if (event.key !== "Tab") return;
      const items = [...modal.querySelectorAll("button:enabled, input:enabled, select:enabled, textarea:enabled")]
        .filter(item => item.getClientRects().length);
      const first = items[0], last = items.at(-1);
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    });
    save.addEventListener("click", () => submit(active?.save));
  }

  function open(mode, title, meta, hint) {
    const dialog = { opener: document.activeElement, mode, busy: false };
    active = dialog;
    $("adminTitle").textContent = title;
    $("adminMeta").textContent = meta;
    modal.dataset.mode = mode;
    save.hidden = mode === "users";
    cancel.textContent = mode === "users" ? "关闭" : "取消";
    save.disabled = false;
    message(hint);
    body.replaceChildren();
    modal.hidden = false;
    elements.appShell.inert = true;
    requestAnimationFrame(() => {
      if (active === dialog) (body.querySelector("input:not([type=checkbox])") || cancel).focus();
    });
    return dialog;
  }

  function close() {
    if (!active || (active.busy && state.canToggleDag)) return;
    const opener = active.opener;
    active = null;
    modal.hidden = true;
    body.replaceChildren();
    elements.appShell.inert = false;
    opener?.focus();
  }

  function message(text, error = false) {
    feedback.textContent = text;
    feedback.classList.toggle("error", error);
  }

  async function submit(action) {
    const dialog = active;
    if (!action || !dialog || dialog.busy || !state.canToggleDag) return;
    dialog.busy = true;
    save.disabled = true;
    body.inert = true;
    try {
      const result = await action();
      if (dialog === active && result) {
        dialog.busy = false;
        close();
        showToast(result);
      }
    } catch (error) {
      if (dialog === active) message(error.message, true);
      if (error.status === 403 || error.status === 409) refreshSettings();
    } finally {
      dialog.busy = false;
      if (active === dialog || !active) {
        body.inert = false;
        save.disabled = false;
        body.querySelector('[aria-invalid="true"]')?.focus();
      }
    }
  }

  async function openUsers() {
    if (!state.canToggleDag) return;
    const dialog = open("users", "用户管理", "已访问任务中心的用户", "至少保留一名管理员。");
    body.innerHTML = '<div class="empty-state">正在读取用户…</div>';
    try {
      const { users } = await api.listUsers();
      if (active !== dialog) return;
      $("adminMeta").textContent = `共 ${users.length} 人 · 按最近访问时间排序`;
      body.innerHTML = `
        <div class="admin-toolbar">
          <input id="userSearch" type="search" placeholder="搜索姓名 / 邮箱 / 工号" aria-label="搜索用户" />
          <span id="adminCount" class="chip category"></span>
        </div>
        <div class="user-row user-heading"><span>用户</span><span>上次访问</span><span>身份</span></div>
        <div id="userRows"></div>
        <div id="noUsers" class="empty-state" hidden>没有匹配的用户</div>`;
      const search = $("userSearch");
      function renderUsers() {
        const admins = users.filter(u => u.role === "admin").length;
        const drafts = new Map([...$("userRows").children].map(row => [
          row.dataset.user, row.querySelector("select").value,
        ]));
        $("adminCount").textContent = `${admins} 位管理员`;
        $("userRows").innerHTML = users.map(user => {
          const self = user.email.toLowerCase() === state.config.authUser.email.toLowerCase();
          const locked = user.role === "admin" && admins === 1;
          const role = locked ? "admin" : drafts.get(user.id) || user.role;
          const name = user.name || user.username || user.email;
          return `
            <div class="user-row" data-user="${escapeAttr(user.id)}">
              <div class="user-profile">
                <span class="user-initial" aria-hidden="true">${escapeHtml([...name][0])}</span>
                <div>
                  <strong>${escapeHtml(name)}${self ? "（我）" : ""}</strong>
                  <span>${escapeHtml(user.email)}</span>
                </div>
              </div>
              <time title="首次访问：${escapeAttr(formatTime(user.firstSeenAt))}">${escapeHtml(formatTime(user.lastSeenAt))}</time>
              <div class="role-control">
                <select aria-label="${escapeAttr(name)} 的身份" ${locked ? "disabled" : ""}>
                  <option value="admin" ${role === "admin" ? "selected" : ""}>管理员</option>
                  <option value="user" ${role === "user" ? "selected" : ""}>用户</option>
                </select>
                <button type="button" class="button primary compact" ${role === user.role ? "disabled" : ""}>确认</button>
              </div>
            </div>`;
        }).join("");
        filterUsers();
      }
      function filterUsers() {
        const query = search.value.trim().toLowerCase();
        const rows = $("userRows").children;
        users.forEach((user, index) => {
          rows[index].hidden = ![user.name, user.username, user.email, user.employeeCode]
            .join(" ").toLowerCase().includes(query);
        });
        $("noUsers").hidden = [...rows].some(row => !row.hidden);
      }
      search.addEventListener("input", filterUsers);
      $("userRows").addEventListener("change", event => {
        const row = event.target.closest("[data-user]");
        const user = users.find(u => u.id === row.dataset.user);
        row.querySelector("button").disabled = event.target.value === user.role;
      });
      $("userRows").addEventListener("click", event => {
        if (!event.target.closest("button")) return;
        const row = event.target.closest("[data-user]");
        const role = row.querySelector("select").value;
        submit(async () => {
          const { user, authUser } = await api.setUserRole(row.dataset.user, role);
          if (dialog !== active) return;
          Object.assign(users.find(u => u.id === user.id), user);
          applySettings({ authUser });
          if (dialog !== active) return showToast("身份已更新");
          renderUsers();
          message(`${user.name} 的身份已更新为${role === "admin" ? "管理员" : "用户"}。`);
        });
      });
      renderUsers();
      search.focus();
    } catch (error) {
      if (active === dialog) renderError(body, error);
      if (error.status === 403) refreshSettings();
    }
  }

  function openTags() {
    if (!state.canToggleDag) return;
    const serviceId = state.config.serviceId;
    const dialog = open("tags", "展示标签", state.config.serviceLabel || serviceId,
      "对当前服务的所有用户生效，未展示的标签不影响 DAG 可见性。");
    const tags = new Map();
    for (const tag of getDagTagValues({ tags: state.availableTags }, { includeHidden: true })) {
      const key = dagTagCategoryKey(tag);
      if (!tags.has(key)) tags.set(key, tag);
    }
    const options = [...tags].sort((a, b) => a[1].localeCompare(b[1], "zh-Hans-CN"));
    body.innerHTML = `
      <div class="admin-toolbar">
        <label class="tag-auto"><input id="autoTags" type="checkbox" ${!state.visibleTags ? "checked" : ""} />
          自动展示全部（含新标签）</label>
        <span id="tagSummary" class="chip category"></span>
      </div>
      <div class="tag-tools">
        <input id="tagSearch" type="search" placeholder="搜索标签" aria-label="搜索标签" />
        <button type="button" class="button ghost compact" id="selectTags">全选</button>
        <button type="button" class="button ghost compact" id="clearTags">清空</button>
      </div>
      <div class="tag-options">
        ${options.map(([key, label]) => `
          <label class="tag-option">
            <input type="checkbox" value="${escapeAttr(key)}"
              ${!state.visibleTags || state.visibleTags.has(key) ? "checked" : ""} />
            <span>${escapeHtml(label)}</span>
          </label>`).join("")}
      </div>
      <div class="empty-state" id="noTags" hidden>没有匹配的标签</div>`;
    const auto = $("autoTags");
    const inputs = [...body.querySelectorAll(".tag-option input")];
    function count() {
      $("tagSummary").textContent = `已选 ${inputs.filter(input => input.checked).length} / ${inputs.length}`;
    }
    function setAll(checked, filtered = false) {
      for (const input of inputs) {
        if (!filtered || !input.parentElement.hidden) input.checked = checked;
      }
      count();
    }
    auto.addEventListener("change", () => { if (auto.checked) setAll(true); });
    for (const input of inputs) input.addEventListener("change", () => {
      auto.checked = false;
      count();
    });
    $("selectTags").onclick = () => { auto.checked = false; setAll(true, true); };
    $("clearTags").onclick = () => { auto.checked = false; setAll(false, true); };
    $("tagSearch").oninput = event => {
      const term = event.target.value.trim().toLowerCase();
      for (const input of inputs) {
        input.parentElement.hidden = !input.parentElement.textContent.toLowerCase().includes(term);
      }
      $("noTags").hidden = inputs.some(input => !input.parentElement.hidden);
    };
    $("noTags").hidden = inputs.length > 0;
    count();
    dialog.save = async () => {
      const selected = inputs.filter(input => input.checked).map(input => input.value);
      const result = await api.setVisibleTags(serviceId, auto.checked ? null : selected);
      applySettings(result);
      return "展示标签已更新";
    };
  }

  const columns = [
    ["keys", "传给 Airflow 的 JSON 字段名。必填，同一个 DAG 内不可重复。"],
    ["alias", "输入框显示的名称。留空时显示 keys，不改变提交给 Airflow 的字段名。"],
    ["tips", "填写参数时的提示，支持多行。留空时不显示提示图标。"],
  ];

  function openConf() {
    const dagId = state.selectedDag?.dag_id;
    if (!state.canToggleDag || !dagId) return;
    const mapping = state.dagConfFieldMapping.find(item => item.dag_name === dagId);
    const dialog = open("conf", "编辑 dag_run conf", dagId, "保存后立即生效，后台同步至 Google Sheet。");
    body.innerHTML = `
      <div class="conf-columns">
        ${columns.map(([name, hint]) => `
          <div>${name}<button class="column-help" type="button"
            aria-label="${name} 说明：${hint}" title="${hint}">?</button></div>`).join("")}
      </div>
      <div id="confRows"></div>
      <div class="empty-state" id="noFields">无字段，保存后将使用 JSON 输入框。</div>
      <button id="addConfField" type="button" class="button ghost compact">
        <svg><use href="#icon-plus"></use></svg>新增字段
      </button>`;
    const rows = $("confRows");
    const add = $("addConfField");
    function updateCount() {
      $("noFields").hidden = rows.children.length > 0;
      add.disabled = rows.children.length >= 128;
    }
    function addRow(key = "", alias = "", tips = "") {
      const row = document.createElement("div");
      row.className = "conf-edit-row";
      row.innerHTML = `
        <input name="key" type="text" aria-label="keys" placeholder="字段名" autocomplete="off"
          maxlength="255" spellcheck="false" />
        <input name="alias" type="text" aria-label="alias" placeholder="显示名称" autocomplete="off"
          maxlength="512" />
        <textarea name="tips" aria-label="tips" placeholder="输入提示，可换行" maxlength="50000"></textarea>
        <button class="icon-button small danger" type="button" title="删除字段" aria-label="删除字段">
          <svg><use href="#icon-trash"></use></svg>
        </button>`;
      const [keyInput, aliasInput] = row.querySelectorAll("input");
      const tipInput = row.querySelector("textarea");
      keyInput.value = key;
      aliasInput.value = alias;
      tipInput.value = tips;
      tipInput.rows = Math.min(7, Math.max(2, tips.split("\n").length));
      row.querySelector("button").onclick = () => {
        row.remove();
        updateCount();
        add.focus();
      };
      rows.appendChild(row);
      updateCount();
      return keyInput;
    }
    for (const [index, key] of (mapping?.keys || []).entries()) {
      addRow(key, mapping.alias?.[index], mapping.tips?.[index]);
    }
    if (!mapping?.keys.length) addRow();
    add.onclick = () => addRow().focus();
    body.querySelectorAll(".column-help").forEach((button, i) => {
      button.onfocus = button.onclick = () => message(columns[i][1]);
    });
    dialog.save = async () => {
      const fields = [];
      const seen = new Set();
      for (const row of rows.children) {
        const input = row.querySelector("[name=key]");
        input.removeAttribute("aria-invalid");
        const key = input.value.trim();
        const error = !key ? "keys 不能为空" : seen.has(key) ? "keys 重复" :
          ["constructor", "prototype", "__proto__"].includes(key) ? "keys 不能使用保留名称" : "";
        if (error) {
          input.setAttribute("aria-invalid", "true");
          throw new Error(`第 ${fields.length + 1} 行：${error}。`);
        }
        seen.add(key);
        fields.push({
          key, alias: row.querySelector("[name=alias]").value.trim(),
          tips: row.querySelector("[name=tips]").value,
        });
      }
      const settings = await api.saveDagConf(dagId, fields, mapping?.revision || "");
      applySettings(settings, { forceConf: state.selectedDag?.dag_id === dagId });
      return "配置已生效，正在后台同步";
    };
  }

  return { bind, close };
})();
