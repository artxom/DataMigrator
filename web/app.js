/**
 * Hetero DB Migrator (Rust) Workbench Controller
 * Pure ES Modules + strict zero-innerHTML DOM construction + CSRF protection.
 */

const state = {
  csrfToken: "",
  desktopMode: false,
  dialects: [],
  connections: [],
  explorerTables: [],
  mappingRows: [],
  ddlPreview: "",
  alterPreview: "",
  jobMode: "DB_SYNC",
  shardMode: "HASH_MOD",
  shardFilter: "ALL",
  allShards: [],
  shardsVersion: 0,
  logSeq: 0,
  allLogs: [],
  radarRows: [],
  selectedRadarIndex: -1,
  wasRunning: false,
};

const TRANSFORM_OPTIONS = [
  ["NONE", "无"],
  ["MASK_PHONE", "手机号掩码"],
  ["MASK_ID_CARD", "身份证掩码"],
  ["MASK_BANK_CARD", "银行卡掩码"],
  ["MASK_NAME", "姓名脱敏"],
  ["SHA256_HASH", "SHA-256 哈希"],
  ["STRIP_NUL", "清洗 0x00"],
];

function el(tag, attrs = {}, children = []) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === null || v === undefined) continue;
    if (k === "className") {
      node.className = String(v);
    } else if (k === "textContent") {
      node.textContent = String(v);
    } else if (k === "dataset" && typeof v === "object") {
      for (const [dk, dv] of Object.entries(v)) {
        node.dataset[dk] = String(dv);
      }
    } else if (typeof v === "boolean") {
      if (v) node.setAttribute(k, "");
    } else {
      node.setAttribute(k, String(v));
    }
  }
  for (const child of children) {
    if (child === null || child === undefined) continue;
    if (typeof child === "string" || typeof child === "number") {
      node.appendChild(document.createTextNode(String(child)));
    } else {
      node.appendChild(child);
    }
  }
  return node;
}

function showToast(message, type = "info") {
  const container = document.getElementById("toast-container");
  if (!container) return;
  const item = el("div", { className: `toast-item toast-${type}`, textContent: message });
  container.appendChild(item);
  setTimeout(() => item.remove(), 3800);
}

function askConfirmation(title, message) {
  return new Promise((resolve) => {
    const dialog = document.getElementById("confirm-dialog");
    document.getElementById("confirm-dialog-title").textContent = title;
    document.getElementById("confirm-dialog-message").textContent = message;
    const onClose = () => {
      dialog.removeEventListener("close", onClose);
      resolve(dialog.returnValue === "confirm");
    };
    dialog.addEventListener("close", onClose);
    dialog.showModal();
  });
}

function openPreviewDialog(title, codeText, metaText = "") {
  document.getElementById("preview-dialog-title").textContent = title;
  document.getElementById("preview-dialog-code").textContent = codeText;
  document.getElementById("preview-dialog-meta").textContent = metaText;
  document.getElementById("preview-dialog").showModal();
}

function setupDialogLightDismissFallbacks() {
  if (!("closedBy" in HTMLDialogElement.prototype)) {
    document.querySelectorAll("dialog").forEach((dialog) => {
      dialog.addEventListener("click", (event) => {
        if (event.target !== dialog) return;
        const rect = dialog.getBoundingClientRect();
        const inside =
          rect.top <= event.clientY &&
          event.clientY <= rect.top + rect.height &&
          rect.left <= event.clientX &&
          event.clientX <= rect.left + rect.width;
        if (!inside) dialog.close("cancel");
      });
    });
  }
}

async function apiGet(path) {
  const res = await fetch(path, {
    method: "GET",
    credentials: "same-origin",
    headers: { Accept: "application/json" },
  });
  const data = await res.json();
  if (!res.ok || data.ok === false) {
    throw new Error(data.error || `请求失败 (${res.status})`);
  }
  return data;
}

async function apiPost(path, body = {}) {
  const res = await fetch(path, {
    method: "POST",
    credentials: "same-origin",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json",
      "X-CSRF-Token": state.csrfToken,
    },
    body: JSON.stringify(body),
  });
  const data = await res.json();
  if (!res.ok || data.ok === false) {
    throw new Error(data.error || `操作失败 (${res.status})`);
  }
  return data;
}

function populateDialectSelect() {
  const sel = document.getElementById("conn-form-type");
  sel.replaceChildren();
  const list =
    state.dialects.length > 0
      ? state.dialects
      : [
          { db_kind: "DWS", display_name: "Huawei Cloud DWS (GaussDB)", default_port: 8000 },
          { db_kind: "PG", display_name: "PostgreSQL", default_port: 5432 },
          { db_kind: "MYSQL", display_name: "MySQL", default_port: 3306 },
          { db_kind: "SQLITE", display_name: "SQLite 3", default_port: 0 },
        ];
  list.forEach((d) => {
    sel.appendChild(
      el("option", { value: d.db_kind, textContent: `${d.display_name} (${d.db_kind})` })
    );
  });
}

function renderConnections() {
  document.getElementById("conn-count-badge").textContent = String(state.connections.length);
  const listEl = document.getElementById("conn-list");
  listEl.replaceChildren();
  const explorerConnId = document.getElementById("explorer-conn-select").value;

  state.connections.forEach((conn) => {
    const isSelected = conn.id === explorerConnId;
    const item = el("li", {
      className: `conn-item${isSelected ? " active" : ""}`,
      dataset: { id: conn.id },
    });

    const envTag = conn.env_tag || "DEV";
    const nameWrap = el("div", { className: "conn-name-wrap" }, [
      el("span", { className: `db-badge db-badge-${conn.db_type}`, textContent: conn.db_type }),
      el("span", { className: `env-badge env-badge-${envTag}`, textContent: envTag }),
      conn.readonly_lock ? el("span", { className: "lock-tag", textContent: "RO", title: "只读锁保护" }) : null,
      el("span", { className: "conn-name", textContent: conn.name }),
    ]);

    const actions = el("div", { className: "conn-actions" }, [
      el("button", { type: "button", className: "btn-conn-act", textContent: "源", title: "设为源端" }),
      el("button", { type: "button", className: "btn-conn-act", textContent: "目", title: "设为目标" }),
      el("button", { type: "button", className: "btn-conn-act", textContent: "编辑", title: "编辑连接" }),
    ]);

    const [btnSrc, btnTgt, btnEdit] = actions.querySelectorAll(".btn-conn-act");
    btnSrc.addEventListener("click", (e) => {
      e.stopPropagation();
      document.getElementById("src-conn-select").value = conn.id;
      document.getElementById("src-schema-input").value = conn.schema || "public";
      showToast(`已将「${conn.name}」设为源端连接`, "success");
      updateLaunchSummary();
    });
    btnTgt.addEventListener("click", (e) => {
      e.stopPropagation();
      document.getElementById("tgt-conn-select").value = conn.id;
      document.getElementById("tgt-schema-input").value = conn.schema || "public";
      showToast(`已将「${conn.name}」设为目标端连接`, "success");
      updateLaunchSummary();
    });
    btnEdit.addEventListener("click", (e) => {
      e.stopPropagation();
      openConnectionModal(conn);
    });

    const addr =
      conn.db_type === "SQLITE"
        ? conn.dbname
        : `${conn.host}:${conn.port}/${conn.dbname}`;

    const bottomRow = el("div", { className: "conn-item-bottom" }, [
      el("span", { className: "conn-addr", textContent: addr }),
      state.connections.length > 1
        ? el("button", { type: "button", className: "btn-conn-act", textContent: "删除" })
        : null,
    ]);

    const btnDel = bottomRow.querySelector("button");
    if (btnDel) {
      btnDel.addEventListener("click", async (e) => {
        e.stopPropagation();
        if (!(await askConfirmation("删除连接配置", `确定要删除连接「${conn.name}」吗？`))) return;
        try {
          const res = await apiPost("/api/connections/delete", { id: conn.id });
          state.connections = res.connections || [];
          syncConnectionSelects();
          renderConnections();
          showToast("连接已删除");
        } catch (err) {
          showToast(err.message, "error");
        }
      });
    }

    item.appendChild(el("div", { className: "conn-item-top" }, [nameWrap, actions]));
    item.appendChild(bottomRow);
    item.addEventListener("click", () => {
      document.getElementById("explorer-conn-select").value = conn.id;
      renderConnections();
      loadSchemasAndTablesForExplorer(conn.id, conn.schema || "public");
    });
    listEl.appendChild(item);
  });
}

function syncConnectionSelects() {
  ["explorer-conn-select", "src-conn-select", "tgt-conn-select", "radar-conn-select"].forEach((id) => {
    const sel = document.getElementById(id);
    const prev = sel.value;
    sel.replaceChildren();
    state.connections.forEach((c) => {
      const ro = c.readonly_lock ? " [RO]" : "";
      sel.appendChild(
        el("option", {
          value: c.id,
          textContent: `${c.name} [${c.db_type}/${c.env_tag || "DEV"}${ro}]`,
        })
      );
    });
    if (prev && state.connections.some((c) => c.id === prev)) {
      sel.value = prev;
    } else if (state.connections.length > 0) {
      sel.value =
        id === "tgt-conn-select" && state.connections.length > 1
          ? state.connections[1].id
          : state.connections[0].id;
    }
  });
}

async function loadSchemasAndTablesForExplorer(connId, preferredSchema = "") {
  if (!connId) return;
  const schemaSel = document.getElementById("explorer-schema-select");
  try {
    const testRes = await apiPost("/api/connections/test", { conn_id: connId });
    const schemas = testRes.schemas || ["public"];
    schemaSel.replaceChildren();
    schemas.forEach((s) => schemaSel.appendChild(el("option", { value: s, textContent: s })));
    const target = preferredSchema && schemas.includes(preferredSchema) ? preferredSchema : schemas[0] || "public";
    schemaSel.value = target;
    await loadExplorerTables(connId, target);
  } catch (err) {
    showToast(`读取库表失败: ${err.message}`, "error");
  }
}

async function loadExplorerTables(connId, schema) {
  if (!connId) return;
  try {
    const res = await apiPost("/api/metadata/tables", { conn_id: connId, schema: schema || "public" });
    state.explorerTables = res.tables || [];
    renderExplorerTables();
  } catch (err) {
    showToast(`获取表列表失败: ${err.message}`, "error");
  }
}

function renderExplorerTables() {
  const tbody = document.getElementById("explorer-table-tbody");
  tbody.replaceChildren();
  const kw = document.getElementById("table-search-input").value.trim().toLowerCase();
  const filtered = state.explorerTables.filter((t) =>
    !kw ? true : String(t.table_name || "").toLowerCase().includes(kw)
  );
  if (filtered.length === 0) {
    tbody.appendChild(
      el("tr", {}, [
        el("td", {
          colspan: "4",
          textContent: state.explorerTables.length === 0 ? "点击连接或刷新加载表" : "无匹配表名",
        }),
      ])
    );
    return;
  }

  const expConnId = document.getElementById("explorer-conn-select").value;
  const expSchema = document.getElementById("explorer-schema-select").value || "public";

  filtered.forEach((t) => {
    const tname = String(t.table_name || "");
    const tr = el("tr", {}, [
      el("td", { textContent: tname, title: tname }),
      el("td", { className: "num-col", textContent: Number(t.est_rows || 0).toLocaleString() }),
      el("td", { className: "num-col", textContent: String(t.total_size || "-") }),
      el("td", { className: "action-col" }, [
        el("button", { type: "button", className: "btn-conn-act", textContent: "源" }),
        el("button", { type: "button", className: "btn-conn-act", textContent: "目" }),
      ]),
    ]);
    const [btnSrc, btnTgt] = tr.querySelectorAll(".btn-conn-act");
    const applySource = () => {
      document.getElementById("src-conn-select").value = expConnId;
      document.getElementById("src-schema-input").value = expSchema;
      document.getElementById("src-table-input").value = tname;
      const tgtInput = document.getElementById("tgt-table-input");
      if (!tgtInput.value.trim() || state.jobMode === "DB_SYNC") tgtInput.value = tname;
      updateLaunchSummary();
      loadColumnMapping(true);
    };
    btnSrc.addEventListener("click", (e) => {
      e.stopPropagation();
      applySource();
    });
    btnTgt.addEventListener("click", (e) => {
      e.stopPropagation();
      document.getElementById("tgt-conn-select").value = expConnId;
      document.getElementById("tgt-schema-input").value = expSchema;
      document.getElementById("tgt-table-input").value = tname;
      updateLaunchSummary();
      loadColumnMapping(true);
    });
    tr.addEventListener("click", applySource);
    tbody.appendChild(tr);
  });
}

function openConnectionModal(conn = null) {
  const fb = document.getElementById("conn-test-feedback");
  fb.hidden = true;
  fb.textContent = "";
  document.getElementById("conn-dialog-title").textContent = conn ? `编辑连接：${conn.name}` : "新建数据库连接";
  document.getElementById("conn-form-id").value = conn ? conn.id : "";
  document.getElementById("conn-form-name").value = conn ? conn.name : "";
  document.getElementById("conn-form-type").value = conn ? conn.db_type : "PG";
  document.getElementById("conn-form-env").value = conn ? conn.env_tag || "DEV" : "DEV";
  document.getElementById("conn-form-readonly").checked = conn ? Boolean(conn.readonly_lock) : false;
  document.getElementById("conn-form-host").value = conn ? conn.host : "127.0.0.1";
  document.getElementById("conn-form-port").value = conn ? String(conn.port) : "5432";
  document.getElementById("conn-form-dbname").value = conn ? conn.dbname : "postgres";
  document.getElementById("conn-form-schema").value = conn ? conn.schema || "public" : "public";
  document.getElementById("conn-form-user").value = conn ? conn.user : "postgres";
  document.getElementById("conn-form-pwd").value = "";
  document.getElementById("conn-form-pwd").placeholder =
    conn && conn.has_password ? "已保存密码 (留空不变)" : "输入密码";
  updateSqlitePickerVisibility();
  document.getElementById("conn-dialog").showModal();
}

function updateSqlitePickerVisibility() {
  const btn = document.getElementById("btn-pick-sqlite-file");
  if (!btn) return;
  const dbType = document.getElementById("conn-form-type").value;
  btn.hidden = !(state.desktopMode && dbType === "SQLITE");
}

function collectModalConnectionForm() {
  return {
    id: document.getElementById("conn-form-id").value.trim(),
    name: document.getElementById("conn-form-name").value.trim(),
    db_type: document.getElementById("conn-form-type").value,
    env_tag: document.getElementById("conn-form-env").value,
    readonly_lock: document.getElementById("conn-form-readonly").checked,
    host: document.getElementById("conn-form-host").value.trim(),
    port: Number(document.getElementById("conn-form-port").value || 0),
    dbname: document.getElementById("conn-form-dbname").value.trim(),
    schema: document.getElementById("conn-form-schema").value.trim() || "public",
    user: document.getElementById("conn-form-user").value.trim(),
    password: document.getElementById("conn-form-pwd").value,
  };
}

async function loadColumnMapping(silent = false) {
  const srcConnId = document.getElementById("src-conn-select").value;
  const tgtConnId = document.getElementById("tgt-conn-select").value;
  const srcSchema = document.getElementById("src-schema-input").value.trim() || "public";
  const srcTable = document.getElementById("src-table-input").value.trim();
  const tgtSchema = document.getElementById("tgt-schema-input").value.trim() || "public";
  const tgtTable = document.getElementById("tgt-table-input").value.trim() || srcTable;
  if (!srcTable) {
    if (!silent) showToast("请先选择或输入源表名", "error");
    return;
  }
  try {
    const res = await apiPost("/api/metadata/column_mapping", {
      source: { conn_id: srcConnId, schema: srcSchema },
      target: { conn_id: tgtConnId, schema: tgtSchema },
      source_schema: srcSchema,
      source_table: srcTable,
      target_schema: tgtSchema,
      target_table: tgtTable,
    });
    const m = res.mapping;
    state.mappingRows = m.mapping_rows || [];
    state.ddlPreview = m.ddl_preview || "";
    const datalist = document.getElementById("source-columns-datalist");
    datalist.replaceChildren();
    state.mappingRows.forEach((r) => datalist.appendChild(el("option", { value: r.src_col })));
    if (m.recommended_col) {
      document.getElementById("dist-col-input").value = m.recommended_col;
      document.getElementById("num-col-input").value = m.recommended_col;
      document.getElementById("recommended-key-badge").textContent = `推荐列: ${m.recommended_col}`;
    }
    renderMappingTable(m);
  } catch (err) {
    if (!silent) showToast(`字段映射加载失败: ${err.message}`, "error");
  }
}

function renderMappingTable(meta = null) {
  const tbody = document.getElementById("mapping-tbody");
  tbody.replaceChildren();
  const enabledCount = state.mappingRows.filter((r) => r.enabled).length;
  const summaryEl = document.getElementById("mapping-summary-text");
  if (state.mappingRows.length === 0) {
    summaryEl.textContent = "未加载表字段";
    tbody.appendChild(
      el("tr", {}, [el("td", { colspan: "7", textContent: "在左侧点选源表或点击「加载字段」" })])
    );
    return;
  }
  const existsTxt = meta ? (meta.target_exists ? "目标表已存在" : "目标表将自动创建") : "";
  summaryEl.textContent = `已选 ${enabledCount}/${state.mappingRows.length} 列 ${existsTxt ? "· " + existsTxt : ""}`;

  state.mappingRows.forEach((row, idx) => {
    const chk = el("input", { type: "checkbox", checked: Boolean(row.enabled) });
    chk.addEventListener("change", () => {
      state.mappingRows[idx].enabled = chk.checked;
      renderMappingTable(meta);
    });
    const tgtInput = el("input", {
      type: "text",
      className: "inline-col-input",
      value: row.tgt_col || row.src_col,
    });
    tgtInput.addEventListener("input", () => {
      state.mappingRows[idx].tgt_col = tgtInput.value.trim();
    });
    const tfSel = el("select", { className: "inline-select" });
    TRANSFORM_OPTIONS.forEach(([val, lbl]) => {
      const opt = el("option", { value: val, textContent: lbl });
      if ((row.transform || "NONE") === val) opt.selected = true;
      tfSel.appendChild(opt);
    });
    tfSel.addEventListener("change", () => {
      state.mappingRows[idx].transform = tfSel.value;
    });

    tbody.appendChild(
      el("tr", { className: row.enabled ? "" : "row-disabled" }, [
        el("td", { className: "chk-col" }, [chk]),
        el("td", { textContent: row.src_col }),
        el("td", { textContent: row.src_type }),
        el("td", {}, [tgtInput]),
        el("td", { textContent: row.tgt_type }),
        el("td", {}, [tfSel]),
        el("td", { className: `severity-${row.severity || "LOSSLESS"}`, textContent: row.status }),
      ])
    );
  });
}

function setJobMode(mode) {
  state.jobMode = mode;
  document.querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.mode === mode));
  document.getElementById("flow-source-box").hidden = mode === "LOCAL_RESTORE";
  document.getElementById("flow-target-box").hidden = mode === "LOCAL_BACKUP";
  document.getElementById("flow-local-box").hidden = mode === "DB_SYNC";
  document.getElementById("btn-swap-endpoints").hidden = mode !== "DB_SYNC";
  document.getElementById("sync-pre-action-group").hidden = mode === "LOCAL_BACKUP";
  document.getElementById("flow-local-tag").textContent = mode === "LOCAL_BACKUP" ? "导出目录" : "备份源目录";
  updateLaunchSummary();
}

function setShardMode(mode) {
  state.shardMode = mode;
  document.querySelectorAll("[data-shard]").forEach((b) => b.classList.toggle("active", b.dataset.shard === mode));
  ["HASH_MOD", "NUMERIC", "TIME", "CUSTOM"].forEach((m) => {
    const p = document.getElementById(`shard-panel-${m}`);
    if (p) p.hidden = m !== mode;
  });
}

function collectShardParams() {
  return {
    mode: state.shardMode,
    dist_column: document.getElementById("dist-col-input").value.trim(),
    dist_shards: Number(document.getElementById("dist-shards-input").value || 16),
    dist_include_nulls: document.getElementById("dist-nulls-chk").checked,
    dist_base_filter: document.getElementById("dist-filter-input").value.trim() || "1=1",
    num_column: document.getElementById("num-col-input").value.trim() || "id",
    num_shards: Number(document.getElementById("num-shards-input").value || 16),
    include_nulls: document.getElementById("num-nulls-chk").checked,
    time_column: document.getElementById("time-col-input").value.trim() || "create_time",
    time_granularity: document.getElementById("time-gran-select").value,
    time_start: document.getElementById("time-start-input").value.trim(),
    time_end: document.getElementById("time-end-input").value.trim(),
    custom_where: document.getElementById("custom-where-textarea").value,
    custom_auto_dist_col: document.getElementById("custom-dist-col-input").value.trim(),
    custom_auto_shards: Number(document.getElementById("custom-shards-input").value || 1),
  };
}

function collectTuningParams(explicitProdAck = false) {
  const fmt = document.getElementById("opt-gzip-select").value;
  return {
    target_pre_action: document.getElementById("target-pre-action").value,
    concurrency: Number(document.getElementById("opt-concurrency-input").value || 4),
    copy_chunk_kb: Number(document.getElementById("opt-chunk-select").value || 512),
    wal_lag_threshold_gb: Number(document.getElementById("opt-wal-input").value || 4.0),
    shard_sleep_sec: Number(document.getElementById("opt-sleep-input").value || 0),
    archive_format: fmt,
    gzip_level: fmt === "csv" ? 0 : fmt === "csv_gz_6" ? 6 : 1,
    drop_and_rebuild_indexes: document.getElementById("opt-drop-idx-chk").checked,
    disable_autovacuum: document.getElementById("opt-autovacuum-chk").checked,
    prefer_server_side_sql: document.getElementById("opt-server-sql-chk").checked,
    try_unlogged: document.getElementById("opt-unlogged-chk").checked,
    strip_nul_bytes: document.getElementById("opt-strip-nul-chk").checked,
    explicit_prod_write_ack: explicitProdAck,
  };
}

function updateLaunchSummary() {
  const sSch = document.getElementById("src-schema-input").value.trim() || "public";
  const sTbl = document.getElementById("src-table-input").value.trim() || "(未选表)";
  const tSch = document.getElementById("tgt-schema-input").value.trim() || "public";
  const tTbl = document.getElementById("tgt-table-input").value.trim() || "(未选表)";
  const dir = document.getElementById("local-dir-input").value.trim() || "(未填目录)";
  const elSum = document.getElementById("launch-summary-text");
  if (state.jobMode === "DB_SYNC") elSum.textContent = `跨库同步: ${sSch}.${sTbl} ➔ ${tSch}.${tTbl}`;
  else if (state.jobMode === "LOCAL_BACKUP") elSum.textContent = `导出归档: ${sSch}.${sTbl} ➔ ${dir}`;
  else elSum.textContent = `本地还原: ${dir} ➔ ${tSch}.${tTbl}`;
}

async function launchJob(retryFailedOnly = false, forceNew = false) {
  const srcConnId = document.getElementById("src-conn-select").value;
  const tgtConnId = document.getElementById("tgt-conn-select").value;
  const srcSchema = document.getElementById("src-schema-input").value.trim() || "public";
  const srcTable = document.getElementById("src-table-input").value.trim();
  const tgtSchema = document.getElementById("tgt-schema-input").value.trim() || "public";
  const tgtTable = document.getElementById("tgt-table-input").value.trim();
  const localDir = document.getElementById("local-dir-input").value.trim();
  const preAction = document.getElementById("target-pre-action").value;

  let explicitProdAck = false;
  const tgtConn = state.connections.find((c) => c.id === tgtConnId);
  if (state.jobMode !== "LOCAL_BACKUP" && tgtConn && tgtConn.env_tag === "PROD") {
    if (tgtConn.readonly_lock) {
      showToast(`目标连接「${tgtConn.name}」已启用内核只读锁，禁止写入！`, "error");
      return;
    }
    const ok = await askConfirmation(
      "生产环境写入二次授权 (PROD)",
      `目标连接「${tgtConn.name}」为生产环境 (PROD)，确认允许向 ${tgtSchema}.${tgtTable} 写入数据吗？`
    );
    if (!ok) return;
    explicitProdAck = true;
  }

  if (state.jobMode !== "LOCAL_BACKUP" && !retryFailedOnly && (preAction === "TRUNCATE" || preAction === "DROP_CREATE")) {
    const label = preAction === "TRUNCATE" ? "清空目标表 (TRUNCATE)" : "删除并重建目标表 (DROP & CREATE)";
    if (!(await askConfirmation("高危操作确认", `即将对 ${tgtSchema}.${tgtTable} 执行「${label}」，是否继续？`))) return;
  }

  const columnMappings = state.mappingRows
    .filter((r) => r.enabled && r.src_col && r.tgt_col)
    .map((r) => ({ source_col: r.src_col, target_col: r.tgt_col, transform: r.transform || "NONE" }));

  try {
    await apiPost("/api/jobs/start", {
      job_mode: state.jobMode,
      retry_failed_only: retryFailedOnly,
      force_new: forceNew,
      source: { conn_id: srcConnId, schema: srcSchema },
      target: { conn_id: tgtConnId, schema: tgtSchema },
      source_schema: srcSchema,
      source_table: srcTable,
      target_schema: tgtSchema,
      target_table: tgtTable,
      local_dir: localDir,
      shard_params: collectShardParams(),
      tuning_params: collectTuningParams(explicitProdAck),
      column_mappings: columnMappings,
    });
    switchWorkspaceTab("tab-monitor");
    showToast("任务已启动", "success");
  } catch (err) {
    showToast(err.message, "error");
  }
}

function renderTelemetrySnapshot(snap) {
  if (!snap) return;
  const isRunning = Boolean(snap.is_running);
  const comp = Number(snap.completed || 0);
  const tot = Number(snap.total || 0);
  const rows = Number(snap.rows_total || 0);
  const est = Number(snap.est_total_rows || 0);
  const bytes = Number(snap.bytes_total || 0);
  const elap = Math.max(0.001, Number(snap.elapsed_sec || 0.001));
  const pct = Number(snap.pct || 0);
  const mb = bytes / (1024 * 1024);
  const mbRate = isRunning || tot > 0 ? mb / elap : 0;
  const rowRate = isRunning || tot > 0 ? Math.round(rows / elap) : 0;

  document.getElementById("global-status-dot").dataset.state = isRunning ? "running" : "idle";
  document.getElementById("global-phase-text").textContent = snap.status_text || "就绪";
  document.getElementById("global-shards-text").textContent = `${comp}/${tot} (${pct.toFixed(1)}%)`;
  document.getElementById("global-rows-text").textContent = `${rows.toLocaleString()} 行`;
  document.getElementById("global-speed-text").textContent = `${mbRate.toFixed(2)} MB/s`;
  document.getElementById("topbar-stop-group").hidden = !isRunning;

  const active = snap.active_shards || [];
  const badge = document.getElementById("monitor-active-badge");
  badge.hidden = !isRunning;
  badge.textContent = String(active.length);

  document.getElementById("mon-status-val").textContent = snap.status_text || "就绪";
  document.getElementById("mon-shards-val").textContent = `${comp} / ${tot} (${pct.toFixed(1)}%)`;
  document.getElementById("mon-rows-val").textContent = rows.toLocaleString() + (est > 0 ? ` / ~${est.toLocaleString()}` : "");
  document.getElementById("mon-mb-val").textContent = `${mb.toFixed(2)} MB`;
  document.getElementById("mon-speed-val").textContent = `${mbRate.toFixed(2)} MB/s (${rowRate.toLocaleString()} 行/s)`;
  document.getElementById("mon-progress-bar").value = pct;
  if (snap.transfer_tier) document.getElementById("mon-tier-badge").textContent = snap.transfer_tier;

  renderActiveShardsTable(active);
  if (state.wasRunning && !isRunning && snap.last_summary) showToast(snap.last_summary, "success");
  state.wasRunning = isRunning;
}

function renderActiveShardsTable(list) {
  document.getElementById("active-shards-count").textContent = `${list.length} 个活跃任务`;
  const tbody = document.getElementById("active-shards-tbody");
  tbody.replaceChildren();
  if (list.length === 0) {
    tbody.appendChild(el("tr", {}, [el("td", { colspan: "5", textContent: "当前无活跃传输分片" })]));
    return;
  }
  list.forEach((a) => {
    const mb = Number(a.bytes || 0) / (1024 * 1024);
    const spd = mb / Math.max(0.01, Number(a.elapsed || 0.01));
    tbody.appendChild(
      el("tr", {}, [
        el("td", { textContent: `#${a.shard_id}` }),
        el("td", { className: "num-col", textContent: Number(a.rows || 0).toLocaleString() }),
        el("td", { className: "num-col", textContent: `${mb.toFixed(2)} MB` }),
        el("td", { className: "num-col", textContent: `${spd.toFixed(2)} MB/s` }),
        el("td", { textContent: String(a.where_clause || "") }),
      ])
    );
  });
}

function renderAllShardsTable() {
  const tbody = document.getElementById("all-shards-tbody");
  tbody.replaceChildren();
  const filtered = state.allShards.filter((s) => state.shardFilter === "ALL" || s.status === state.shardFilter);
  if (filtered.length === 0) {
    tbody.appendChild(el("tr", {}, [el("td", { colspan: "6", textContent: "暂无分片记录" })]));
    return;
  }
  filtered.forEach((s) => {
    const st = String(s.status || "PENDING");
    const rows = Number(s.rows_transferred || 0);
    const mb = Number(s.bytes_transferred || 0) / (1024 * 1024);
    const dur = Number(s.duration_sec || 0);
    const err = s.error_msg ? `[错误: ${s.error_msg}] ` : "";
    tbody.appendChild(
      el("tr", {}, [
        el("td", { textContent: `#${s.shard_id}` }),
        el("td", {}, [el("span", { className: `status-pill status-${st}`, textContent: st })]),
        el("td", { className: "num-col", textContent: rows > 0 ? rows.toLocaleString() : "-" }),
        el("td", { className: "num-col", textContent: mb > 0 ? `${mb.toFixed(2)} MB` : "-" }),
        el("td", { className: "num-col", textContent: dur > 0 ? `${dur.toFixed(1)}s` : "-" }),
        el("td", { textContent: `${err}${s.where_clause || ""}` }),
      ])
    );
  });
}

function appendLogs(newLogs) {
  if (!newLogs || newLogs.length === 0) return;
  for (const item of newLogs) state.allLogs.push(item);
  if (state.allLogs.length > 1500) state.allLogs.splice(0, state.allLogs.length - 1500);
  renderLogConsole();
}

function renderLogConsole() {
  const box = document.getElementById("log-console-box");
  const kw = document.getElementById("log-filter-input").value.trim().toLowerCase();
  box.replaceChildren();
  const lines = kw ? state.allLogs.filter((l) => String(l.text || "").toLowerCase().includes(kw)) : state.allLogs;
  const frag = document.createDocumentFragment();
  lines.forEach((l) => frag.appendChild(el("div", { className: `log-line log-line-${l.level || "info"}`, textContent: l.text })));
  box.appendChild(frag);
  box.scrollTop = box.scrollHeight;
}

async function runReconciliation() {
  const srcConnId = document.getElementById("src-conn-select").value;
  const tgtConnId = document.getElementById("tgt-conn-select").value;
  const srcSchema = document.getElementById("src-schema-input").value.trim() || "public";
  const srcTable = document.getElementById("src-table-input").value.trim();
  const tgtSchema = document.getElementById("tgt-schema-input").value.trim() || "public";
  const tgtTable = document.getElementById("tgt-table-input").value.trim() || srcTable;
  if (!srcTable) return showToast("请先选择源表和目标表", "error");
  const sumCols = document
    .getElementById("recon-sum-cols-input")
    .value.split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  try {
    const res = await apiPost("/api/reconcile", {
      source: { conn_id: srcConnId, schema: srcSchema },
      target: { conn_id: tgtConnId, schema: tgtSchema },
      source_schema: srcSchema,
      source_table: srcTable,
      target_schema: tgtSchema,
      target_table: tgtTable,
      where_filter: document.getElementById("recon-where-input").value.trim() || "1=1",
      sum_columns: sumCols,
    });
    const rep = res.report;
    document.getElementById("recon-summary-text").textContent = `${rep.source_table} ⇄ ${rep.target_table} · ${
      rep.all_matched ? "全部一致" : "存在差异"
    } (${rep.duration_ms}ms)`;
    const tbody = document.getElementById("recon-tbody");
    tbody.replaceChildren();
    (rep.metrics || []).forEach((m) => {
      tbody.appendChild(
        el("tr", {}, [
          el("td", { textContent: m.metric_name }),
          el("td", { className: "num-col", textContent: m.source_value }),
          el("td", { className: "num-col", textContent: m.target_value }),
          el("td", { className: "num-col", textContent: m.diff_value }),
          el("td", {}, [
            el("span", {
              className: `status-pill ${m.matched ? "status-SUCCESS" : "status-FAILED"}`,
              textContent: m.matched ? "一致" : "差异",
            }),
          ]),
        ])
      );
    });
  } catch (err) {
    showToast(`轧差失败: ${err.message}`, "error");
  }
}

async function runSchemaDiff() {
  const srcConnId = document.getElementById("src-conn-select").value;
  const tgtConnId = document.getElementById("tgt-conn-select").value;
  const srcSchema = document.getElementById("src-schema-input").value.trim() || "public";
  const srcTable = document.getElementById("src-table-input").value.trim();
  const tgtSchema = document.getElementById("tgt-schema-input").value.trim() || "public";
  const tgtTable = document.getElementById("tgt-table-input").value.trim() || srcTable;
  if (!srcTable) return showToast("请先选择源表和目标表", "error");
  try {
    const res = await apiPost("/api/metadata/schema_diff", {
      source: { conn_id: srcConnId, schema: srcSchema },
      target: { conn_id: tgtConnId, schema: tgtSchema },
      source_schema: srcSchema,
      source_table: srcTable,
      target_schema: tgtSchema,
      target_table: tgtTable,
    });
    const rep = res.report;
    state.alterPreview = rep.alter_script || "-- 源表与目标表结构一致，无需 ALTER";
    const tbody = document.getElementById("diff-tbody");
    tbody.replaceChildren();
    (rep.items || []).forEach((it) => {
      tbody.appendChild(
        el("tr", {}, [
          el("td", { textContent: it.column_name }),
          el("td", { textContent: it.diff_kind }),
          el("td", { textContent: it.source_type || "-" }),
          el("td", { textContent: it.target_type || "-" }),
        ])
      );
    });
    showToast("表结构比对完成", "success");
  } catch (err) {
    showToast(`结构比对失败: ${err.message}`, "error");
  }
}

async function refreshAuditLogs() {
  try {
    const res = await apiGet("/api/audit_logs?limit=100");
    const tbody = document.getElementById("audit-tbody");
    tbody.replaceChildren();
    const list = res.audit_logs || [];
    if (list.length === 0) {
      tbody.appendChild(el("tr", {}, [el("td", { colspan: "9", textContent: "暂无审计记录" })]));
      return;
    }
    list.forEach((a) => {
      tbody.appendChild(
        el("tr", {}, [
          el("td", { textContent: a.timestamp }),
          el("td", {}, [el("span", { className: `env-badge env-badge-${a.env_tag}`, textContent: a.env_tag })]),
          el("td", { textContent: a.db_kind }),
          el("td", { textContent: a.conn_name }),
          el("td", { textContent: a.action_type }),
          el("td", { textContent: a.target_object }),
          el("td", { textContent: a.status }),
          el("td", { className: "num-col", textContent: String(a.duration_ms || 0) }),
          el("td", { textContent: a.error_msg || a.detail_json || "-" }),
        ])
      );
    });
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function refreshServerRadar() {
  const connId = document.getElementById("radar-conn-select").value;
  if (!connId) return;
  try {
    const res = await apiPost("/api/radar/query", {
      connection: { conn_id: connId },
      include_all: document.getElementById("radar-all-sql-chk").checked,
    });
    state.radarRows = res.rows || [];
    state.selectedRadarIndex = -1;
    const walMb = Number(res.wal_lag_bytes || 0) / (1024 * 1024);
    document.getElementById("radar-wal-summary").textContent = `WAL 复制延迟: ${walMb.toFixed(2)} MB`;
    document.getElementById("radar-session-count").textContent = `${state.radarRows.length} 个活跃会话`;
    const tbody = document.getElementById("radar-tbody");
    tbody.replaceChildren();
    if (state.radarRows.length === 0) {
      tbody.appendChild(el("tr", {}, [el("td", { colspan: "9", textContent: "当前无匹配活跃会话" })]));
      return;
    }
    state.radarRows.forEach((r, idx) => {
      const tr = el("tr", {}, [
        el("td", { textContent: String(r.pid || "") }),
        el("td", { textContent: String(r.username || "") }),
        el("td", { textContent: String(r.app_name || "") }),
        el("td", { textContent: String(r.copy_cmd || "SQL") }),
        el("td", { className: "num-col", textContent: r.server_rows > 0 ? Number(r.server_rows).toLocaleString() : "-" }),
        el("td", { className: "num-col", textContent: r.server_bytes > 0 ? `${(r.server_bytes / 1048576).toFixed(2)} MB` : "-" }),
        el("td", { className: "num-col", textContent: `${r.elapsed_sec || 0}s` }),
        el("td", { textContent: String(r.wait_info || "") }),
        el("td", { textContent: String(r.full_query || "").slice(0, 120) }),
      ]);
      tr.addEventListener("click", () => {
        state.selectedRadarIndex = idx;
        document.getElementById("radar-sql-detail").textContent = `-- PID: ${r.pid} | ${r.username} | ${r.wait_info}\n${r.full_query}`;
      });
      tbody.appendChild(tr);
    });
  } catch (err) {
    showToast(`刷新失败: ${err.message}`, "error");
  }
}

async function cancelOrKillRadarPid(terminate = false) {
  if (state.selectedRadarIndex < 0 || state.selectedRadarIndex >= state.radarRows.length) {
    return showToast("请先点击选中一行会话", "error");
  }
  const pid = Number(state.radarRows[state.selectedRadarIndex].pid || 0);
  if (!(await askConfirmation("确认干预服务端进程", `确定对 PID=${pid} 执行 ${terminate ? "终止会话" : "中断查询"} 吗？`))) return;
  try {
    await apiPost("/api/radar/cancel_pid", {
      connection: { conn_id: document.getElementById("radar-conn-select").value },
      pid,
      terminate,
    });
    showToast(`已对 PID=${pid} 发送指令`, "success");
    await refreshServerRadar();
  } catch (err) {
    showToast(err.message, "error");
  }
}

function switchWorkspaceTab(tabId) {
  document.querySelectorAll(".tab-btn").forEach((b) => b.classList.toggle("active", b.dataset.tab === tabId));
  document.querySelectorAll(".tab-panel").forEach((p) => {
    const active = p.id === tabId;
    p.classList.toggle("active", active);
    p.hidden = !active;
  });
  if (tabId === "tab-audit") refreshAuditLogs();
}

function bindEvents() {
  setupDialogLightDismissFallbacks();
  document.querySelectorAll(".tab-btn").forEach((b) => b.addEventListener("click", () => switchWorkspaceTab(b.dataset.tab)));
  document.querySelectorAll(".seg-btn").forEach((b) => b.addEventListener("click", () => setJobMode(b.dataset.mode)));
  document.querySelectorAll("[data-shard]").forEach((b) => b.addEventListener("click", () => setShardMode(b.dataset.shard)));
  document.querySelectorAll("[data-shard-filter]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.shardFilter = btn.dataset.shardFilter;
      document.querySelectorAll("[data-shard-filter]").forEach((b) => b.classList.toggle("active", b === btn));
      renderAllShardsTable();
    });
  });

  document.getElementById("explorer-conn-select").addEventListener("change", (e) => {
    const c = state.connections.find((x) => x.id === e.target.value);
    renderConnections();
    loadSchemasAndTablesForExplorer(e.target.value, c ? c.schema : "public");
  });
  document.getElementById("explorer-schema-select").addEventListener("change", (e) => {
    loadExplorerTables(document.getElementById("explorer-conn-select").value, e.target.value);
  });
  document.getElementById("btn-refresh-tables").addEventListener("click", () => {
    loadSchemasAndTablesForExplorer(
      document.getElementById("explorer-conn-select").value,
      document.getElementById("explorer-schema-select").value
    );
  });
  document.getElementById("table-search-input").addEventListener("input", renderExplorerTables);

  document.getElementById("btn-swap-endpoints").addEventListener("click", () => {
    const sc = document.getElementById("src-conn-select");
    const tc = document.getElementById("tgt-conn-select");
    const ss = document.getElementById("src-schema-input");
    const ts = document.getElementById("tgt-schema-input");
    const st = document.getElementById("src-table-input");
    const tt = document.getElementById("tgt-table-input");
    [sc.value, tc.value] = [tc.value, sc.value];
    [ss.value, ts.value] = [ts.value, ss.value];
    [st.value, tt.value] = [tt.value, st.value];
    updateLaunchSummary();
    showToast("已互换源端与目标端");
  });

  ["src-schema-input", "src-table-input", "tgt-schema-input", "tgt-table-input", "local-dir-input"].forEach((id) =>
    document.getElementById(id).addEventListener("input", updateLaunchSummary)
  );

  document.getElementById("btn-load-mapping").addEventListener("click", () => loadColumnMapping(false));
  document.getElementById("btn-map-select-all").addEventListener("click", () => {
    state.mappingRows.forEach((r) => (r.enabled = true));
    renderMappingTable();
  });
  document.getElementById("btn-map-select-matched").addEventListener("click", () => {
    state.mappingRows.forEach((r) => (r.enabled = !String(r.status || "").includes("无此列")));
    renderMappingTable();
  });
  document.getElementById("btn-preview-ddl").addEventListener("click", () => {
    if (!state.ddlPreview) return showToast("请先加载字段映射", "error");
    openPreviewDialog("目标表自动建表 DDL 预览", state.ddlPreview);
  });
  document.getElementById("btn-preview-shards").addEventListener("click", async () => {
    const srcConnId = document.getElementById("src-conn-select").value;
    const srcSchema = document.getElementById("src-schema-input").value.trim() || "public";
    const srcTable = document.getElementById("src-table-input").value.trim() || "example_table";
    try {
      const res = await apiPost("/api/sharding/preview", {
        source: { conn_id: srcConnId, schema: srcSchema },
        source_schema: srcSchema,
        source_table: srcTable,
        shard_params: collectShardParams(),
      });
      const lines = (res.clauses || []).map((c, i) => `-- 分片 #${String(i + 1).padStart(4, "0")}\nWHERE ${c};`);
      openPreviewDialog(`分片 SQL 预览 (共 ${res.count} 片)`, lines.join("\n\n"));
    } catch (err) {
      showToast(err.message, "error");
    }
  });

  document.getElementById("btn-probe-pair").addEventListener("click", async () => {
    try {
      const res = await apiPost("/api/connections/probe_pair", {
        source: { conn_id: document.getElementById("src-conn-select").value },
        target: { conn_id: document.getElementById("tgt-conn-select").value },
        prefer_server_side_sql: document.getElementById("opt-server-sql-chk").checked,
      });
      const rec = res.recommendation || {};
      if (rec.recommended_concurrency) document.getElementById("opt-concurrency-input").value = String(rec.recommended_concurrency);
      if (rec.recommended_shards) {
        document.getElementById("dist-shards-input").value = String(rec.recommended_shards);
        document.getElementById("num-shards-input").value = String(rec.recommended_shards);
      }
      showToast(`推荐配置: 并发 ${rec.recommended_concurrency} / 分片 ${rec.recommended_shards}`, "success");
    } catch (err) {
      showToast(err.message, "error");
    }
  });

  document.getElementById("btn-restore-indexes").addEventListener("click", async () => {
    const tgtConnId = document.getElementById("tgt-conn-select").value;
    const tgtSchema = document.getElementById("tgt-schema-input").value.trim() || "public";
    const tgtTable = document.getElementById("tgt-table-input").value.trim();
    if (!tgtTable) return showToast("请先指定目标表名", "error");
    if (!(await askConfirmation("恢复备份索引", `确定恢复 ${tgtSchema}.${tgtTable} 的主键与索引吗？`))) return;
    try {
      const res = await apiPost("/api/jobs/restore_indexes", {
        target: { conn_id: tgtConnId, schema: tgtSchema },
        target_schema: tgtSchema,
        target_table: tgtTable,
      });
      switchWorkspaceTab("tab-monitor");
      showToast(res.message || "已启动索引恢复", "success");
    } catch (err) {
      showToast(err.message, "error");
    }
  });

  document.getElementById("btn-start-job").addEventListener("click", () => launchJob(false, false));
  document.getElementById("btn-start-resume").addEventListener("click", () => launchJob(true, false));
  document.getElementById("btn-start-force-new").addEventListener("click", () => launchJob(false, true));
  document.getElementById("btn-mon-resume").addEventListener("click", () => launchJob(true, false));

  const stop = async (mode) => {
    try {
      await apiPost("/api/jobs/stop", { mode });
      showToast(mode === "FORCE" ? "已发送强行中止信号" : "已发送安全暂停信号");
    } catch (err) {
      showToast(err.message, "error");
    }
  };
  document.getElementById("btn-top-safe-stop").addEventListener("click", () => stop("SAFE"));
  document.getElementById("btn-top-force-stop").addEventListener("click", () => stop("FORCE"));
  document.getElementById("btn-mon-safe-stop").addEventListener("click", () => stop("SAFE"));
  document.getElementById("btn-mon-force-stop").addEventListener("click", () => stop("FORCE"));

  document.getElementById("btn-clear-logs").addEventListener("click", async () => {
    await apiPost("/api/jobs/clear_logs");
    state.allLogs = [];
    renderLogConsole();
  });
  document.getElementById("log-filter-input").addEventListener("input", renderLogConsole);

  document.getElementById("btn-run-recon").addEventListener("click", runReconciliation);
  document.getElementById("btn-run-schema-diff").addEventListener("click", runSchemaDiff);
  document.getElementById("btn-preview-alter").addEventListener("click", () => {
    openPreviewDialog("Schema Diff ALTER 脚本", state.alterPreview || "-- 尚未执行结构比对");
  });
  document.getElementById("btn-refresh-audit").addEventListener("click", refreshAuditLogs);

  document.getElementById("btn-radar-refresh").addEventListener("click", refreshServerRadar);
  document.getElementById("radar-conn-select").addEventListener("change", refreshServerRadar);
  document.getElementById("radar-all-sql-chk").addEventListener("change", refreshServerRadar);
  document.getElementById("btn-radar-cancel").addEventListener("click", () => cancelOrKillRadarPid(false));
  document.getElementById("btn-radar-kill").addEventListener("click", () => cancelOrKillRadarPid(true));

  const connDialog = document.getElementById("conn-dialog");
  document.getElementById("btn-new-conn").addEventListener("click", () => openConnectionModal(null));
  document.getElementById("btn-close-conn-dialog").addEventListener("click", () => connDialog.close());
  document.getElementById("btn-cancel-conn-dialog").addEventListener("click", () => connDialog.close());

  document.getElementById("conn-form-type").addEventListener("change", (e) => {
    const found = state.dialects.find((d) => d.db_kind === e.target.value);
    if (found) document.getElementById("conn-form-port").value = String(found.default_port);
    updateSqlitePickerVisibility();
  });

  const btnPickLocalDir = document.getElementById("btn-pick-local-dir");
  if (btnPickLocalDir) {
    btnPickLocalDir.addEventListener("click", async () => {
      try {
        const current = document.getElementById("local-dir-input").value.trim();
        const res = await apiPost("/api/system/pick_directory", { initial_dir: current });
        if (res.path) {
          document.getElementById("local-dir-input").value = res.path;
          updateLaunchSummary();
          showToast("已选择归档目录", "success");
        }
      } catch (err) {
        showToast(`选择目录失败: ${err.message}`, "error");
      }
    });
  }

  const btnOpenLocalDir = document.getElementById("btn-open-local-dir");
  if (btnOpenLocalDir) {
    btnOpenLocalDir.addEventListener("click", async () => {
      const current = document.getElementById("local-dir-input").value.trim();
      if (!current) {
        showToast("请先指定本地归档目录", "error");
        return;
      }
      try {
        await apiPost("/api/system/open_path", { path: current });
      } catch (err) {
        showToast(`打开目录失败: ${err.message}`, "error");
      }
    });
  }

  const btnPickSqlite = document.getElementById("btn-pick-sqlite-file");
  if (btnPickSqlite) {
    btnPickSqlite.addEventListener("click", async () => {
      try {
        const current = document.getElementById("conn-form-dbname").value.trim();
        const res = await apiPost("/api/system/pick_sqlite_file", { initial_dir: current });
        if (res.path) {
          document.getElementById("conn-form-dbname").value = res.path;
          showToast("已选择 SQLite 文件", "success");
        }
      } catch (err) {
        showToast(`选择文件失败: ${err.message}`, "error");
      }
    });
  }
  document.getElementById("conn-form-env").addEventListener("change", (e) => {
    if (e.target.value === "PROD") document.getElementById("conn-form-readonly").checked = true;
  });

  document.getElementById("btn-test-conn-modal").addEventListener("click", async () => {
    const fb = document.getElementById("conn-test-feedback");
    fb.hidden = false;
    fb.className = "conn-test-feedback";
    fb.textContent = "正在连接测试...";
    try {
      const res = await apiPost("/api/connections/test", collectModalConnectionForm());
      const cap = res.capacity || {};
      fb.className = "conn-test-feedback ok";
      fb.textContent = `连接成功 (${res.detected_type}) · 空闲连接 ${cap.free_connections || "-"}/${cap.max_connections || "-"} · ${(res.schemas || []).length} 个 Schema`;
    } catch (err) {
      fb.className = "conn-test-feedback err";
      fb.textContent = `连接失败: ${err.message}`;
    }
  });

  document.getElementById("conn-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const res = await apiPost("/api/connections/save", collectModalConnectionForm());
      state.connections = res.connections || [];
      syncConnectionSelects();
      renderConnections();
      connDialog.close();
      showToast("数据库连接已保存", "success");
    } catch (err) {
      showToast(err.message, "error");
    }
  });

  const prevDialog = document.getElementById("preview-dialog");
  document.getElementById("btn-close-preview-dialog").addEventListener("click", () => prevDialog.close());
  document.getElementById("btn-ok-preview-dialog").addEventListener("click", () => prevDialog.close());
  document.getElementById("btn-copy-preview").addEventListener("click", async () => {
    const txt = document.getElementById("preview-dialog-code").textContent;
    if (navigator.clipboard && txt) {
      await navigator.clipboard.writeText(txt);
      showToast("已复制到剪贴板", "success");
    }
  });
}

async function pollTelemetry() {
  try {
    const res = await apiGet(`/api/telemetry?since_log=${state.logSeq}&shards_version=${state.shardsVersion}`);
    state.logSeq = Number(res.log_seq || state.logSeq);
    if (res.logs && res.logs.length > 0) appendLogs(res.logs);
    if (res.shards) {
      state.allShards = res.shards;
      state.shardsVersion = Number(res.shards_version || state.shardsVersion);
      renderAllShardsTable();
    }
    renderTelemetrySnapshot(res.telemetry);
  } catch (_err) {
    // ignore transient hiccup
  } finally {
    setTimeout(pollTelemetry, 900);
  }
}

async function bootstrapApp() {
  bindEvents();
  try {
    const data = await apiGet("/api/bootstrap");
    state.csrfToken = data.csrf_token || "";
    state.desktopMode = Boolean(data.desktop_mode);
    state.dialects = data.dialects || [];
    if (state.desktopMode) {
      const badge = document.getElementById("desktop-mode-badge");
      if (badge) badge.hidden = false;
      const pickBtn = document.getElementById("btn-pick-local-dir");
      if (pickBtn) pickBtn.hidden = false;
      const openBtn = document.getElementById("btn-open-local-dir");
      if (openBtn) openBtn.hidden = false;
    }
    state.connections = data.connections || [];
    state.logSeq = Number(data.log_seq || 0);
    state.shardsVersion = Number(data.shards_version || 0);
    state.allShards = data.shards || [];

    populateDialectSelect();
    syncConnectionSelects();
    renderConnections();
    document.getElementById("local-dir-input").value = data.default_backup_dir || "";
    appendLogs(data.logs || []);
    renderAllShardsTable();
    renderTelemetrySnapshot(data.telemetry);
    renderMappingTable();
    renderExplorerTables();
    updateLaunchSummary();
    pollTelemetry();
    setInterval(() => {
      const chk = document.getElementById("radar-auto-chk");
      const panel = document.getElementById("tab-radar");
      if (chk && chk.checked && panel && !panel.hidden) refreshServerRadar();
    }, 3000);
  } catch (err) {
    showToast(`初始化失败: ${err.message}`, "error");
  }
}

document.addEventListener("DOMContentLoaded", bootstrapApp);
