import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, "..");

const [htmlSource, cssSource, jsSource] = await Promise.all([
  fs.readFile(path.join(ROOT, "public", "index.html"), "utf8"),
  fs.readFile(path.join(ROOT, "public", "styles.css"), "utf8"),
  fs.readFile(path.join(ROOT, "public", "app.js"), "utf8"),
]);

// Import the real frontend module with document unset so auto-init does not fire.
const app = await import("../public/app.js");

class MockClassList {
  constructor(initial = []) {
    this._set = new Set(initial);
  }
  add(...names) {
    for (const n of names) if (n) this._set.add(n);
  }
  remove(...names) {
    for (const n of names) this._set.delete(n);
  }
  toggle(name, force) {
    if (force === undefined) {
      if (this._set.has(name)) {
        this._set.delete(name);
        return false;
      }
      this._set.add(name);
      return true;
    }
    if (force) {
      this._set.add(name);
      return true;
    }
    this._set.delete(name);
    return false;
  }
  contains(name) {
    return this._set.has(name);
  }
}

class MockElement {
  constructor(tagName, { id = "", classes = [], attrs = {} } = {}) {
    this.tagName = tagName.toUpperCase();
    this.id = id;
    this.classList = new MockClassList(classes);
    this.attributes = new Map(Object.entries(attrs));
    this.dataset = {};
    this.children = [];
    this.parentNode = null;
    this.style = {};
    this.textContent = "";
    this.innerHTML = "";
    this.value = "";
    this.checked = false;
    this.disabled = false;
    this.open = false;
    this._listeners = new Map();
    this.replaceChildrenCalls = 0;
  }

  get className() {
    return [...this.classList._set].join(" ");
  }
  set className(val) {
    this.classList = new MockClassList(String(val || "").split(/\s+/).filter(Boolean));
  }

  get childElementCount() {
    return this.children.length;
  }

  get nextElementSibling() {
    if (!this.parentNode) return null;
    const idx = this.parentNode.children.indexOf(this);
    return idx >= 0 ? this.parentNode.children[idx + 1] || null : null;
  }

  appendChild(child) {
    if (child.parentNode) child.remove();
    child.parentNode = this;
    this.children.push(child);
    return child;
  }

  append(...nodes) {
    for (const node of nodes) this.appendChild(node);
  }

  replaceChildren(...nodes) {
    this.replaceChildrenCalls += 1;
    for (const child of this.children) child.parentNode = null;
    this.children = [];
    this.append(...nodes);
  }

  remove() {
    if (!this.parentNode) return;
    const idx = this.parentNode.children.indexOf(this);
    if (idx >= 0) this.parentNode.children.splice(idx, 1);
    this.parentNode = null;
  }

  setAttribute(name, value) {
    this.attributes.set(name, String(value));
  }

  getAttribute(name) {
    return this.attributes.has(name) ? this.attributes.get(name) : null;
  }

  removeAttribute(name) {
    this.attributes.delete(name);
  }

  addEventListener(type, fn) {
    if (!this._listeners.has(type)) this._listeners.set(type, []);
    this._listeners.get(type).push(fn);
  }

  click() {
    for (const fn of this._listeners.get("click") || []) fn({ target: this });
  }

  focus() {}

  contains(target) {
    let cur = target;
    while (cur) {
      if (cur === this) return true;
      cur = cur.parentNode;
    }
    return false;
  }

  closest(selector) {
    let cur = this;
    while (cur) {
      if (cur._matchesSimple(selector)) return cur;
      cur = cur.parentNode;
    }
    return null;
  }

  querySelector(selector) {
    for (const child of this.children) {
      if (child._matchesSimple(selector)) return child;
      const nested = child.querySelector(selector);
      if (nested) return nested;
    }
    return null;
  }

  _matchesSimple(selector) {
    if (selector.startsWith(".")) return this.classList.contains(selector.slice(1));
    if (selector === '[role="status"]') return this.getAttribute("role") === "status";
    return this.tagName.toLowerCase() === selector.toLowerCase();
  }
}

function createHarness({ supportsPopover = true } = {}) {
  const byId = new Map();
  const topLayer = [];
  const popoverCalls = [];
  const dialogs = [];
  const workspacePages = [];

  const register = (el) => {
    if (el.id) byId.set(el.id, el);
    return el;
  };

  const makeEl = (tag, opts = {}) => register(new MockElement(tag, opts));
  const body = makeEl("body");

  const mainWorkspace = makeEl("main", { id: "mainWorkspace", classes: ["main-workspace"] });
  body.append(mainWorkspace);

  const activeJobBanner = makeEl("div", {
    id: "activeJobBanner",
    classes: ["card", "active-job-banner", "hidden"],
    attrs: { role: "region" },
  });
  const progressWrap = makeEl("div", { id: "progressWrap", classes: ["progress-wrap", "hidden"] });
  const progressFill = makeEl("div", { id: "progressFill", classes: ["progress-fill"] });
  const progressText = makeEl("span", { id: "progressText", classes: ["progress-text"], attrs: { role: "status" } });
  progressWrap.append(progressFill, progressText);
  const btnViewRunningLog = makeEl("button", { id: "btnViewRunningLog", classes: ["mini-btn", "hidden"] });
  const btnCancelJob = makeEl("button", { id: "btnCancelJob", classes: ["mini-btn", "mini-btn-danger", "hidden"] });
  activeJobBanner.append(progressWrap, btnViewRunningLog, btnCancelJob);
  mainWorkspace.append(activeJobBanner);

  const tabs = [
    ["Log", "公众号采集", false],
    ["Subs", "公众号订阅", true],
    ["Push", "群聊推送与日报", true],
    ["Archive", "文章归档", true],
  ];
  for (const [name, title, startHidden] of tabs) {
    makeEl("button", { id: `tab${name}`, classes: startHidden ? ["nav-item"] : ["nav-item", "active"] });
    const panel = makeEl("section", {
      id: `panel${name}`,
      classes: startHidden ? ["workspace-page", "hidden"] : ["workspace-page"],
    });
    const h1 = makeEl("h1");
    h1.textContent = title;
    panel.append(h1);
    mainWorkspace.append(panel);
    workspacePages.push(panel);
  }

  for (const id of ["btnPrimaryLeft", "btnParseInputs", "btnBatchDownload", "btnCleanLocalDir", "btnSyncAllSubs"]) {
    makeEl("button", { id });
  }

  // Table + empty message containers for subscriptions, push, archive
  const buildTableSection = (tbodyId) => {
    const card = makeEl("div", { classes: ["card", "data-panel"] });
    const wrap = makeEl("div", { classes: ["archive-table-wrap"] });
    const table = makeEl("table");
    const tbody = makeEl("tbody", { id: tbodyId });
    table.append(tbody);
    wrap.append(table);
    const emptyMsg = makeEl("div", { classes: ["empty-message", "hidden"] });
    card.append(wrap, emptyMsg);
    return { wrap, tbody, emptyMsg };
  };
  const subsTable = buildTableSection("subsTableBody");
  const pushTable = buildTableSection("pushTableBody");
  const archiveTable = buildTableSection("archiveTableBody");

  // Extra elements referenced by loadSubscriptionsTable, loadPushConfigTable, loadArchiveTable
  for (const [tag, id] of [
    ["input", "optSubAutoEnabled"],
    ["select", "optSubInterval"],
    ["span", "subCountTab"],
    ["span", "subStatusDot"],
    ["span", "subStatusText"],
    ["span", "subNextRunInfo"],
    ["div", "subHistoryBar"],
    ["input", "optPushRealtime"],
    ["input", "optPushDaily"],
    ["input", "optPushSyncFirst"],
    ["input", "optPushDailyTime"],
    ["select", "optPushHours"],
    ["select", "optPushExcerpt"],
    ["span", "pushCountTab"],
    ["div", "pushHistoryBar"],
    ["select", "filterAccount"],
    ["input", "filterKeyword"],
  ]) {
    makeEl(tag, { id });
  }

  // Dialogs
  for (const dialogId of [
    "pushChannelModal",
    "digestPreviewModal",
    "mpSearchModal",
    "wereadLoginModal",
    "addSubModal",
    "cleanDirModal",
    "previewDrawer",
  ]) {
    const dlg = makeEl("dialog", { id: dialogId });
    body.append(dlg);
    dlg.showModal = () => {
      dlg.open = true;
      const idx = topLayer.indexOf(dlg);
      if (idx >= 0) topLayer.splice(idx, 1);
      topLayer.push(dlg);
    };
    dlg.close = () => {
      const wasOpen = dlg.open;
      dlg.open = false;
      const idx = topLayer.indexOf(dlg);
      if (idx >= 0) topLayer.splice(idx, 1);
      if (wasOpen) {
        for (const fn of dlg._listeners.get("close") || []) fn({ target: dlg });
      }
    };
    dialogs.push(dlg);
  }

  // Toast container
  const toastContainer = makeEl("div", {
    id: "toastContainer",
    classes: ["toast-container"],
    attrs: { role: "status", popover: "manual" },
  });
  body.append(toastContainer);
  if (supportsPopover) {
    toastContainer.matches = (sel) => sel === ":popover-open" && topLayer.includes(toastContainer);
    toastContainer.showPopover = () => {
      popoverCalls.push("show");
      if (topLayer.includes(toastContainer)) {
        throw new Error("InvalidStateError: popover is already open");
      }
      topLayer.push(toastContainer);
    };
    toastContainer.hidePopover = () => {
      popoverCalls.push("hide");
      const idx = topLayer.indexOf(toastContainer);
      if (idx < 0) {
        throw new Error("InvalidStateError: popover is not open");
      }
      topLayer.splice(idx, 1);
    };
  }

  const prevDocument = globalThis.document;
  const prevWindow = globalThis.window;
  const prevFetch = globalThis.fetch;
  const prevSetTimeout = globalThis.setTimeout;
  const timers = [];

  globalThis.document = {
    body,
    title: "",
    activeElement: null,
    getElementById: (id) => byId.get(id) || null,
    createElement: (tag) => new MockElement(tag),
    querySelector: (selector) => {
      if (selector === "dialog[open]") return dialogs.find((d) => d.open) || null;
      if (selector === ".workspace-page:not(.hidden)") {
        return workspacePages.find((p) => !p.classList.contains("hidden")) || null;
      }
      return null;
    },
    querySelectorAll: (selector) => {
      if (selector === "dialog[open]") return dialogs.filter((d) => d.open);
      return [];
    },
  };
  globalThis.window = { scrollTo() {} };
  globalThis.fetch = async (url) => {
    if (url === "/api/subscriptions") {
      return {
        ok: true,
        async json() {
          return { accounts: [], scheduler: { enabled: false, intervalMinutes: 60 }, schedulerState: {}, history: [] };
        },
      };
    }
    return { ok: true, async json() { return { items: [], channels: [], settings: {}, history: [] }; } };
  };
  globalThis.setTimeout = (fn, ms) => {
    const entry = { fn, ms, ran: false };
    timers.push(entry);
    return timers.length;
  };

  // Reset shared module state before each test
  app.state.activeTab = "log";
  app.state.isRunning = false;
  app.state.activeJobId = null;
  app.state.activeEventSource = null;
  app.state.toastPopoverOpen = false;
  app.state.openDialogs = [];

  const isRenderedVisible = (el) => {
    let cur = el;
    while (cur) {
      if (cur.classList?.contains("hidden")) return false;
      cur = cur.parentNode;
    }
    return true;
  };

  const flushAsync = async () => {
    await new Promise((resolve) => prevSetTimeout(resolve, 0));
  };

  const cleanup = () => {
    globalThis.document = prevDocument;
    globalThis.window = prevWindow;
    globalThis.fetch = prevFetch;
    globalThis.setTimeout = prevSetTimeout;
  };

  return {
    body,
    byId,
    topLayer,
    popoverCalls,
    timers,
    toastContainer,
    subsTable,
    pushTable,
    archiveTable,
    isRenderedVisible,
    flushAsync,
    cleanup,
  };
}

test("HTML and JS DOM ID integrity: no duplicate IDs and every referenced ID exists", () => {
  const idMatches = [...htmlSource.matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]);
  const seen = new Set();
  const duplicates = [];
  for (const id of idMatches) {
    if (seen.has(id)) duplicates.push(id);
    seen.add(id);
  }
  assert.deepEqual(duplicates, [], `Duplicate IDs in public/index.html: ${duplicates.join(", ")}`);

  const referenced = new Set();
  for (const m of jsSource.matchAll(/\$\(\s*"([^"]+)"\s*\)/g)) referenced.add(m[1]);
  for (const m of jsSource.matchAll(/openDialog\(\s*"([^"]+)"\s*\)/g)) referenced.add(m[1]);
  for (const name of ["Log", "Subs", "Push", "Archive"]) {
    referenced.add(`tab${name}`);
    referenced.add(`panel${name}`);
  }

  const missing = [...referenced].filter((id) => !seen.has(id));
  assert.deepEqual(missing, [], `IDs referenced in public/app.js missing from public/index.html: ${missing.join(", ")}`);

  // Verify all 7 dialogs are present as <dialog> elements
  const dialogIds = [...htmlSource.matchAll(/<dialog\b[^>]*\bid="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(dialogIds.length, 7, "Expected 7 <dialog> modals/drawers in public/index.html");
});

test("Toast container uses popover='manual' and resets UA popover styles in CSS", () => {
  const toastTagMatch = htmlSource.match(/<div\b[^>]*\bid="toastContainer"[^>]*>/);
  assert.ok(toastTagMatch, "#toastContainer element must exist in public/index.html");
  assert.match(toastTagMatch[0], /\bpopover="manual"/, '#toastContainer must declare popover="manual"');
  assert.match(toastTagMatch[0], /\brole="status"/, '#toastContainer must keep role="status"');

  const cssBlockMatch = cssSource.match(/\.toast-container\s*\{([^}]*)\}/);
  assert.ok(cssBlockMatch, ".toast-container rule must exist in public/styles.css");
  const ruleBody = cssBlockMatch[1];
  for (const prop of ["inset:", "margin:", "padding:", "border:", "background:", "pointer-events: none"]) {
    assert.ok(ruleBody.includes(prop), `.toast-container must explicitly reset "${prop}" for popover rendering`);
  }
  assert.match(
    cssSource,
    /\.toast-container\[popover\]:not\(:popover-open\)\s*\{\s*display:\s*none;\s*\}/,
    "Closed popover toast container must be hidden via :not(:popover-open)"
  );
});

test("Top-layer toast promotion keeps toasts above open modal dialogs and drawers", () => {
  const h = createHarness({ supportsPopover: true });
  try {
    // 1. Open previewDrawer, then trigger copy toast -> mounted inside drawer (non-inert) and ABOVE drawer in top layer
    app.openDialog("previewDrawer");
    const drawer = h.byId.get("previewDrawer");
    assert.equal(h.topLayer.at(-1), drawer);
    assert.equal(h.toastContainer.parentNode, drawer, "#toastContainer must mount inside active modal to stay non-inert");

    app.showToast("已复制干净 Markdown 全文");
    assert.equal(h.toastContainer.childElementCount, 1);
    assert.equal(h.topLayer.at(-1), h.toastContainer, "#toastContainer must sit above #previewDrawer");
    assert.ok(
      h.topLayer.indexOf(h.toastContainer) > h.topLayer.indexOf(drawer),
      "#toastContainer must be higher than #previewDrawer in top layer"
    );

    // 2. While toast is visible, open another modal -> reparents & re-promotes toast container above new modal
    app.openDialog("pushChannelModal");
    const pushModal = h.byId.get("pushChannelModal");
    assert.equal(h.toastContainer.parentNode, pushModal);
    assert.equal(h.topLayer.at(-1), h.toastContainer, "openDialog must re-promote active toast container above new modal");
    assert.ok(h.topLayer.indexOf(h.toastContainer) > h.topLayer.indexOf(pushModal));

    // 3. If a dialog is placed on top directly, next showToast hides+shows popover to re-promote it
    pushModal.showModal();
    assert.equal(h.topLayer.at(-1), pushModal);
    const beforeCalls = h.popoverCalls.length;
    app.showToast("测试失败：请检查配置");
    assert.deepEqual(h.popoverCalls.slice(beforeCalls), ["hide", "show"]);
    assert.equal(h.topLayer.at(-1), h.toastContainer);
    assert.equal(h.toastContainer.childElementCount, 2);

    // 4. Closing top modal restores toast container to previous open dialog, then back to body when all close
    pushModal.close();
    assert.equal(h.toastContainer.parentNode, drawer);
    assert.equal(h.topLayer.at(-1), h.toastContainer);

    drawer.close();
    assert.equal(h.toastContainer.parentNode, h.body);
    assert.equal(h.topLayer.at(-1), h.toastContainer, "Active toast stays visible after closing modal");

    // 5. First toast expires -> popover stays open while second toast remains
    h.timers[0].fn();
    assert.equal(h.toastContainer.childElementCount, 1);
    assert.ok(h.topLayer.includes(h.toastContainer));

    // 6. Last toast expires -> hidePopover closes popover cleanly
    h.timers[1].fn();
    assert.equal(h.toastContainer.childElementCount, 0);
    assert.ok(!h.topLayer.includes(h.toastContainer));
  } finally {
    h.cleanup();
  }
});

test("showToast falls back gracefully when Popover API is unavailable", () => {
  const h = createHarness({ supportsPopover: false });
  try {
    const drawer = h.byId.get("previewDrawer");
    app.openDialog("previewDrawer");
    assert.doesNotThrow(() => app.showToast("已复制干净 Markdown 全文"));
    assert.equal(h.toastContainer.parentNode, drawer, "Fallback still mounts inside open modal dialog");
    assert.equal(h.toastContainer.childElementCount, 1);
    assert.equal(h.toastContainer.children[0].textContent, "已复制干净 Markdown 全文");
    drawer.close();
    assert.equal(h.toastContainer.parentNode, h.body, "Closing modal returns toast container to document.body");
    h.timers[0].fn();
    assert.equal(h.toastContainer.childElementCount, 0);
  } finally {
    h.cleanup();
  }
});

test("Cross-tab running banner keeps progress bar and cancel button visible on every tab", async () => {
  // Structural check on real public/index.html: #activeJobBanner sits outside all .workspace-page sections
  const mainStart = htmlSource.indexOf('<main class="main-workspace"');
  const firstPanel = htmlSource.indexOf('<section class="workspace-page" id="panelLog"');
  const bannerIdx = htmlSource.indexOf('id="activeJobBanner"');
  const progressIdx = htmlSource.indexOf('id="progressWrap"');
  const cancelIdx = htmlSource.indexOf('id="btnCancelJob"');
  assert.ok(mainStart >= 0 && firstPanel > mainStart, "Expected #mainWorkspace before #panelLog");
  assert.ok(bannerIdx > mainStart && bannerIdx < firstPanel, "#activeJobBanner must sit outside .workspace-page panels");
  assert.ok(progressIdx > bannerIdx && progressIdx < firstPanel, "#progressWrap must live inside #activeJobBanner");
  assert.ok(cancelIdx > bannerIdx && cancelIdx < firstPanel, "#btnCancelJob must live inside #activeJobBanner");

  // Behavioral check across tab switches
  const h = createHarness();
  try {
    const banner = h.byId.get("activeJobBanner");
    const progressWrap = h.byId.get("progressWrap");
    const cancelBtn = h.byId.get("btnCancelJob");
    const viewLogBtn = h.byId.get("btnViewRunningLog");
    const syncSubsBtn = h.byId.get("btnSyncAllSubs");

    // Idle state: hidden banner, enabled sync button
    app.setRunningUi(false);
    assert.equal(h.isRenderedVisible(banner), false);
    assert.equal(syncSubsBtn.disabled, false);

    // Running on Capture (log) tab
    app.state.activeJobId = "job-1";
    app.setRunningUi(true);
    assert.equal(syncSubsBtn.disabled, true);
    assert.equal(h.isRenderedVisible(banner), true);
    assert.equal(h.isRenderedVisible(progressWrap), true);
    assert.equal(h.isRenderedVisible(cancelBtn), true);
    assert.equal(h.isRenderedVisible(viewLogBtn), false, "View-log jump button stays hidden while already on Log tab");

    // Switch to Subscriptions, Push, and Archive tabs while running
    for (const tab of ["subs", "push", "archive"]) {
      app.switchTab(tab);
      assert.equal(h.byId.get("panelLog").classList.contains("hidden"), true);
      assert.equal(h.isRenderedVisible(banner), true, `Running banner must stay visible on "${tab}" tab`);
      assert.equal(h.isRenderedVisible(progressWrap), true, `Progress bar must stay visible on "${tab}" tab`);
      assert.equal(h.isRenderedVisible(cancelBtn), true, `Stop button must stay visible on "${tab}" tab`);
      assert.equal(h.isRenderedVisible(viewLogBtn), true, `View-log button must be visible on "${tab}" tab`);
    }

    // Switching back to Log hides the view-log shortcut while keeping progress + stop visible
    app.switchTab("log");
    assert.equal(h.isRenderedVisible(banner), true);
    assert.equal(h.isRenderedVisible(progressWrap), true);
    assert.equal(h.isRenderedVisible(cancelBtn), true);
    assert.equal(h.isRenderedVisible(viewLogBtn), false);

    // Stopping job hides banner and re-enables actions
    app.setRunningUi(false);
    assert.equal(app.state.activeJobId, null);
    assert.equal(syncSubsBtn.disabled, false);
    assert.equal(h.isRenderedVisible(banner), false);
    assert.equal(h.isRenderedVisible(progressWrap), false);
    assert.equal(h.isRenderedVisible(cancelBtn), false);
    assert.equal(h.isRenderedVisible(viewLogBtn), false);

    await h.flushAsync();
  } finally {
    h.cleanup();
  }
});

test("Empty-state role='status' node is preserved across 30s polling refreshes when content is unchanged", async () => {
  const h = createHarness();
  try {
    const { wrap, tbody, emptyMsg } = h.subsTable;

    // Poll #1 on empty subscriptions tab
    await app.loadSubscriptionsTable();
    assert.equal(wrap.classList.contains("hidden"), true);
    assert.equal(emptyMsg.classList.contains("hidden"), false);
    const firstStatusNode = emptyMsg.querySelector('[role="status"]');
    assert.ok(firstStatusNode, "Empty state should render a role='status' heading");
    assert.equal(firstStatusNode.textContent, "还没有订阅公众号");
    const initialReplaceCount = emptyMsg.replaceChildrenCalls;

    // Poll #2 & #3 (30s interval ticks with identical empty payload)
    await app.loadSubscriptionsTable();
    await app.loadSubscriptionsTable();
    assert.equal(emptyMsg.replaceChildrenCalls, initialReplaceCount, "Unchanged empty state must not replace DOM children");
    assert.strictEqual(
      emptyMsg.querySelector('[role="status"]'),
      firstStatusNode,
      "role='status' node identity must remain unchanged across unchanged polls"
    );

    // Changing message (e.g. error) updates the DOM
    app.showTableMessage(tbody, "加载订阅列表失败", "network error");
    const errorStatusNode = emptyMsg.querySelector('[role="status"]');
    assert.notStrictEqual(errorStatusNode, firstStatusNode);
    assert.equal(errorStatusNode.textContent, "加载订阅列表失败");

    // Clearing message restores table and allows future empty state to render cleanly
    app.showTableMessage(tbody, "");
    assert.equal(wrap.classList.contains("hidden"), false);
    assert.equal(emptyMsg.classList.contains("hidden"), true);
    assert.equal(emptyMsg.childElementCount, 0);

    // Empty state with action button keeps DOM stable while updating action callback
    let clicked = "";
    app.showTableMessage(tbody, "还没有归档文章", "下载后可预览。", {
      label: "前往公众号采集",
      run: () => {
        clicked = "first";
      },
    });
    const statusWithAction = emptyMsg.querySelector('[role="status"]');
    const btnWithAction = emptyMsg.querySelector("button");
    const countBeforeRepeat = emptyMsg.replaceChildrenCalls;

    app.showTableMessage(tbody, "还没有归档文章", "下载后可预览。", {
      label: "前往公众号采集",
      run: () => {
        clicked = "second";
      },
    });
    assert.equal(emptyMsg.replaceChildrenCalls, countBeforeRepeat);
    assert.strictEqual(emptyMsg.querySelector('[role="status"]'), statusWithAction);
    assert.strictEqual(emptyMsg.querySelector("button"), btnWithAction);
    btnWithAction.click();
    assert.equal(clicked, "second");
  } finally {
    h.cleanup();
  }
});
