import json
import shutil
import subprocess
from pathlib import Path

import pytest

from backend.main import FRONTEND_DIR


REQUIRED_SHELL_IDS = {
    "auth-loading-view",
    "login-view",
    "main-view",
    "login-form",
    "login-username",
    "login-password",
    "login-submit",
    "login-message",
    "auth-error-panel",
    "auth-retry-button",
    "current-user",
    "logout-button",
    "sidebar-nav",
    "bottom-nav",
    "selected-project-summary",
    "selected-session-summary",
    "project-load-status",
    "project-list",
    "managed-project-form",
    "existing-project-form",
    "session-load-status",
    "session-list",
    "session-form",
    "task-load-status",
    "task-list",
    "task-form",
    "task-description",
    "task-submit",
    "approval-load-status",
    "approval-list",
    "task-detail-section",
    "task-detail-body",
    "task-detail-content-message",
    "task-detail-refresh-button",
    "task-cancel-button",
    "task-cancel-confirmation",
    "task-cancel-confirm-button",
    "task-cancel-back-button",
    "task-events-list",
    "task-events-load-more-button",
    "history-status-filter",
    "history-load-status",
    "history-list",
    "history-refresh-button",
    "history-load-more-button",
    "project-section",
    "session-section",
    "task-section",
    "approval-section",
    "history-section",
}

NODE_HARNESS = r"""
const fs = require("node:fs");
const vm = require("node:vm");

const input = JSON.parse(fs.readFileSync(0, "utf8"));
const appSource = fs.readFileSync(input.appPath, "utf8");

class FakeElement {
  constructor(id, options = {}) {
    this.id = id;
    this.dataset = { ...(options.dataset || {}) };
    this.hidden = Boolean(options.hidden);
    this.className = options.className || "";
    this.type = options.type || "";
    this.children = [];
    this._textContent = options.textContent || "";
    this.value = options.value || "";
    this.disabled = Boolean(options.disabled);
    this.listeners = new Map();
    this.attributes = new Map();
    this.scrolledIntoView = false;
  }

  get textContent() {
    if (this.children.length > 0) {
      return this.children.map((child) => child.textContent).join(" ");
    }
    return this._textContent;
  }

  set textContent(value) {
    this._textContent = String(value ?? "");
    if (this._textContent === "") {
      this.children = [];
    }
  }

  appendChild(child) {
    this.children.push(child);
    return child;
  }

  addEventListener(type, handler) {
    const handlers = this.listeners.get(type) || [];
    handlers.push(handler);
    this.listeners.set(type, handlers);
  }

  dispatch(type, properties = {}) {
    const event = {
      type,
      defaultPrevented: false,
      preventDefault() {
        this.defaultPrevented = true;
      },
      ...properties,
    };
    for (const handler of this.listeners.get(type) || []) {
      handler(event);
    }
    return event;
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

  scrollIntoView() {
    this.scrolledIntoView = true;
  }
}

const views = [
  new FakeElement("auth-loading-view", {
    dataset: { view: "initializing" },
    hidden: false,
  }),
  new FakeElement("login-view", {
    dataset: { view: "login" },
    hidden: true,
  }),
  new FakeElement("main-view", {
    dataset: { view: "main" },
    hidden: true,
  }),
];

const sectionTargetIds = [
  "project-section",
  "session-section",
  "task-section",
  "approval-section",
  "history-section",
];

const sectionTargets = ["sidebar", "bottom"].flatMap((navigation) =>
  sectionTargetIds.map(
    (id) =>
      new FakeElement(`nav-${navigation}-${id}`, {
        dataset: {
          sectionTarget: id,
          navigation,
        },
      }),
  ),
);

const elements = {
  "sidebar-nav": new FakeElement("sidebar-nav", { hidden: true }),
  "bottom-nav": new FakeElement("bottom-nav", { hidden: true }),
  "current-user": new FakeElement("current-user", { hidden: true }),
  "logout-button": new FakeElement("logout-button", {
    hidden: true,
    textContent: "退出",
  }),
  "login-form": new FakeElement("login-form", { hidden: false }),
  "login-username": new FakeElement("login-username"),
  "login-password": new FakeElement("login-password"),
  "login-submit": new FakeElement("login-submit", {
    textContent: "登录",
  }),
  "login-message": new FakeElement("login-message"),
  "auth-error-panel": new FakeElement("auth-error-panel", { hidden: true }),
  "auth-error-message": new FakeElement("auth-error-message"),
  "auth-retry-button": new FakeElement("auth-retry-button"),
  "main-message": new FakeElement("main-message"),
  "selected-project-summary": new FakeElement("selected-project-summary", {
    textContent: "未选择",
  }),
  "selected-session-summary": new FakeElement("selected-session-summary", {
    textContent: "未选择",
  }),
  "project-load-status": new FakeElement("project-load-status", {
    textContent: "尚未加载项目。",
  }),
  "project-message": new FakeElement("project-message"),
  "project-list": new FakeElement("project-list"),
  "project-retry-button": new FakeElement("project-retry-button", {
    hidden: true,
  }),
  "project-load-more-button": new FakeElement(
    "project-load-more-button",
    { hidden: true },
  ),
  "managed-project-form": new FakeElement("managed-project-form"),
  "managed-project-name": new FakeElement("managed-project-name"),
  "managed-project-description": new FakeElement(
    "managed-project-description",
  ),
  "managed-project-submit": new FakeElement("managed-project-submit", {
    textContent: "创建项目",
  }),
  "managed-project-message": new FakeElement("managed-project-message"),
  "existing-project-form": new FakeElement("existing-project-form"),
  "existing-project-name": new FakeElement("existing-project-name"),
  "existing-project-path": new FakeElement("existing-project-path"),
  "existing-project-description": new FakeElement(
    "existing-project-description",
  ),
  "existing-project-submit": new FakeElement("existing-project-submit", {
    textContent: "注册已有项目",
  }),
  "existing-project-message": new FakeElement("existing-project-message"),
  "session-load-status": new FakeElement("session-load-status", {
    textContent: "请先选择一个项目。",
  }),
  "session-message": new FakeElement("session-message"),
  "session-list": new FakeElement("session-list"),
  "session-retry-button": new FakeElement("session-retry-button", {
    hidden: true,
  }),
  "session-load-more-button": new FakeElement(
    "session-load-more-button",
    { hidden: true },
  ),
  "session-form": new FakeElement("session-form"),
  "session-create-fieldset": new FakeElement("session-create-fieldset", {
    disabled: true,
  }),
  "session-title-input": new FakeElement("session-title-input"),
  "session-create-help": new FakeElement("session-create-help"),
  "session-create-message": new FakeElement("session-create-message"),
  "session-submit": new FakeElement("session-submit", {
    textContent: "创建 Session",
    disabled: true,
  }),
  "task-load-status": new FakeElement("task-load-status", {
    textContent: "请先选择一个 Session。",
  }),
  "task-message": new FakeElement("task-message"),
  "task-list": new FakeElement("task-list"),
  "task-refresh-button": new FakeElement("task-refresh-button", {
    hidden: true,
  }),
  "task-load-more-button": new FakeElement("task-load-more-button", {
    hidden: true,
  }),
  "task-form": new FakeElement("task-form"),
  "task-create-fieldset": new FakeElement("task-create-fieldset", {
    disabled: true,
  }),
  "task-create-hint": new FakeElement("task-create-hint"),
  "task-description": new FakeElement("task-description"),
  "task-create-message": new FakeElement("task-create-message"),
  "task-submit": new FakeElement("task-submit", {
    textContent: "创建 Task",
    disabled: true,
  }),
  "approval-load-status": new FakeElement("approval-load-status", {
    textContent: "尚未加载待审批列表。",
  }),
  "approval-message": new FakeElement("approval-message"),
  "approval-list": new FakeElement("approval-list"),
  "approval-refresh-button": new FakeElement("approval-refresh-button", {
    hidden: true,
  }),
  "approval-load-more-button": new FakeElement(
    "approval-load-more-button",
    { hidden: true },
  ),
  "task-detail-section": new FakeElement("task-detail-section", {
    hidden: true,
  }),
  "task-detail-title": new FakeElement("task-detail-title", {
    textContent: "任务详情",
  }),
  "task-detail-close-button": new FakeElement("task-detail-close-button"),
  "task-detail-load-status": new FakeElement("task-detail-load-status"),
  "task-detail-message": new FakeElement("task-detail-message"),
  "task-detail-body": new FakeElement("task-detail-body"),
  "task-detail-content-message": new FakeElement(
    "task-detail-content-message",
  ),
  "task-detail-refresh-button": new FakeElement(
    "task-detail-refresh-button",
    { hidden: true },
  ),
  "task-cancel-button": new FakeElement("task-cancel-button", {
    hidden: true,
    textContent: "取消任务",
  }),
  "task-cancel-confirmation": new FakeElement(
    "task-cancel-confirmation",
    { hidden: true },
  ),
  "task-cancel-confirm-button": new FakeElement(
    "task-cancel-confirm-button",
  ),
  "task-cancel-back-button": new FakeElement("task-cancel-back-button"),
  "task-cancel-message": new FakeElement("task-cancel-message"),
  "task-events-status": new FakeElement("task-events-status"),
  "task-events-message": new FakeElement("task-events-message"),
  "task-events-list": new FakeElement("task-events-list"),
  "task-events-load-more-button": new FakeElement(
    "task-events-load-more-button",
    { hidden: true },
  ),
  "history-status-filter": new FakeElement("history-status-filter", {
    value: "",
  }),
  "history-load-status": new FakeElement("history-load-status", {
    textContent: "尚未加载历史任务。",
  }),
  "history-message": new FakeElement("history-message"),
  "history-list": new FakeElement("history-list"),
  "history-refresh-button": new FakeElement("history-refresh-button", {
    hidden: true,
  }),
  "history-load-more-button": new FakeElement("history-load-more-button", {
    hidden: true,
  }),
  "history-limit-note": new FakeElement("history-limit-note"),
  "project-section": new FakeElement("project-section"),
  "session-section": new FakeElement("session-section"),
  "task-section": new FakeElement("task-section"),
  "approval-section": new FakeElement("approval-section"),
  "history-section": new FakeElement("history-section"),
};
const body = new FakeElement("body");

elements["managed-project-form"].reset = () => {
  elements["managed-project-name"].value = "";
  elements["managed-project-description"].value = "";
};
elements["existing-project-form"].reset = () => {
  elements["existing-project-name"].value = "";
  elements["existing-project-path"].value = "";
  elements["existing-project-description"].value = "";
};
elements["session-form"].reset = () => {
  elements["session-title-input"].value = "";
};
elements["task-form"].reset = () => {
  elements["task-description"].value = "";
};

let createdElementSequence = 0;
const visibilityHandlers = [];

const document = {
  body,
  readyState: "complete",
  visibilityState: "visible",
  createElement(tagName) {
    createdElementSequence += 1;
    return new FakeElement(`created-${createdElementSequence}`, {
      className: "",
      type: "",
      textContent: "",
    });
  },
  querySelectorAll(selector) {
    if (selector === "[data-view]") {
      return views;
    }
    if (selector === "[data-section-target]") {
      return sectionTargets;
    }
    return [];
  },
  getElementById(id) {
    return elements[id] || null;
  },
  addEventListener(type, handler) {
    if (type === "visibilitychange") {
      visibilityHandlers.push(handler);
    }
  },
};

const calls = [];
const responses = input.responses.slice();
const deferredResponses = new Map();

function makeResponse(spec) {
  if (spec.reject) {
    throw new Error(spec.reject);
  }
  const isObjectBody =
    spec.body !== null &&
    spec.body !== undefined &&
    typeof spec.body === "object";
  const bodyText =
    spec.body === null || spec.body === undefined
      ? ""
      : isObjectBody
        ? JSON.stringify(spec.body)
        : String(spec.body);
  const contentType =
    spec.contentType === undefined
      ? isObjectBody
        ? "application/json"
        : "text/plain"
      : spec.contentType;
  return {
    status: spec.status,
    ok: spec.status >= 200 && spec.status < 300,
    headers: {
      get(name) {
        return name.toLowerCase() === "content-type"
          ? contentType
          : null;
      },
    },
    async text() {
      return bodyText;
    },
  };
}

const window = {
  location: { origin: "https://remoteagent.test" },
  async fetch(url, init) {
    calls.push({
      url,
      method: init.method,
      credentials: init.credentials,
      headers: { ...init.headers },
      body: init.body === undefined ? null : init.body,
    });
    const spec = responses.shift();
    if (!spec) {
      throw new Error("No mock response configured");
    }
    if (spec.deferred) {
      return new Promise((resolve, reject) => {
        deferredResponses.set(spec.deferred, {
          resolve: () => {
            try {
              resolve(makeResponse(spec));
            } catch (error) {
              reject(error);
            }
          },
          reject: (message = "deferred failure") => reject(new Error(message)),
        });
      });
    }
    return makeResponse(spec);
  },
};

const sleep = (milliseconds = 0) =>
  new Promise((resolve) => setTimeout(resolve, milliseconds));

let fakeNow = 0;
let nextTimerId = 1;
const fakeTimers = new Map();

function fakeSetTimeout(callback, delay = 0, ...args) {
  const id = nextTimerId;
  nextTimerId += 1;
  const numericDelay = Number(delay);
  fakeTimers.set(id, {
    runAt: fakeNow + (Number.isFinite(numericDelay) ? Math.max(0, numericDelay) : 0),
    callback,
    args,
  });
  return id;
}

function fakeClearTimeout(id) {
  fakeTimers.delete(id);
}

async function advanceTime(milliseconds = 0) {
  const numericMilliseconds = Number(milliseconds);
  const target =
    fakeNow +
    (Number.isFinite(numericMilliseconds)
      ? Math.max(0, numericMilliseconds)
      : 0);
  while (true) {
    const due = Array.from(fakeTimers.entries())
      .filter(([, timer]) => timer.runAt <= target)
      .sort(
        ([leftId, left], [rightId, right]) =>
          left.runAt - right.runAt || leftId - rightId,
      );
    if (due.length === 0) {
      break;
    }
    const [id, timer] = due[0];
    fakeTimers.delete(id);
    fakeNow = timer.runAt;
    timer.callback(...timer.args);
    await sleep(0);
    await sleep(0);
  }
  fakeNow = target;
  await sleep(0);
  await sleep(0);
}

const clipboardCalls = [];
let navigator = {};
if (input.clipboardMode === "available") {
  navigator = {
    clipboard: {
      async writeText(text) {
        clipboardCalls.push(String(text));
      },
    },
  };
} else if (input.clipboardMode === "reject") {
  navigator = {
    clipboard: {
      async writeText(text) {
        clipboardCalls.push(String(text));
        throw new Error("clipboard denied");
      },
    },
  };
}

async function waitFor(predicate, label = "condition") {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (predicate()) {
      return true;
    }
    await sleep(0);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

const context = vm.createContext({
  window,
  document,
  URL,
  console,
  navigator,
  setTimeout: fakeSetTimeout,
  clearTimeout: fakeClearTimeout,
});
context.test = {
  elements,
  sectionTargets,
  calls,
  clipboardCalls,
  sleep,
  waitFor,
  advanceTime,
  pendingTimerCount() {
    return fakeTimers.size;
  },
  visibilityListenerCount() {
    return visibilityHandlers.length;
  },
  setVisibility(state) {
    document.visibilityState = state;
    for (const handler of visibilityHandlers.slice()) {
      handler({ type: "visibilitychange" });
    }
  },
  resolveDeferred(name) {
    const item = deferredResponses.get(name);
    if (!item) {
      throw new Error(`Unknown deferred response: ${name}`);
    }
    item.resolve();
  },
  rejectDeferred(name, message) {
    const item = deferredResponses.get(name);
    if (!item) {
      throw new Error(`Unknown deferred response: ${name}`);
    }
    item.reject(message);
  },
};

vm.runInContext(appSource, context, { filename: "frontend/app.js" });

(async () => {
  await window.RemoteAgentUI.ready;
  const result = await vm.runInContext(
    `(async () => { ${input.script} })()`,
    context,
  );
  const snapshot = {
    state: body.dataset.authState,
    view: window.RemoteAgentUI.getCurrentView(),
    currentUser: elements["current-user"].textContent,
    currentUserHidden: elements["current-user"].hidden,
    logoutHidden: elements["logout-button"].hidden,
    logoutDisabled: elements["logout-button"].disabled,
    loginFormHidden: elements["login-form"].hidden,
    loginMessage: elements["login-message"].textContent,
    loginTone: elements["login-message"].dataset.tone || "",
    submitDisabled: elements["login-submit"].disabled,
    submitText: elements["login-submit"].textContent,
    passwordValue: elements["login-password"].value,
    authErrorHidden: elements["auth-error-panel"].hidden,
    authErrorText: elements["auth-error-message"].textContent,
    mainMessage: elements["main-message"].textContent,
    mainTone: elements["main-message"].dataset.tone || "",
    bottomNavHidden: elements["bottom-nav"].hidden,
    selectedProject: elements["selected-project-summary"].textContent,
    selectedSession: elements["selected-session-summary"].textContent,
    projectState: elements["project-load-status"].dataset.state || "",
    projectStatusText: elements["project-load-status"].textContent,
    projectStatusTone:
      elements["project-load-status"].dataset.tone || "",
    projectMessage: elements["project-message"].textContent,
    projectMessageTone: elements["project-message"].dataset.tone || "",
    projectListText: elements["project-list"].textContent,
    projectListCount: elements["project-list"].children.length,
    projectRetryHidden: elements["project-retry-button"].hidden,
    projectLoadMoreHidden: elements["project-load-more-button"].hidden,
    projectLoadMoreDisabled: elements["project-load-more-button"].disabled,
    managedSubmitDisabled: elements["managed-project-submit"].disabled,
    managedMessage: elements["managed-project-message"].textContent,
    existingMessage: elements["existing-project-message"].textContent,
    sessionState: elements["session-load-status"].dataset.state || "",
    sessionStatusText: elements["session-load-status"].textContent,
    sessionStatusTone:
      elements["session-load-status"].dataset.tone || "",
    sessionMessage: elements["session-message"].textContent,
    sessionListText: elements["session-list"].textContent,
    sessionListCount: elements["session-list"].children.length,
    sessionRetryHidden: elements["session-retry-button"].hidden,
    sessionLoadMoreHidden: elements["session-load-more-button"].hidden,
    sessionCreateDisabled: elements["session-create-fieldset"].disabled,
    sessionSubmitDisabled: elements["session-submit"].disabled,
    sessionCreateMessage: elements["session-create-message"].textContent,
    sessionHelp: elements["session-create-help"].textContent,
    taskState: elements["task-load-status"].dataset.state || "",
    taskStatusText: elements["task-load-status"].textContent,
    taskStatusTone: elements["task-load-status"].dataset.tone || "",
    taskMessage: elements["task-message"].textContent,
    taskMessageTone: elements["task-message"].dataset.tone || "",
    taskListCount: elements["task-list"].children.length,
    taskListText: elements["task-list"].textContent,
    taskRefreshHidden: elements["task-refresh-button"].hidden,
    taskLoadMoreHidden: elements["task-load-more-button"].hidden,
    taskCreateDisabled: elements["task-create-fieldset"].disabled,
    taskSubmitDisabled: elements["task-submit"].disabled,
    taskCreateHint: elements["task-create-hint"].textContent,
    taskCreateMessage: elements["task-create-message"].textContent,
    taskDescriptionValue: elements["task-description"].value,
    approvalState: elements["approval-load-status"].dataset.state || "",
    approvalStatusText: elements["approval-load-status"].textContent,
    approvalStatusTone:
      elements["approval-load-status"].dataset.tone || "",
    approvalMessage: elements["approval-message"].textContent,
    approvalMessageTone:
      elements["approval-message"].dataset.tone || "",
    approvalListCount: elements["approval-list"].children.length,
    approvalListText: elements["approval-list"].textContent,
    approvalRefreshHidden: elements["approval-refresh-button"].hidden,
    approvalLoadMoreHidden:
      elements["approval-load-more-button"].hidden,
    taskDetailHidden: elements["task-detail-section"].hidden,
    taskDetailState:
      elements["task-detail-load-status"].dataset.state || "",
    taskDetailStatusText:
      elements["task-detail-load-status"].textContent,
    taskDetailMessage: elements["task-detail-message"].textContent,
    taskDetailBodyText: elements["task-detail-body"].textContent,
    taskDetailRefreshHidden:
      elements["task-detail-refresh-button"].hidden,
    taskCancelHidden: elements["task-cancel-button"].hidden,
    taskCancelDisabled: elements["task-cancel-button"].disabled,
    taskCancelConfirmationHidden:
      elements["task-cancel-confirmation"].hidden,
    taskCancelMessage: elements["task-cancel-message"].textContent,
    taskCancelTone: elements["task-cancel-message"].dataset.tone || "",
    taskEventsState: elements["task-events-status"].dataset.state || "",
    taskEventsStatusText: elements["task-events-status"].textContent,
    taskEventsMessage: elements["task-events-message"].textContent,
    taskEventsCount: elements["task-events-list"].children.length,
    taskEventsText: elements["task-events-list"].textContent,
    taskEventsLoadMoreHidden:
      elements["task-events-load-more-button"].hidden,
    historyState: elements["history-load-status"].dataset.state || "",
    historyStatusText: elements["history-load-status"].textContent,
    historyStatusTone: elements["history-load-status"].dataset.tone || "",
    historyMessage: elements["history-message"].textContent,
    historyMessageTone: elements["history-message"].dataset.tone || "",
    historyListCount: elements["history-list"].children.length,
    historyListText: elements["history-list"].textContent,
    historyFilterValue: elements["history-status-filter"].value,
    historyRefreshHidden: elements["history-refresh-button"].hidden,
    historyLoadMoreHidden:
      elements["history-load-more-button"].hidden,
  };
  process.stdout.write(JSON.stringify({ result, calls, snapshot }));
})().catch((error) => {
  process.stderr.write(`${error.stack || error}\n`);
  process.exitCode = 1;
});
"""


PREFERENCES_NODE_HARNESS = r"""
const fs = require("node:fs");
const vm = require("node:vm");

const input = JSON.parse(fs.readFileSync(0, "utf8"));
const source = fs.readFileSync(input.preferencesPath, "utf8");

class FakeRoot {
  constructor() {
    this.attributes = new Map();
    this.dataset = {};
    this.lang = "";
  }

  setAttribute(name, value) {
    this.attributes.set(name, String(value));
    if (name === "lang") {
      this.lang = String(value);
    }
  }

  getAttribute(name) {
    return this.attributes.has(name) ? this.attributes.get(name) : null;
  }
}

const root = new FakeRoot();
const domReadyListeners = [];
let themeSelect = null;

class FakeSelect {
  constructor() {
    this.value = "";
    this.listeners = [];
  }

  addEventListener(type, handler) {
    if (type === "change") {
      this.listeners.push(handler);
    }
  }

  dispatchChange(value) {
    this.value = value;
    for (const handler of this.listeners) {
      handler({ target: this });
    }
  }
}

const document = {
  documentElement: root,
  readyState: "loading",
  getElementById(id) {
    return id === "theme-select" ? themeSelect : null;
  },
  addEventListener(type, handler) {
    if (type === "DOMContentLoaded") {
      domReadyListeners.push(handler);
    }
  },
};

const storedValues = new Map(
  Object.entries(input.storage || {}).map(([key, value]) => [
    key,
    String(value),
  ]),
);
const getCalls = [];
const setCalls = [];
const storage = {
  getItem(key) {
    getCalls.push(String(key));
    if (input.storageMode === "get_throws") {
      throw new Error("storage read denied");
    }
    return storedValues.has(key) ? storedValues.get(key) : null;
  },
  setItem(key, value) {
    setCalls.push([String(key), String(value)]);
    if (input.storageMode === "set_throws") {
      throw new Error("storage write denied");
    }
    storedValues.set(String(key), String(value));
  },
};

const mediaListeners = [];
const mediaQuery = {
  matches: Boolean(input.systemDark),
  addEventListener(type, handler) {
    if (type === "change") {
      mediaListeners.push(handler);
    }
  },
  setMatches(value) {
    this.matches = Boolean(value);
    for (const handler of mediaListeners) {
      handler({ matches: this.matches });
    }
  },
};

const dispatchedEvents = [];
let localStorageGetterCount = 0;
const window = {
  localStorage: null,
  matchMedia(query) {
    if (query !== "(prefers-color-scheme: dark)") {
      throw new Error(`Unexpected media query: ${query}`);
    }
    return mediaQuery;
  },
  dispatchEvent(event) {
    dispatchedEvents.push(event);
  },
  fetch() {
    if (input.windowFetch) {
      input.windowFetch();
    }
    throw new Error("Preference code must not call fetch");
  },
};

Object.defineProperty(window, "localStorage", {
  configurable: true,
  get() {
    localStorageGetterCount += 1;
    if (input.storageMode === "unavailable") {
      throw new Error("storage unavailable");
    }
    return storage;
  },
});

class FakeCustomEvent {
  constructor(type, init = {}) {
    this.type = type;
    this.detail = init.detail;
  }
}

const context = vm.createContext({
  window,
  document,
  CustomEvent: FakeCustomEvent,
  console,
});

vm.runInContext(source, context, { filename: "frontend/js/preferences.js" });

context.test = {
  installThemeSelect() {
    themeSelect = new FakeSelect();
    return themeSelect;
  },
  fireDomReady() {
    document.readyState = "interactive";
    for (const listener of domReadyListeners.splice(0)) {
      listener();
    }
  },
  setSystemDark(value) {
    mediaQuery.setMatches(value);
  },
  selectTheme(value) {
    if (!themeSelect) {
      throw new Error("theme select is not installed");
    }
    themeSelect.dispatchChange(value);
  },
  rerunPreferences() {
    vm.runInContext(source, context, {
      filename: "frontend/js/preferences.js",
    });
  },
};

(async () => {
  const result = await vm.runInContext(
    `(async () => { ${input.script} })()`,
    context,
  );
  const snapshot = {
    rootAttributes: Object.fromEntries(root.attributes.entries()),
    rootDataset: { ...root.dataset },
    rootLang: root.lang,
    storageKeys: Array.from(storedValues.keys()).sort(),
    storageValues: Object.fromEntries(storedValues.entries()),
    getCalls,
    setCalls,
    mediaListenerCount: mediaListeners.length,
    selectListenerCount: themeSelect ? themeSelect.listeners.length : 0,
    selectValue: themeSelect ? themeSelect.value : null,
    localStorageGetterCount,
    dispatchedEvents: dispatchedEvents.map((event) => ({
      type: event.type,
      detail: event.detail,
    })),
    apiFrozen: Object.isFrozen(window.RemoteAgentPreferences),
    apiKeys: Object.keys(window.RemoteAgentPreferences).sort(),
  };
  process.stdout.write(JSON.stringify({ result, snapshot }));
})().catch((error) => {
  process.stderr.write(`${error.stack || error}\n`);
  process.exitCode = 1;
});
"""


def _node_executable() -> str:
    candidates = [shutil.which("node"), r"D:\nodejs\node.exe"]
    for candidate in candidates:
        if candidate and Path(candidate).is_file():
            return candidate
    pytest.fail("Node.js is required to test frontend authentication behavior")


def _json_response(status: int, payload: object) -> dict:
    return {
        "status": status,
        "body": payload,
        "contentType": "application/json",
    }


def _deferred_json_response(name: str, status: int, payload: object) -> dict:
    response = _json_response(status, payload)
    response["deferred"] = name
    return response


def _text_response(status: int, body: str) -> dict:
    return {
        "status": status,
        "body": body,
        "contentType": "text/plain",
    }


def _empty_response(status: int) -> dict:
    return {
        "status": status,
        "body": "",
        "contentType": "",
    }


def _network_error(message: str = "offline") -> dict:
    return {"reject": message}


def _project(
    project_id: str,
    name: str,
    *,
    project_type: str = "managed",
    status: str = "active",
    root_path: str = "D:/RemoteAgent/projects/synthetic",
    description: str | None = None,
) -> dict:
    return {
        "id": project_id,
        "owner_id": "user-1",
        "name": name,
        "description": description,
        "root_path": root_path,
        "project_type": project_type,
        "status": status,
        "created_at": "2026-12-19T12:00:00Z",
        "updated_at": "2026-12-19T12:00:00Z",
    }


def _session(
    session_id: str,
    project_id: str,
    title: str | None,
    *,
    status: str = "active",
) -> dict:
    return {
        "id": session_id,
        "user_id": "user-1",
        "project_id": project_id,
        "title": title,
        "status": status,
        "last_activity_at": None,
        "created_at": "2026-12-19T12:00:00Z",
        "updated_at": "2026-12-19T12:00:00Z",
    }


_FINAL_ANSWER_UNSET = object()


def _task(
    task_id: str,
    project_id: str | None,
    session_id: str,
    description: str,
    *,
    status: str = "pending_approval",
    result_summary: str | None = None,
    error_message: str | None = None,
    exit_code: int | None = None,
    final_answer: object = _FINAL_ANSWER_UNSET,
    final_answer_truncated: bool = False,
) -> dict:
    payload = {
        "id": task_id,
        "session_id": session_id,
        "project_id": project_id,
        "user_id": "user-1",
        "agent_type": "codex",
        "task_type": "agent_task",
        "description": description,
        "status": status,
        "priority": 5,
        "queued_at": None,
        "started_at": None,
        "finished_at": None,
        "timeout_seconds": None,
        "exit_code": exit_code,
        "result_summary": result_summary,
        "error_message": error_message,
        "policy_decision_json": {
            "risk": "high",
            "rule_id": "generic_agent_prompt",
        },
        "created_at": "2026-12-19T12:00:00Z",
        "updated_at": "2026-12-19T12:00:00Z",
    }
    if final_answer is not _FINAL_ANSWER_UNSET:
        payload["final_answer"] = final_answer
        payload["final_answer_truncated"] = final_answer_truncated
    return payload


def _approval(
    approval_id: str,
    task_id: str,
    description: str,
    *,
    project_id: str = "project-1",
    status: str = "pending",
    risk: str | None = "high",
) -> dict:
    details = {
        "task_type": "agent_task",
        "project_id": project_id,
        "description": description,
    }
    if risk is not None:
        details["policy"] = {
            "risk": risk,
            "approval_scope": "owner",
            "rule_id": "generic_agent_prompt",
            "rule_version": "policy-rules-1",
            "operation_type": "agent.generic_prompt",
            "adapter_type": "codex",
            "execution_profile_id": "codex.generic.read_only",
        }
    return {
        "id": approval_id,
        "task_id": task_id,
        "approval_type": "task_execution",
        "status": status,
        "requested_by": "user-1",
        "reviewed_by": None,
        "request_details": details,
        "decision_details": None,
        "created_at": "2026-12-19T12:00:00Z",
        "reviewed_at": None,
    }


def _hpc_dmrg_approval(
    approval_id: str,
    task_id: str,
    description: str,
    *,
    hpc: dict | None = None,
) -> dict:
    artifact_hashes = {
        "params.json": "1" * 64,
        "spec.json": "2" * 64,
        "run.sbatch": "3" * 64,
    }
    hpc_details = {
        "schema_version": 1,
        "task_id": task_id,
        "job_name": "ra-1234567890abcdef12345678",
        "remote_root": "/share/home/zhangkun/RemoteAgent",
        "binary": {
            "path": "/share/home/zhangkun/DMRGtJModel/build/dmrg",
            "sha256": "a" * 64,
        },
        "resources": {
            "partition": "256G56c",
            "nodes": 1,
            "ntasks": 1,
            "cpus_per_task": 1,
            "memory_gb": 1,
            "time_minutes": 1,
        },
        "run_spec": {
            "schema_version": 1,
            "geometry": "HoneycombXC",
            "lx": 2,
            "ly": 2,
            "t": 0.3,
            "t2": 0.01,
            "j": 0.1,
            "j2": 0.01,
            "phi": 0.0,
            "mu": 0.0,
            "num_hole": 0,
            "sweeps": 1,
            "dmin": 1,
            "dmax": 1,
            "cutoff": 1e-9,
            "lanczos_error": 1e-9,
            "max_lanczos_iter": 70,
            "threads": 1,
            "noise": [0.0],
            "perturbation": 0.0,
            "bond_singlet_pair_perturbation": 0.0,
            "wavelength": 4,
            "complex_init_eps": 0.0,
            "complex_init_seed": 12345,
            "bond_dimensions": None,
        },
        "paths": {
            "workdir": f"/share/home/zhangkun/RemoteAgent/work/{task_id}/job",
            "script": f"/share/home/zhangkun/RemoteAgent/work/{task_id}/run.sbatch",
            "stdout": f"/share/home/zhangkun/RemoteAgent/work/{task_id}/logs/stdout.log",
            "stderr": f"/share/home/zhangkun/RemoteAgent/work/{task_id}/logs/stderr.log",
        },
        "artifact_sha256": artifact_hashes,
    }
    if hpc is not None:
        hpc_details = hpc
    return {
        "id": approval_id,
        "task_id": task_id,
        "approval_type": "task_execution",
        "status": "pending",
        "requested_by": "user-1",
        "reviewed_by": None,
        "request_details": {
            "task_type": "hpc_dmrg",
            "description": description,
            "project_id": None,
            "workspace_scope": "conversation",
            "policy": {
                "risk": "high",
                "approval_scope": "owner",
                "rule_id": "hpc_slurm_execution",
                "rule_version": "policy-rules-1",
                "operation_type": "hpc.slurm.execute",
                "adapter_type": "hpc_slurm",
                "execution_profile_id": "hpc.sustech.slurm",
            },
            "hpc": hpc_details,
        },
        "decision_details": None,
        "created_at": "2026-12-19T12:00:00Z",
        "reviewed_at": None,
    }


def _event(
    sequence: int,
    event_type: str,
    *,
    task_id: str = "task-1",
    content: str | None = None,
    metadata: dict | None = None,
    created_at: str = "2026-12-19T12:00:00Z",
) -> dict:
    return {
        "id": f"event-{task_id}-{sequence}",
        "task_id": task_id,
        "sequence": sequence,
        "event_type": event_type,
        "content": content,
        "metadata_json": metadata,
        "created_at": created_at,
    }


def _projects_response(projects: list[dict] | None = None) -> dict:
    return _json_response(200, projects or [])


def _sessions_response(sessions: list[dict] | None = None) -> dict:
    return _json_response(200, sessions or [])


def _tasks_response(tasks: list[dict] | None = None) -> dict:
    return _json_response(200, tasks or [])


def _approvals_response(approvals: list[dict] | None = None) -> dict:
    response = _json_response(200, approvals or [])
    response["_kind"] = "approvals"
    return response


def _approvals_error_response(status: int, payload: object) -> dict:
    response = _json_response(status, payload)
    response["_kind"] = "approvals"
    return response


def _history_response(tasks: list[dict] | None = None) -> dict:
    response = _json_response(200, tasks or [])
    response["_kind"] = "history"
    return response


def _history_error_response(status: int, payload: object) -> dict:
    response = _json_response(status, payload)
    response["_kind"] = "history"
    return response


def _authenticated_me(csrf_token: str = "csrf-token") -> dict:
    response = _json_response(
        200,
        {
            "user": {
                "id": "user-1",
                "username": "alice",
                "display_name": "Alice",
            },
            "auth_mode": "session",
            "csrf_token": csrf_token,
        },
    )
    response["_kind"] = "auth"
    return response


def _login_success(csrf_token: str = "csrf-login") -> dict:
    response = _json_response(
        200,
        {
            "user": {
                "id": "user-1",
                "username": "alice",
                "display_name": "Alice",
            },
            "csrf_token": csrf_token,
        },
    )
    response["_kind"] = "auth"
    return response


def _run_frontend(
    responses: list[dict],
    script: str = "return true;",
    *,
    clipboard_mode: str = "available",
) -> dict:
    expanded_responses = []
    index = 0
    while index < len(responses):
        response = responses[index]
        expanded_responses.append(response)
        index += 1
        if response.get("_kind") == "auth":
            if index < len(responses):
                expanded_responses.append(responses[index])
                index += 1
            if index < len(responses) and responses[index].get("_kind") == "approvals":
                expanded_responses.append(responses[index])
                index += 1
            else:
                expanded_responses.append(_approvals_response([]))
            if index < len(responses) and responses[index].get("_kind") == "history":
                expanded_responses.append(responses[index])
                index += 1
            else:
                expanded_responses.append(_history_response([]))

    payload = json.dumps(
        {
            "appPath": str(Path(FRONTEND_DIR) / "app.js"),
            "responses": expanded_responses,
            "script": script,
            "clipboardMode": clipboard_mode,
        }
    )
    completed = subprocess.run(
        [_node_executable(), "-e", NODE_HARNESS],
        input=payload,
        text=True,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
        check=False,
    )
    assert completed.returncode == 0, (
        f"Frontend harness failed\nstdout={completed.stdout}\n"
        f"stderr={completed.stderr}"
    )
    return json.loads(completed.stdout)


def _run_preferences(
    *,
    storage: dict[str, str] | None = None,
    system_dark: bool = False,
    storage_mode: str = "normal",
    window_fetch: bool = False,
    script: str = "return true;",
) -> dict:
    payload = json.dumps(
        {
            "preferencesPath": str(
                Path(FRONTEND_DIR) / "js" / "preferences.js"
            ),
            "storage": storage or {},
            "systemDark": system_dark,
            "storageMode": storage_mode,
            "windowFetch": window_fetch,
            "script": script,
        }
    )
    completed = subprocess.run(
        [_node_executable(), "-e", PREFERENCES_NODE_HARNESS],
        input=payload,
        text=True,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
        check=False,
    )
    assert completed.returncode == 0, (
        f"Preferences harness failed\nstdout={completed.stdout}\n"
        f"stderr={completed.stderr}"
    )
    return json.loads(completed.stdout)


def test_mobile_shell_contains_all_required_regions():
    html = (FRONTEND_DIR / "index.html").read_text(encoding="utf-8")

    for element_id in REQUIRED_SHELL_IDS:
        assert f'id="{element_id}"' in html
    assert 'data-render-mode="ra-p1"' in html
    assert '<input\n                id="login-password"' in html
    assert 'type="password"' in html
    for status in (
        "pending_approval",
        "queued",
        "running",
        "succeeded",
        "failed",
        "cancelled",
        "timed_out",
        "interrupted",
    ):
        assert f'<option value="{status}">' in html


def test_frontend_source_avoids_persistent_auth_storage_and_dangerous_dom_apis():
    script = (FRONTEND_DIR / "app.js").read_text(encoding="utf-8")
    css = (FRONTEND_DIR / "styles.css").read_text(encoding="utf-8")
    preferences = (FRONTEND_DIR / "js" / "preferences.js").read_text(
        encoding="utf-8"
    )

    assert "window.RemoteAgentUI" in script
    assert "window.fetch(url, request)" in script
    assert script.count("window.fetch(") == 1
    for banned_token in (
        "localStorage",
        "sessionStorage",
        "IndexedDB",
        "document.cookie",
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "eval(",
        "new Function",
        "console.log",
    ):
        assert banned_token not in script
    assert preferences.count("localStorage") == 1
    for banned_token in (
        "sessionStorage",
        "IndexedDB",
        "document.cookie",
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "eval(",
        "new Function",
        "fetch(",
        "XMLHttpRequest",
    ):
        assert banned_token not in preferences
    for auth_token in (
        "password",
        "token",
        "cookie",
        "csrf",
        "username",
    ):
        assert auth_token not in preferences.lower()
    assert "http://" not in css
    assert "https://" not in css
    assert "--form-font-size: 1rem;" in css
    assert "--control-height: 2.75rem;" in css
    assert "font-size: var(--form-font-size);" in css
    assert "min-height: var(--control-height);" in css
    assert "@media (min-width: 768px)" in css
    assert "flex-wrap: wrap;" in css


def test_frontend_directory_contains_only_shell_assets():
    names = {item.name for item in Path(FRONTEND_DIR).iterdir() if item.is_file()}

    assert names == {"index.html", "app.js", "styles.css"}


def test_initialization_401_shows_login_without_authenticated_state():
    result = _run_frontend(
        [_json_response(401, {"detail": "Authentication required"})]
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["loginFormHidden"] is False
    assert result["snapshot"]["authErrorHidden"] is True
    assert len(result["calls"]) == 1
    assert result["calls"][0]["url"] == "/api/auth/me"
    assert result["calls"][0]["method"] == "GET"
    assert result["calls"][0]["credentials"] == "same-origin"
    assert "X-CSRF-Token" not in result["calls"][0]["headers"]


def test_initialization_200_restores_session_from_http_only_cookie():
    result = _run_frontend(
        [_authenticated_me("csrf-restored"), _projects_response([])]
    )

    assert result["snapshot"]["state"] == "authenticated"
    assert result["snapshot"]["view"] == "main"
    assert result["snapshot"]["currentUser"] == "Alice (alice)"
    assert result["snapshot"]["currentUserHidden"] is False
    assert result["snapshot"]["logoutHidden"] is False
    assert result["snapshot"]["bottomNavHidden"] is False
    assert len(result["calls"]) == 4
    assert result["calls"][0]["url"] == "/api/auth/me"
    assert result["calls"][0]["credentials"] == "same-origin"
    assert result["calls"][1]["url"] == "/api/projects?offset=0&limit=100"
    assert result["calls"][2]["url"] == "/api/approvals?status=pending&offset=0&limit=100"
    assert result["calls"][3]["url"] == "/api/tasks?offset=0&limit=100"
    assert result["snapshot"]["projectState"] == "empty"


def test_initialization_network_error_is_not_misclassified_as_unauthenticated():
    result = _run_frontend([_network_error("connection refused")])

    assert result["snapshot"]["state"] == "error"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["loginFormHidden"] is True
    assert result["snapshot"]["authErrorHidden"] is False
    assert "无法连接 RemoteAgent 服务" in result["snapshot"]["authErrorText"]
    assert result["snapshot"]["state"] != "unauthenticated"


def test_login_success_and_rapid_duplicate_submit_guard():
    result = _run_frontend(
        [
            _json_response(401, {"detail": "Authentication required"}),
            _login_success("csrf-login"),
            _projects_response([]),
        ],
        """
        const e = test.elements;
        e["login-username"].value = " alice ";
        e["login-password"].value = "synthetic-password";
        e["login-form"].dispatch("submit");
        const duringFirst = {
          state: document.body.dataset.authState,
          disabled: e["login-submit"].disabled,
          calls: test.calls.length,
        };
        e["login-form"].dispatch("submit");
        await test.waitFor(
          () =>
            document.body.dataset.authState === "authenticated" &&
            test.elements["project-load-status"].dataset.state === "empty",
          "authenticated workspace",
        );
        return duringFirst;
        """,
    )

    assert result["result"] == {
        "state": "login_pending",
        "disabled": True,
        "calls": 2,
    }
    assert result["snapshot"]["state"] == "authenticated"
    assert result["snapshot"]["view"] == "main"
    assert result["snapshot"]["currentUser"] == "Alice (alice)"
    assert result["snapshot"]["passwordValue"] == ""
    assert len(result["calls"]) == 5
    login_call = result["calls"][1]
    assert login_call["url"] == "/api/auth/login"
    assert login_call["method"] == "POST"
    assert login_call["credentials"] == "same-origin"
    assert login_call["headers"]["Content-Type"] == "application/json"
    assert "X-CSRF-Token" not in login_call["headers"]
    assert json.loads(login_call["body"]) == {
        "username": "alice",
        "password": "synthetic-password",
    }


def test_login_401_shows_safe_invalid_credentials_error():
    result = _run_frontend(
        [
            _json_response(401, {"detail": "Authentication required"}),
            _json_response(401, {"detail": "Invalid username or password"}),
        ],
        """
        const e = test.elements;
        e["login-username"].value = "alice";
        e["login-password"].value = "wrong-synthetic-password";
        e["login-form"].dispatch("submit");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "unauthenticated state",
        );
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["loginMessage"] == "用户名或密码错误。"
    assert result["snapshot"]["loginTone"] == "error"
    assert result["snapshot"]["submitDisabled"] is False
    assert result["snapshot"]["passwordValue"] == ""


def test_login_429_shows_rate_limit_message():
    result = _run_frontend(
        [
            _json_response(401, {"detail": "Authentication required"}),
            _json_response(
                429,
                {"detail": "Too many login attempts; try again later"},
            ),
        ],
        """
        const e = test.elements;
        e["login-username"].value = "alice";
        e["login-password"].value = "synthetic-password";
        e["login-form"].dispatch("submit");
        await test.waitFor(
          () => e["login-message"].textContent.includes("登录尝试次数过多"),
          "rate-limit message",
        );
        return true;
        """,
    )

    assert result["snapshot"]["loginMessage"] == "登录尝试次数过多，请稍后再试。"
    assert result["snapshot"]["loginTone"] == "error"


def test_api_client_adds_csrf_only_to_unsafe_methods():
    result = _run_frontend(
        [
            _authenticated_me("csrf-123"),
            _projects_response([]),
            _json_response(200, {"ok": True}),
            _json_response(200, {"ok": True}),
            _empty_response(204),
            _json_response(200, {"items": []}),
        ],
        """
        const api = window.RemoteAgentUI.api;
        await api.request("/api/projects", {
          method: "POST",
          json: { name: "project" },
        });
        await api.request("/api/projects/1", {
          method: "PATCH",
          json: { name: "renamed" },
        });
        await api.request("/api/projects/1", { method: "DELETE" });
        const list = await api.request("/api/projects", { method: "GET" });
        return list;
        """,
    )

    assert result["result"] == {"items": []}
    assert len(result["calls"]) == 8
    for call in result["calls"]:
        assert call["credentials"] == "same-origin"

    assert "X-CSRF-Token" not in result["calls"][0]["headers"]
    assert "X-CSRF-Token" not in result["calls"][1]["headers"]
    assert "X-CSRF-Token" not in result["calls"][2]["headers"]
    assert "X-CSRF-Token" not in result["calls"][3]["headers"]
    assert result["calls"][4]["headers"]["X-CSRF-Token"] == "csrf-123"
    assert result["calls"][4]["headers"]["Content-Type"] == "application/json"
    assert result["calls"][5]["headers"]["X-CSRF-Token"] == "csrf-123"
    assert result["calls"][5]["headers"]["Content-Type"] == "application/json"
    assert result["calls"][6]["headers"]["X-CSRF-Token"] == "csrf-123"
    assert result["calls"][7]["method"] == "GET"
    assert "X-CSRF-Token" not in result["calls"][7]["headers"]


def test_api_client_handles_empty_and_non_json_success_responses():
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _empty_response(204),
            _text_response(200, "plain-success"),
        ],
        """
        const api = window.RemoteAgentUI.api;
        const empty = await api.request("/api/empty", { method: "GET" });
        const text = await api.request("/api/text", { method: "GET" });
        return { empty, text };
        """,
    )

    assert result["result"] == {
        "empty": None,
        "text": "plain-success",
    }


def test_api_client_401_invalidates_in_memory_authentication():
    result = _run_frontend(
        [
            _authenticated_me("csrf-123"),
            _projects_response([]),
            _json_response(401, {"detail": "Authentication required"}),
        ],
        """
        const api = window.RemoteAgentUI.api;
        try {
          await api.request("/api/projects", { method: "GET" });
          return null;
        } catch (error) {
          return {
            name: error.name,
            status: error.status,
            code: error.code,
            message: error.message,
            detail: error.detail,
          };
        }
        """,
    )

    assert result["result"]["status"] == 401
    assert result["result"]["code"] == "http_401"
    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["currentUserHidden"] is True


@pytest.mark.parametrize(
    ("status", "message"),
    [
        (403, "没有权限执行此操作。"),
        (409, "当前状态已发生变化，请刷新后重试。"),
        (422, "请求内容无效，请检查输入。"),
        (429, "请求过于频繁，请稍后再试。"),
    ],
)
def test_api_client_maps_structured_http_errors(status: int, message: str):
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _json_response(status, {"detail": f"synthetic-{status}"}),
        ],
        """
        try {
          await window.RemoteAgentUI.api.request(
            "/api/projects",
            { method: "GET" },
          );
          return null;
        } catch (error) {
          return {
            status: error.status,
            code: error.code,
            message: error.message,
            detail: error.detail,
          };
        }
        """,
    )

    error = result["result"]
    assert error["status"] == status
    assert error["code"] == f"http_{status}"
    assert error["message"] == message
    assert error["detail"] == f"synthetic-{status}"


def test_network_error_does_not_retry_post_or_clear_session():
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _network_error("connection dropped"),
        ],
        """
        try {
          await window.RemoteAgentUI.api.request("/api/projects", {
            method: "POST",
            json: { name: "must-not-retry" },
          });
          return null;
        } catch (error) {
          return {
            status: error.status,
            code: error.code,
            message: error.message,
          };
        }
        """,
    )

    assert result["result"]["status"] == 0
    assert result["result"]["code"] == "network_error"
    assert "无法连接 RemoteAgent 服务" in result["result"]["message"]
    assert len(result["calls"]) == 5
    assert result["calls"][4]["method"] == "POST"
    assert result["snapshot"]["state"] == "authenticated"
    assert result["snapshot"]["view"] == "main"


def test_non_json_error_response_returns_structured_error():
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _text_response(500, "upstream gateway unavailable"),
        ],
        """
        try {
          await window.RemoteAgentUI.api.request(
            "/api/projects",
            { method: "GET" },
          );
          return null;
        } catch (error) {
          return {
            status: error.status,
            code: error.code,
            message: error.message,
            detail: error.detail,
          };
        }
        """,
    )

    assert result["result"] == {
        "status": 500,
        "code": "http_500",
        "message": "RemoteAgent 服务暂时不可用，请稍后重试。",
        "detail": "upstream gateway unavailable",
    }
    assert result["snapshot"]["state"] == "authenticated"


def test_logout_success_sends_csrf_and_clears_frontend_state():
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([]),
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        test.elements["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout completion",
        );
        return true;
        """,
    )

    assert len(result["calls"]) == 5
    logout_call = result["calls"][4]
    assert logout_call["url"] == "/api/auth/logout"
    assert logout_call["method"] == "POST"
    assert logout_call["credentials"] == "same-origin"
    assert logout_call["headers"]["X-CSRF-Token"] == "csrf-logout"
    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["currentUserHidden"] is True
    assert result["snapshot"]["loginMessage"] == "已安全退出当前会话。"


def test_logout_failure_does_not_claim_server_session_was_revoked():
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([]),
            _text_response(500, "logout failed"),
        ],
        """
        test.elements["logout-button"].dispatch("click");
        await test.waitFor(
          () => test.elements["main-message"].textContent.startsWith(
            "退出未确认",
          ),
          "logout failure message",
        );
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "authenticated"
    assert result["snapshot"]["view"] == "main"
    assert result["snapshot"]["currentUserHidden"] is False
    assert result["snapshot"]["mainMessage"].startswith("退出未确认：")
    assert result["snapshot"]["mainTone"] == "error"
    assert result["snapshot"]["logoutDisabled"] is False


def test_api_client_rejects_external_and_path_traversal_urls():
    result = _run_frontend(
        [_authenticated_me(), _projects_response([])],
        """
        const errors = [];
        for (const path of [
          "https://example.com/api/projects",
          "/api/../health",
        ]) {
          try {
            await window.RemoteAgentUI.api.request(path, { method: "GET" });
          } catch (error) {
            errors.push({
              status: error.status,
              code: error.code,
            });
          }
        }
        return errors;
        """,
    )

    assert result["result"] == [
        {"status": 0, "code": "invalid_api_path"},
        {"status": 0, "code": "invalid_api_path"},
    ]
    assert len(result["calls"]) == 4


def test_project_list_renders_real_data_and_selects_project_and_session():
    project_one = _project(
        "project-1",
        "Research Project",
        project_type="mapped",
        root_path="D:/Research/Project One",
        description="Existing research directory",
    )
    project_two = _project(
        "project-2",
        "Archived Project",
        status="archived",
    )
    session_one = _session("session-1", "project-1", "Active Work")
    session_two = _session(
        "session-2",
        "project-1",
        "Closed Work",
        status="closed",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project_one, project_two]),
            _sessions_response([session_one, session_two]),
            _tasks_response([]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        const sessionLoadingState = e["session-load-status"].dataset.state;
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        return {
          projectButtons: e["project-list"].children.map(
            (item) => item.children[1].disabled,
          ),
          sessionButtons: e["session-list"].children.map(
            (item) => item.children[1].disabled,
          ),
          sessionLoadingState,
        };
        """,
    )

    assert result["snapshot"]["projectState"] == "ready"
    assert result["snapshot"]["projectListCount"] == 2
    project_text = result["snapshot"]["projectListText"]
    assert "Research Project" in project_text
    assert "已有路径映射" in project_text
    assert "Existing research directory" in project_text
    assert "D:/Research/Project One" in project_text
    assert "Archived Project" in project_text
    assert "已归档" in project_text
    assert result["snapshot"]["selectedProject"] == "Research Project"
    assert result["snapshot"]["selectedSession"] == "Active Work"
    assert result["snapshot"]["sessionListCount"] == 2
    assert "Active Work" in result["snapshot"]["sessionListText"]
    assert "Closed Work" in result["snapshot"]["sessionListText"]
    assert result["result"]["projectButtons"] == [True, False]
    assert result["result"]["sessionButtons"] == [True, True]
    assert result["result"]["sessionLoadingState"] == "loading"
    assert len(result["calls"]) == 6
    assert result["calls"][1]["url"] == "/api/projects?offset=0&limit=100"
    assert (
        result["calls"][4]["url"]
        == "/api/sessions?offset=0&limit=100&project_id=project-1"
    )
    assert (
        result["calls"][5]["url"]
        == "/api/tasks?session_id=session-1&offset=0&limit=100"
    )


def test_project_load_failure_shows_error_and_retry_recovers():
    recovered = _project("project-1", "Recovered Project")
    result = _run_frontend(
        [
            _authenticated_me(),
            _json_response(503, {"detail": "temporarily unavailable"}),
            {
                "deferred": "project-retry",
                "status": 200,
                "body": [recovered],
                "contentType": "application/json",
            },
        ],
        """
        const e = test.elements;
        const failed = {
          state: e["project-load-status"].dataset.state,
          text: e["project-load-status"].textContent,
          retryHidden: e["project-retry-button"].hidden,
        };
        e["project-retry-button"].dispatch("click");
        const retryLoading = {
          state: e["project-load-status"].dataset.state,
          count: e["project-list"].children.length,
        };
        test.resolveDeferred("project-retry");
        await test.waitFor(
          () => e["project-load-status"].dataset.state === "ready",
          "project retry",
        );
        return { failed, retryLoading };
        """,
    )

    assert result["result"]["failed"]["state"] == "error"
    assert "暂时不可用" in result["result"]["failed"]["text"]
    assert result["result"]["failed"]["retryHidden"] is False
    assert result["result"]["retryLoading"] == {
        "state": "loading",
        "count": 0,
    }
    assert result["snapshot"]["projectState"] == "ready"
    assert "Recovered Project" in result["snapshot"]["projectListText"]
    assert len(result["calls"]) == 5
    assert result["calls"][1]["url"] == "/api/projects?offset=0&limit=100"
    assert result["calls"][4]["url"] == "/api/projects?offset=0&limit=100"


def test_managed_project_creation_guards_duplicates_and_preserves_post_success():
    created = _project(
        "project-created",
        "Created Project",
        description="Created description",
    )
    result = _run_frontend(
        [
            _authenticated_me("csrf-managed"),
            _projects_response([]),
            {
                "deferred": "create-managed",
                "status": 201,
                "body": created,
                "contentType": "application/json",
            },
            _sessions_response([]),
            _text_response(500, "refresh failed"),
        ],
        """
        const e = test.elements;
        e["managed-project-name"].value = "Created Project";
        e["managed-project-description"].value = "Created description";
        e["managed-project-form"].dispatch("submit");
        const during = {
          disabled: e["managed-project-submit"].disabled,
          text: e["managed-project-submit"].textContent,
          calls: test.calls.length,
        };
        e["managed-project-form"].dispatch("submit");
        test.resolveDeferred("create-managed");
        await test.waitFor(
          () => e["project-message"].textContent.includes("列表刷新失败"),
          "refresh failure message",
        );
        return during;
        """,
    )

    assert result["result"] == {
        "disabled": True,
        "text": "正在创建…",
        "calls": 5,
    }
    assert result["snapshot"]["selectedProject"] == "Created Project"
    assert result["snapshot"]["projectListCount"] == 1
    assert result["snapshot"]["projectMessage"] == "项目已创建，但列表刷新失败。"
    assert result["snapshot"]["projectMessageTone"] == "error"
    assert result["snapshot"]["managedMessage"] == "项目已创建并选择。"
    assert result["snapshot"]["sessionState"] == "empty"
    project_posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/projects" and call["method"] == "POST"
    ]
    assert len(project_posts) == 1
    assert project_posts[0]["headers"]["X-CSRF-Token"] == "csrf-managed"
    assert json.loads(project_posts[0]["body"]) == {
        "name": "Created Project",
        "project_type": "managed",
        "description": "Created description",
    }
    assert "root_path" not in json.loads(project_posts[0]["body"])


def test_existing_project_registration_sends_path_and_uses_mapped_response():
    created = _project(
        "project-existing",
        "Existing Project",
        project_type="mapped",
        root_path="D:/Research/Existing",
        description="Mapped project",
    )
    result = _run_frontend(
        [
            _authenticated_me("csrf-existing"),
            _projects_response([]),
            _json_response(201, created),
            _sessions_response([]),
            _projects_response([created]),
        ],
        """
        const e = test.elements;
        e["existing-project-name"].value = "Existing Project";
        e["existing-project-path"].value = "D:/Research/Existing";
        e["existing-project-description"].value = "Mapped project";
        e["existing-project-form"].dispatch("submit");
        await test.waitFor(
          () => e["existing-project-message"].textContent.includes("项目已创建"),
          "existing project creation",
        );
        return true;
        """,
    )

    post = next(
        call
        for call in result["calls"]
        if call["url"] == "/api/projects" and call["method"] == "POST"
    )
    assert json.loads(post["body"]) == {
        "name": "Existing Project",
        "project_type": "existing",
        "root_path": "D:/Research/Existing",
        "description": "Mapped project",
    }
    assert post["headers"]["X-CSRF-Token"] == "csrf-existing"
    assert result["snapshot"]["selectedProject"] == "Existing Project"
    assert "已有路径映射" in result["snapshot"]["projectListText"]


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (_json_response(403, {"detail": "outside allowlist"}), "允许范围"),
        (_json_response(409, {"detail": "conflict"}), "冲突"),
        (_json_response(422, {"detail": "invalid"}), "不符合要求"),
        (_json_response(429, {"detail": "rate limited"}), "过于频繁"),
        (_network_error("offline"), "无法连接 RemoteAgent 服务"),
    ],
)
def test_existing_project_registration_errors_are_safe_and_not_retried(
    response: dict,
    expected: str,
):
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            response,
        ],
        """
        const e = test.elements;
        e["existing-project-name"].value = "Existing Project";
        e["existing-project-path"].value = "D:/Research/Existing";
        e["existing-project-form"].dispatch("submit");
        await test.waitFor(
          () => e["existing-project-message"].textContent.startsWith("创建失败"),
          "existing project error",
        );
        return true;
        """,
    )

    assert expected in result["snapshot"]["existingMessage"]
    assert result["snapshot"]["managedSubmitDisabled"] is False
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/projects" and call["method"] == "POST"
    ]
    assert len(posts) == 1


def test_archived_project_can_be_browsed_but_cannot_create_sessions():
    archived = _project(
        "project-archived",
        "Archived Project",
        status="archived",
    )
    closed = _session(
        "session-closed",
        "project-archived",
        "Closed Session",
        status="closed",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([archived]),
            _sessions_response([closed]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "archived project sessions",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        return {
          sessionButtonDisabled:
            e["session-list"].children[0].children[1].disabled,
        };
        """,
    )

    assert result["snapshot"]["selectedProject"] == "Archived Project"
    assert result["snapshot"]["selectedSession"] == "未选择"
    assert result["snapshot"]["sessionListCount"] == 1
    assert result["snapshot"]["sessionCreateDisabled"] is True
    assert result["snapshot"]["sessionSubmitDisabled"] is True
    assert "已归档" in result["snapshot"]["sessionHelp"]
    assert result["result"]["sessionButtonDisabled"] is True


def test_session_creation_guards_duplicates_and_preserves_post_success():
    project = _project("project-1", "Research Project")
    created = _session("session-created", "project-1", "New Session")
    result = _run_frontend(
        [
            _authenticated_me("csrf-session"),
            _projects_response([project]),
            _sessions_response([]),
            {
                "deferred": "create-session",
                "status": 201,
                "body": created,
                "contentType": "application/json",
            },
            _tasks_response([]),
            _text_response(500, "refresh failed"),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "empty",
          "empty session list",
        );
        e["session-title-input"].value = "New Session";
        e["session-form"].dispatch("submit");
        const during = {
          disabled: e["session-submit"].disabled,
          fieldsetDisabled: e["session-create-fieldset"].disabled,
          text: e["session-submit"].textContent,
          calls: test.calls.length,
        };
        e["session-form"].dispatch("submit");
        test.resolveDeferred("create-session");
        await test.waitFor(
          () => e["session-message"].textContent.includes("列表刷新失败"),
          "session refresh failure",
        );
        return during;
        """,
    )

    assert result["result"] == {
        "disabled": True,
        "fieldsetDisabled": True,
        "text": "正在创建…",
        "calls": 6,
    }
    assert result["snapshot"]["selectedSession"] == "New Session"
    assert result["snapshot"]["sessionListCount"] == 1
    assert result["snapshot"]["sessionMessage"] == "会话已创建，但列表刷新失败。"
    assert result["snapshot"]["sessionCreateMessage"] == "会话已创建并选择。"
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/sessions" and call["method"] == "POST"
    ]
    assert len(posts) == 1
    assert posts[0]["headers"]["X-CSRF-Token"] == "csrf-session"
    assert json.loads(posts[0]["body"]) == {
        "project_id": "project-1",
        "title": "New Session",
    }


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (_json_response(404, {"detail": "project not found"}), "不存在"),
        (_json_response(409, {"detail": "project inactive"}), "状态冲突"),
        (_json_response(422, {"detail": "invalid title"}), "无效"),
        (_json_response(429, {"detail": "rate limited"}), "过于频繁"),
        (_network_error("offline"), "无法连接 RemoteAgent 服务"),
    ],
)
def test_session_creation_errors_are_safe_and_not_retried(
    response: dict,
    expected: str,
):
    project = _project("project-1", "Research Project")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _sessions_response([]),
            response,
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "empty",
          "empty session list",
        );
        e["session-title-input"].value = "Synthetic";
        e["session-form"].dispatch("submit");
        await test.waitFor(
          () => e["session-create-message"].textContent.startsWith("创建失败"),
          "session creation error",
        );
        return true;
        """,
    )

    assert expected in result["snapshot"]["sessionCreateMessage"]
    assert result["snapshot"]["sessionSubmitDisabled"] is False
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/sessions" and call["method"] == "POST"
    ]
    assert len(posts) == 1


def test_project_load_more_appends_and_deduplicates_ids():
    first_page = [
        _project(f"project-{index}", f"Project {index}")
        for index in range(100)
    ]
    second_page = [
        first_page[-1],
        _project("project-100", "Project 100"),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response(first_page),
            _projects_response(second_page),
        ],
        """
        const e = test.elements;
        e["project-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["project-list"].children.length === 101,
          "project pagination",
        );
        return true;
        """,
    )

    assert result["snapshot"]["projectListCount"] == 101
    assert "Project 100" in result["snapshot"]["projectListText"]
    assert result["calls"][4]["url"] == "/api/projects?offset=100&limit=100"
    assert result["snapshot"]["projectLoadMoreHidden"] is True


def test_session_load_more_appends_and_deduplicates_ids():
    project = _project("project-1", "Research Project")
    first_page = [
        _session(f"session-{index}", "project-1", f"Session {index}")
        for index in range(100)
    ]
    second_page = [
        first_page[-1],
        _session("session-100", "project-1", "Session 100"),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _sessions_response(first_page),
            _sessions_response(second_page),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "first session page",
        );
        e["session-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["session-list"].children.length === 101,
          "session pagination",
        );
        return true;
        """,
    )

    assert result["snapshot"]["sessionListCount"] == 101
    assert "Session 100" in result["snapshot"]["sessionListText"]
    assert (
        result["calls"][5]["url"]
        == "/api/sessions?offset=100&limit=100&project_id=project-1"
    )
    assert result["snapshot"]["sessionLoadMoreHidden"] is True


def test_fast_project_switch_discards_stale_session_response_and_old_selection():
    project_one = _project("project-1", "Project One")
    project_two = _project("project-2", "Project Two")
    session_one = _session("session-1", "project-1", "Session One")
    session_one_new = _session(
        "session-1b",
        "project-1",
        "Latest Project One Session",
    )
    stale = _session("session-stale", "project-2", "Stale Project Two")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project_one, project_two]),
            _sessions_response([session_one]),
            _tasks_response([]),
            {
                "deferred": "sessions-project-two",
                "status": 200,
                "body": [stale],
                "contentType": "application/json",
            },
            _sessions_response([session_one_new]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "project one first load",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        const selectedBeforeSwitch = e["selected-session-summary"].textContent;
        e["project-list"].children[1].children[1].dispatch("click");
        const afterProjectSwitch = {
          selected: e["selected-session-summary"].textContent,
          count: e["session-list"].children.length,
        };
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["session-load-status"].dataset.state === "ready" &&
            e["selected-project-summary"].textContent === "Project One",
          "project one latest load",
        );
        test.resolveDeferred("sessions-project-two");
        await test.sleep(0);
        await test.sleep(0);
        return {
          selectedBeforeSwitch,
          afterProjectSwitch,
        };
        """,
    )

    assert result["result"]["selectedBeforeSwitch"] == "Session One"
    assert result["result"]["afterProjectSwitch"] == {
        "selected": "未选择",
        "count": 0,
    }
    assert result["snapshot"]["selectedProject"] == "Project One"
    assert result["snapshot"]["selectedSession"] == "未选择"
    assert result["snapshot"]["sessionListCount"] == 1
    assert "Latest Project One Session" in result["snapshot"]["sessionListText"]
    assert "Stale Project Two" not in result["snapshot"]["sessionListText"]


def test_project_refresh_discards_stale_load_more_response():
    first_page = [
        _project(f"project-{index}", f"Project {index}")
        for index in range(100)
    ]
    stale_more = [_project("project-stale", "Stale Extra Project")]
    created = _project("project-created", "Created Project")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response(first_page),
            {
                "deferred": "projects-more",
                "status": 200,
                "body": stale_more,
                "contentType": "application/json",
            },
            _json_response(201, created),
            _sessions_response([]),
            _projects_response([created]),
        ],
        """
        const e = test.elements;
        e["project-load-more-button"].dispatch("click");
        e["managed-project-name"].value = "Created Project";
        e["managed-project-form"].dispatch("submit");
        await test.waitFor(
          () =>
            e["project-message"].textContent.includes("项目已创建") &&
            e["selected-project-summary"].textContent === "Created Project",
          "created project refresh",
        );
        test.resolveDeferred("projects-more");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["selectedProject"] == "Created Project"
    assert result["snapshot"]["projectListCount"] == 1
    assert "Created Project" in result["snapshot"]["projectListText"]
    assert "Stale Extra Project" not in result["snapshot"]["projectListText"]
    assert result["snapshot"]["projectLoadMoreHidden"] is True


def test_logout_discards_inflight_session_response_and_business_state():
    project = _project("project-1", "Research Project")
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([project]),
            {
                "deferred": "sessions-during-logout",
                "status": 200,
                "body": [_session("session-late", "project-1", "Late Session")],
                "contentType": "application/json",
            },
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        test.resolveDeferred("sessions-during-logout");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["selectedProject"] == "未选择"
    assert result["snapshot"]["selectedSession"] == "未选择"
    assert result["snapshot"]["projectListCount"] == 0
    assert result["snapshot"]["sessionListCount"] == 0
    assert result["snapshot"]["sessionState"] == "no-project"


def test_project_load_401_clears_authentication_and_business_state():
    result = _run_frontend(
        [
            _authenticated_me("csrf-expiring"),
            _json_response(401, {"detail": "Authentication required"}),
        ]
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["currentUserHidden"] is True
    assert result["snapshot"]["selectedProject"] == "未选择"
    assert result["snapshot"]["selectedSession"] == "未选择"
    assert result["snapshot"]["projectListCount"] == 0
    assert result["snapshot"]["sessionListCount"] == 0
    assert len(result["calls"]) == 2


def test_task_creation_requires_active_matching_project_and_session():
    archived = _project("project-archived", "Archived", status="archived")
    active = _project("project-active", "Active Project")
    archived_session = _session(
        "session-archived",
        "project-archived",
        "Archived Session",
    )
    active_session = _session(
        "session-active",
        "project-active",
        "Active Session",
    )
    closed_session = _session(
        "session-closed",
        "project-active",
        "Closed Session",
        status="closed",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([archived, active]),
            _approvals_response([]),
            _sessions_response([archived_session]),
            _sessions_response([active_session, closed_session]),
            _tasks_response([]),
        ],
        """
        const e = test.elements;
        const initial = {
          disabled: e["task-create-fieldset"].disabled,
          hint: e["task-create-hint"].textContent,
        };
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "archived project sessions",
        );
        const archivedState = {
          disabled: e["task-create-fieldset"].disabled,
          hint: e["task-create-hint"].textContent,
        };
        e["project-list"].children[1].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "active project sessions",
        );
        const closedDisabled =
          e["session-list"].children[1].children[1].disabled;
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "empty",
          "empty task list",
        );
        return {
          initial,
          archivedState,
          closedDisabled,
          finalDisabled: e["task-create-fieldset"].disabled,
          finalHint: e["task-create-hint"].textContent,
        };
        """,
    )

    assert result["result"]["initial"]["disabled"] is True
    assert "可用项目" in result["result"]["initial"]["hint"]
    assert result["result"]["archivedState"]["disabled"] is True
    assert "已归档" in result["result"]["archivedState"]["hint"]
    assert result["result"]["closedDisabled"] is True
    assert result["result"]["finalDisabled"] is False
    assert "Generic Codex 任务" in result["result"]["finalHint"]
    assert not any(
        call["url"] == "/api/tasks" and call["method"] == "POST"
        for call in result["calls"]
    )


def test_task_creation_posts_exact_body_guards_duplicates_and_preserves_post_success():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    created = _task(
        "task-created",
        "project-1",
        "session-1",
        "Summarize the project",
    )
    result = _run_frontend(
        [
            _authenticated_me("csrf-task"),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([]),
            {
                "deferred": "create-task",
                "status": 201,
                "body": created,
                "contentType": "application/json",
            },
            _approvals_error_response(500, {"detail": "refresh failed"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "empty",
          "task list",
        );
        e["task-description"].value = "  Summarize the project  ";
        e["task-form"].dispatch("submit");
        const during = {
          disabled: e["task-submit"].disabled,
          fieldsetDisabled: e["task-create-fieldset"].disabled,
          text: e["task-submit"].textContent,
        };
        e["task-form"].dispatch("submit");
        test.resolveDeferred("create-task");
        await test.waitFor(
          () => e["task-create-message"].textContent.includes("待审批列表刷新失败"),
          "task creation with approvals refresh failure",
        );
        return during;
        """,
    )

    assert result["result"] == {
        "disabled": True,
        "fieldsetDisabled": True,
        "text": "正在创建…",
    }
    assert result["snapshot"]["taskListCount"] == 1
    assert "Summarize the project" in result["snapshot"]["taskListText"]
    assert "等待审批" in result["snapshot"]["taskListText"]
    assert (
        result["snapshot"]["taskCreateMessage"]
        == "任务已创建，但待审批列表刷新失败。"
    )
    assert result["snapshot"]["taskDescriptionValue"] == ""
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/tasks" and call["method"] == "POST"
    ]
    assert len(posts) == 1
    assert posts[0]["headers"]["X-CSRF-Token"] == "csrf-task"
    assert json.loads(posts[0]["body"]) == {
        "project_id": "project-1",
        "session_id": "session-1",
        "agent_type": "codex",
        "task_type": "agent_task",
        "description": "Summarize the project",
    }


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (409, "状态冲突"),
        (422, "无效"),
        (429, "过于频繁"),
    ],
)
def test_task_creation_4xx_errors_are_confirmed_failures_without_retry(
    status: int,
    expected: str,
):
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([]),
            _json_response(status, {"detail": f"synthetic-{status}"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "empty",
          "task list",
        );
        e["task-description"].value = "Synthetic task";
        e["task-form"].dispatch("submit");
        await test.waitFor(
          () => e["task-create-message"].textContent.startsWith("创建失败"),
          "confirmed task failure",
        );
        return true;
        """,
    )

    assert expected in result["snapshot"]["taskCreateMessage"]
    assert result["snapshot"]["taskCreateDisabled"] is False
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/tasks" and call["method"] == "POST"
    ]
    assert len(posts) == 1
    assert result["snapshot"]["taskListCount"] == 0


@pytest.mark.parametrize(
    "failure_response",
    [
        _network_error("connection dropped"),
        _json_response(503, {"detail": "server unavailable"}),
    ],
)
def test_task_creation_uncertain_result_blocks_repeat_until_manual_refresh(
    failure_response: dict,
):
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([]),
            failure_response,
            _tasks_response([]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "empty",
          "task list",
        );
        e["task-description"].value = "Uncertain task";
        e["task-form"].dispatch("submit");
        await test.waitFor(
          () => e["task-create-message"].textContent.includes("结果未确认"),
          "uncertain task result",
        );
        const uncertain = {
          disabled: e["task-create-fieldset"].disabled,
          hint: e["task-create-hint"].textContent,
        };
        e["task-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["task-create-fieldset"].disabled === false,
          "task refresh resolves uncertainty",
        );
        return uncertain;
        """,
    )

    assert result["result"]["disabled"] is True
    assert "结果未确认" in result["result"]["hint"]
    assert result["snapshot"]["taskCreateDisabled"] is False
    assert result["snapshot"]["taskSubmitDisabled"] is False
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/tasks" and call["method"] == "POST"
    ]
    assert len(posts) == 1


def test_task_list_renders_basic_statuses_summary_and_safe_text():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    payload = "<img src=x onerror=window.__xss_test__=true>"
    tasks = [
        _task("task-1", "project-1", "session-1", payload),
        _task(
            "task-2",
            "project-1",
            "session-1",
            "Queued task",
            status="queued",
        ),
        _task(
            "task-3",
            "project-1",
            "session-1",
            "Completed task",
            status="succeeded",
            result_summary=payload,
            exit_code=0,
        ),
        _task(
            "task-4",
            "project-1",
            "session-1",
            "Failed task",
            status="failed",
            error_message="safe redacted error",
            exit_code=1,
        ),
        _task(
            "task-5",
            "project-1",
            "session-1",
            "Running task",
            status="running",
        ),
        _task(
            "task-6",
            "project-1",
            "session-1",
            "Cancelled task",
            status="cancelled",
        ),
        _task(
            "task-7",
            "project-1",
            "session-1",
            "Timed out task",
            status="timed_out",
        ),
        _task(
            "task-8",
            "project-1",
            "session-1",
            "Interrupted task",
            status="interrupted",
        ),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response(tasks),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        return true;
        """,
    )

    text = result["snapshot"]["taskListText"]
    for expected in (
        payload,
        "等待审批",
        "已进入队列",
        "执行成功",
        "执行失败",
        "正在执行",
        "已取消",
        "执行超时",
        "执行中断",
        "结果摘要：",
        "错误：safe redacted error",
        "退出码：0",
        "退出码：1",
        "Policy 风险：高风险",
    ):
        assert expected in text
    assert not any("/events" in call["url"] for call in result["calls"])
    assert not any("/cancel" in call["url"] for call in result["calls"])


def test_mismatched_project_session_response_cannot_enable_task_creation():
    project = _project("project-1", "Project One")
    mismatched = _session("session-2", "project-2", "Mismatched Session")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([mismatched]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "error",
          "mismatched session rejection",
        );
        return {
          selectedSession: e["selected-session-summary"].textContent,
          disabled: e["task-create-fieldset"].disabled,
          hint: e["task-create-hint"].textContent,
        };
        """,
    )

    assert result["result"]["selectedSession"] == "未选择"
    assert result["result"]["disabled"] is True
    assert "可用会话" in result["result"]["hint"]
    assert result["snapshot"]["sessionListCount"] == 0


def test_task_list_error_retry_and_pagination_deduplicate_ids():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    first_page = [
        _task(f"task-{index}", "project-1", "session-1", f"Task {index}")
        for index in range(100)
    ]
    second_page = [
        first_page[-1],
        _task("task-100", "project-1", "session-1", "Task 100"),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _json_response(503, {"detail": "temporarily unavailable"}),
            _tasks_response(first_page),
            _tasks_response(second_page),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "error",
          "task load error",
        );
        const failed = {
          state: e["task-load-status"].dataset.state,
          retryHidden: e["task-refresh-button"].hidden,
        };
        e["task-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["task-list"].children.length === 100,
          "task retry",
        );
        e["task-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["task-list"].children.length === 101,
          "task pagination",
        );
        return failed;
        """,
    )

    assert result["result"]["state"] == "error"
    assert result["result"]["retryHidden"] is False
    assert result["snapshot"]["taskListCount"] == 101
    assert "Task 100" in result["snapshot"]["taskListText"]
    task_calls = [call["url"] for call in result["calls"] if "/api/tasks?" in call["url"]]
    assert task_calls[-1] == (
        "/api/tasks?session_id=session-1&offset=100&limit=100"
    )


def test_session_switch_discards_stale_task_response():
    project = _project("project-1", "Research Project")
    session_a = _session("session-a", "project-1", "Session A")
    session_b = _session("session-b", "project-1", "Session B")
    stale_task = _task("task-stale", "project-1", "session-a", "Stale Task")
    current_task = _task("task-current", "project-1", "session-b", "Current Task")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session_a, session_b]),
            {
                "deferred": "tasks-a",
                "status": 200,
                "body": [stale_task],
                "contentType": "application/json",
            },
            _tasks_response([current_task]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        e["session-list"].children[1].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-load-status"].dataset.state === "ready" &&
            e["selected-session-summary"].textContent === "Session B",
          "session b tasks",
        );
        test.resolveDeferred("tasks-a");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["selectedSession"] == "Session B"
    assert result["snapshot"]["taskListCount"] == 1
    assert "Current Task" in result["snapshot"]["taskListText"]
    assert "Stale Task" not in result["snapshot"]["taskListText"]


def test_logout_discards_inflight_task_response():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            {
                "deferred": "tasks-during-logout",
                "status": 200,
                "body": [_task("task-late", "project-1", "session-1", "Late Task")],
                "contentType": "application/json",
            },
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        test.resolveDeferred("tasks-during-logout");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["taskListCount"] == 0
    assert result["snapshot"]["taskState"] == "idle"


def test_pending_approvals_render_policy_and_missing_policy_safely():
    payload = "<script>window.__xss_test__=true</script>"
    approvals = [
        _approval("approval-1", "task-1", payload),
        _approval("approval-2", "task-2", "Missing policy", risk=None),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response(approvals),
        ]
    )

    assert result["snapshot"]["approvalState"] == "ready"
    assert result["snapshot"]["approvalListCount"] == 2
    text = result["snapshot"]["approvalListText"]
    assert payload in text
    assert "风险等级：高风险" in text
    assert "审批范围：owner" in text
    assert "规则：generic_agent_prompt (policy-rules-1)" in text
    assert "审批信息不可用" in text
    approval_url = result["calls"][2]["url"]
    assert approval_url == "/api/approvals?status=pending&offset=0&limit=100"
    assert "task_id=" not in approval_url


def test_hpc_dmrg_approval_renders_complete_review_metadata_and_copy():
    approval = _hpc_dmrg_approval(
        "approval-hpc",
        "task-hpc",
        "HPC DMRG staging review",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
        ],
        """
        const e = test.elements;
        const walk = (node) => [
          node,
          ...(node.children || []).flatMap(walk),
        ];
        const button = walk(e["approval-list"]).find(
          (item) =>
            item.getAttribute("aria-label") === "复制binary SHA256",
        );
        if (!button) {
          throw new Error("binary SHA256 copy button missing");
        }
        button.dispatch("click");
        await test.sleep(0);
        await test.sleep(0);
        return {
          label: button.getAttribute("aria-label"),
          clipboardCalls: test.clipboardCalls.slice(),
        };
        """,
    )

    text = result["snapshot"]["approvalListText"]
    assert "HPC DMRG 执行审查" in text
    assert "task_type：hpc_dmrg" in text
    assert "geometry： HoneycombXC" in text
    assert "lx： 2" in text
    assert "ly： 2" in text
    assert "sweeps： 1" in text
    assert "dmin： 1" in text
    assert "dmax： 1" in text
    assert "noise： [0]" in text
    assert "bond_dimensions： null" in text
    assert "partition： 256G56c" in text
    assert "cpus_per_task： 1" in text
    assert "memory_gb： 1" in text
    assert "time_minutes： 1" in text
    assert "binary 路径： /share/home/zhangkun/DMRGtJModel/build/dmrg" in text
    assert f"binary SHA256： {'a' * 64}" in text
    assert f"params.json SHA256： {'1' * 64}" in text
    assert f"spec.json SHA256： {'2' * 64}" in text
    assert f"run.sbatch SHA256： {'3' * 64}" in text
    assert "Slurm job_name： ra-1234567890abcdef12345678" in text
    assert (
        "workdir： /share/home/zhangkun/RemoteAgent/work/task-hpc/job"
        in text
    )
    assert (
        "script： /share/home/zhangkun/RemoteAgent/work/task-hpc/run.sbatch"
        in text
    )
    assert (
        "stdout： /share/home/zhangkun/RemoteAgent/work/task-hpc/logs/stdout.log"
        in text
    )
    assert (
        "stderr： /share/home/zhangkun/RemoteAgent/work/task-hpc/logs/stderr.log"
        in text
    )
    assert result["result"] == {
        "label": "复制binary SHA256",
        "clipboardCalls": ["a" * 64],
    }
    assert result["snapshot"]["approvalMessage"] == "已复制binary SHA256。"


def test_hpc_dmrg_approval_missing_fields_render_missing_without_defaults():
    partial = _hpc_dmrg_approval(
        "approval-partial",
        "task-partial",
        "Partial HPC metadata",
        hpc={
            "run_spec": {"geometry": "HoneycombXC"},
            "artifact_sha256": {"params.json": "9" * 64},
        },
    )
    absent = _hpc_dmrg_approval(
        "approval-absent",
        "task-absent",
        "Missing HPC metadata",
    )
    absent["request_details"].pop("hpc")

    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([partial, absent]),
        ]
    )

    assert result["snapshot"]["approvalListCount"] == 2
    text = result["snapshot"]["approvalListText"]
    assert "geometry： HoneycombXC" in text
    assert "HPC 执行元数据缺失" in text
    assert "partition： 缺失" in text
    assert "binary SHA256： 缺失" in text
    assert "spec.json SHA256： 缺失" in text
    assert "workdir： 缺失" in text
    assert f"params.json SHA256： {'9' * 64}" in text
    assert "256G56c" not in text
    assert "a" * 64 not in text
    assert "undefined" not in text
    assert "[object Object]" not in text


def test_non_hpc_approval_keeps_existing_display_without_hpc_panel():
    approval = _approval(
        "approval-generic",
        "task-generic",
        "Ordinary approval",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
        ]
    )

    text = result["snapshot"]["approvalListText"]
    assert "Ordinary approval" in text
    assert "规则：generic_agent_prompt (policy-rules-1)" in text
    assert "HPC DMRG 执行审查" not in text


def test_projectless_hpc_approval_refreshes_task_and_keeps_formal_csrf_post():
    task = _task(
        "task-hpc",
        None,
        "session-hpc",
        "HPC DMRG staging review",
        status="queued",
    )
    task["agent_type"] = None
    task["task_type"] = "hpc_dmrg"
    approval = _hpc_dmrg_approval(
        "approval-hpc",
        "task-hpc",
        "HPC DMRG staging review",
    )
    result = _run_frontend(
        [
            _authenticated_me("csrf-hpc-approve"),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(200, {**approval, "status": "approved"}),
            _json_response(200, task),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        const approval = e["approval-list"].children[0];
        approval.children[1].children[2].children[0].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("等待 Worker"),
          "projectless approval completion",
        );
        return true;
        """,
    )

    assert result["snapshot"]["approvalMessage"] == (
        "已批准，任务已进入队列，等待 Worker 执行。"
    )
    assert "任务状态刷新失败" not in result["snapshot"]["approvalMessage"]
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/approvals/approval-hpc/approve"
    ]
    assert len(posts) == 1
    assert posts[0]["method"] == "POST"
    assert posts[0]["headers"]["X-CSRF-Token"] == "csrf-hpc-approve"
    assert json.loads(posts[0]["body"]) == {}


def test_projectless_task_still_rejects_other_invalid_required_fields():
    invalid_task = _task(
        "task-hpc",
        None,
        "session-hpc",
        "Invalid task response",
        status="queued",
    )
    invalid_task["session_id"] = 123
    approval = _hpc_dmrg_approval(
        "approval-hpc",
        "task-hpc",
        "Invalid task response",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(200, {**approval, "status": "approved"}),
            _json_response(200, invalid_task),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        e["approval-list"].children[0].children[1].children[2].children[0].dispatch(
          "click",
        );
        await test.waitFor(
          () =>
            e["approval-message"].textContent.includes(
              "任务状态刷新失败",
            ),
          "invalid task rejection",
        );
        return true;
        """,
    )

    assert (
        result["snapshot"]["approvalMessage"]
        == "审批已提交，但任务状态刷新失败。"
    )


def test_approval_opens_projectless_hpc_task_detail():
    task = _task(
        "task-hpc",
        None,
        "session-hpc",
        "HPC DMRG staging review",
    )
    task["agent_type"] = None
    task["task_type"] = "hpc_dmrg"
    approval = _hpc_dmrg_approval(
        "approval-hpc",
        "task-hpc",
        "HPC DMRG staging review",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.created", task_id="task-hpc")],
            ),
        ],
        """
        const e = test.elements;
        const walk = (node) => [
          node,
          ...(node.children || []).flatMap(walk),
        ];
        const button = walk(e["approval-list"]).find(
          (item) => item.textContent === "查看关联任务",
        );
        if (!button) {
          throw new Error("associated task button missing");
        }
        button.dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "projectless task detail",
        );
        return true;
        """,
    )

    detail = result["snapshot"]["taskDetailBodyText"]
    assert "Projectless（无项目）" in detail
    assert "hpc_dmrg" in detail
    assert "task-hpc" in detail


def test_approval_list_error_retry_and_pagination_deduplicate_ids():
    first_page = [
        _approval(f"approval-{index}", f"task-{index}", f"Task {index}")
        for index in range(100)
    ]
    second_page = [
        first_page[-1],
        _approval("approval-100", "task-100", "Task 100"),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_error_response(503, {"detail": "unavailable"}),
            _approvals_response(first_page),
            _approvals_response(second_page),
        ],
        """
        const e = test.elements;
        await test.waitFor(
          () => e["approval-load-status"].dataset.state === "error",
          "approval error",
        );
        e["approval-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["approval-list"].children.length === 100,
          "approval retry",
        );
        e["approval-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["approval-list"].children.length === 101,
          "approval pagination",
        );
        return true;
        """,
    )

    assert result["snapshot"]["approvalListCount"] == 101
    assert "Task 100" in result["snapshot"]["approvalListText"]
    approval_calls = [
        call["url"]
        for call in result["calls"]
        if "/api/approvals?" in call["url"]
    ]
    assert approval_calls[-1] == (
        "/api/approvals?status=pending&offset=100&limit=100"
    )


def test_approve_posts_reason_locks_only_selected_approval_and_refreshes_task():
    task = _task("task-1", "project-1", "session-1", "Approve me", status="queued")
    approvals = [
        _approval("approval-1", "task-1", "Approve me"),
        _approval("approval-2", "task-2", "Other approval"),
    ]
    result = _run_frontend(
        [
            _authenticated_me("csrf-approve"),
            _projects_response([]),
            _approvals_response(approvals),
            {
                "deferred": "approve-1",
                "status": 200,
                "body": {
                    **approvals[0],
                    "status": "approved",
                    "reviewed_by": "user-1",
                },
                "contentType": "application/json",
            },
            _json_response(200, task),
            _approvals_response([approvals[1]]),
        ],
        """
        const e = test.elements;
        const findApproval = (id) =>
          e["approval-list"].children.find(
            (item) => item.dataset.approvalId === id,
          );
        const first = findApproval("approval-1");
        const actions = first.children[1];
        const reason = actions.children[1];
        const reasonMaxLength = reason.maxLength;
        reason.value = "Looks good";
        reason.dispatch("input");
        actions.children[2].children[0].dispatch("click");
        const during = {
          firstButtons: Array.from(
            findApproval("approval-1").children[1].children[2].children,
          ).map((button) => ({
            disabled: button.disabled,
            text: button.textContent,
          })),
          otherButtons: Array.from(
            findApproval("approval-2").children[1].children[2].children,
          ).map((button) => ({
            disabled: button.disabled,
            text: button.textContent,
          })),
        };
        findApproval("approval-1").children[1].children[2].children[0].dispatch(
          "click",
        );
        test.resolveDeferred("approve-1");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("等待 Worker"),
          "approval completion",
        );
        return { ...during, reasonMaxLength };
        """,
    )

    assert result["result"]["firstButtons"] == [
        {"disabled": True, "text": "处理中…"},
        {"disabled": True, "text": "处理中…"},
    ]
    assert result["result"]["otherButtons"] == [
        {"disabled": False, "text": "批准"},
        {"disabled": False, "text": "拒绝"},
    ]
    assert result["result"]["reasonMaxLength"] == 2000
    approval_posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/approvals/approval-1/approve"
    ]
    assert len(approval_posts) == 1
    assert approval_posts[0]["headers"]["X-CSRF-Token"] == "csrf-approve"
    assert json.loads(approval_posts[0]["body"]) == {"reason": "Looks good"}
    assert any(call["url"] == "/api/tasks/task-1" for call in result["calls"])
    assert result["snapshot"]["approvalListCount"] == 1
    assert (
        result["snapshot"]["approvalMessage"]
        == "已批准，任务已进入队列，等待 Worker 执行。"
    )


def test_reject_without_reason_uses_task_read_state():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Reject me",
        status="cancelled",
    )
    approval = _approval("approval-1", "task-1", "Reject me")
    result = _run_frontend(
        [
            _authenticated_me("csrf-reject"),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(200, {**approval, "status": "rejected"}),
            _json_response(200, task),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        const item = e["approval-list"].children[0];
        item.children[1].children[2].children[1].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent === "已拒绝，任务已取消。",
          "reject completion",
        );
        return true;
        """,
    )

    post = next(
        call
        for call in result["calls"]
        if call["url"] == "/api/approvals/approval-1/reject"
    )
    assert json.loads(post["body"]) == {}
    assert post["headers"]["X-CSRF-Token"] == "csrf-reject"
    assert result["snapshot"]["approvalListCount"] == 0
    assert result["snapshot"]["approvalMessage"] == "已拒绝，任务已取消。"


@pytest.mark.parametrize(
    ("task_status", "expected_label"),
    [
        ("running", "正在执行"),
        ("succeeded", "执行成功"),
    ],
)
def test_approve_uses_latest_real_task_state_instead_of_hardcoding_queued(
    task_status: str,
    expected_label: str,
):
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Already advanced",
        status=task_status,
    )
    approval = _approval("approval-1", "task-1", "Already running")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(200, {**approval, "status": "approved"}),
            _json_response(200, task),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        e["approval-list"].children[0].children[1].children[2].children[0].dispatch(
          "click",
        );
        await test.waitFor(
          () => e["approval-message"].textContent.includes("当前任务状态"),
          "latest task state",
        );
        return true;
        """,
    )

    assert result["snapshot"]["approvalMessage"] == (
        f"审批已提交，当前任务状态：{expected_label}。"
    )
    assert "等待 Worker" not in result["snapshot"]["approvalMessage"]


def test_approval_post_success_but_task_refresh_failure_keeps_success():
    approval = _approval("approval-1", "task-1", "Refresh fails")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(200, {**approval, "status": "approved"}),
            _text_response(500, "task refresh failed"),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        e["approval-list"].children[0].children[1].children[2].children[0].dispatch(
          "click",
        );
        await test.waitFor(
          () => e["approval-message"].textContent.includes("任务状态刷新失败"),
          "task refresh failure",
        );
        return true;
        """,
    )

    assert (
        result["snapshot"]["approvalMessage"]
        == "审批已提交，但任务状态刷新失败。"
    )
    assert result["snapshot"]["approvalListCount"] == 0
    assert (
        len(
            [
                call
                for call in result["calls"]
                if call["url"] == "/api/approvals/approval-1/approve"
            ]
        )
        == 1
    )


def test_approval_post_success_but_list_refresh_failure_keeps_success():
    task = _task("task-1", "project-1", "session-1", "List refresh", status="queued")
    approval = _approval("approval-1", "task-1", "List refresh")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(200, {**approval, "status": "approved"}),
            _json_response(200, task),
            _approvals_error_response(500, {"detail": "list refresh failed"}),
        ],
        """
        const e = test.elements;
        e["approval-list"].children[0].children[1].children[2].children[0].dispatch(
          "click",
        );
        await test.waitFor(
          () => e["approval-message"].textContent.includes("待审批列表刷新失败"),
          "approval list refresh failure",
        );
        return true;
        """,
    )

    assert (
        result["snapshot"]["approvalMessage"]
        == "审批已提交，但待审批列表刷新失败。"
    )
    assert result["snapshot"]["approvalListCount"] == 0


def test_approval_409_refreshes_without_reporting_success():
    updated_task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Handled elsewhere",
        status="cancelled",
    )
    approval = _approval("approval-1", "task-1", "Handled elsewhere")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(409, {"detail": "already processed"}),
            _json_response(200, updated_task),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        e["approval-list"].children[0].children[1].children[2].children[0].dispatch(
          "click",
        );
        await test.waitFor(
          () =>
            e["approval-message"].textContent.includes("审批已处理") &&
            e["approval-list"].children.length === 0,
          "conflict refresh",
        );
        return true;
        """,
    )

    assert (
        result["snapshot"]["approvalMessage"]
        == "审批已处理或任务状态已变化，正在刷新。"
    )
    assert not any(
        "已批准" in result["snapshot"]["approvalMessage"]
        or "已拒绝" in result["snapshot"]["approvalMessage"]
        for _ in [0]
    )
    assert result["snapshot"]["approvalListCount"] == 0


@pytest.mark.parametrize(
    "failure_response",
    [
        _network_error("connection dropped"),
        _json_response(503, {"detail": "service unavailable"}),
    ],
)
def test_approval_uncertainty_only_locks_that_approval(
    failure_response: dict,
):
    approvals = [
        _approval("approval-1", "task-1", "Uncertain"),
        _approval("approval-2", "task-2", "Other"),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response(approvals),
            failure_response,
        ],
        """
        const e = test.elements;
        const find = (id) =>
          e["approval-list"].children.find(
            (item) => item.dataset.approvalId === id,
          );
        find("approval-1").children[1].children[2].children[0].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("结果未确认"),
          "uncertain approval",
        );
        find("approval-1").children[1].children[2].children[0].dispatch("click");
        return {
          first: Array.from(
            find("approval-1").children[1].children[2].children,
          ).map((button) => ({
            disabled: button.disabled,
            text: button.textContent,
          })),
          other: Array.from(
            find("approval-2").children[1].children[2].children,
          ).map((button) => button.disabled),
        };
        """,
    )

    assert result["result"]["first"] == [
        {"disabled": True, "text": "结果未确认"},
        {"disabled": True, "text": "结果未确认"},
    ]
    assert result["result"]["other"] == [False, False]
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/approvals/approval-1/approve"
    ]
    assert len(posts) == 1


def test_newer_approval_refresh_wins_over_stale_response():
    stale = _approval("approval-stale", "task-stale", "Stale Approval")
    current = _approval("approval-current", "task-current", "Current Approval")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            {
                "deferred": "approvals-stale",
                "status": 200,
                "body": [stale],
                "contentType": "application/json",
            },
            _approvals_response([current]),
        ],
        """
        const e = test.elements;
        e["approval-refresh-button"].dispatch("click");
        e["approval-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["approval-list"].textContent.includes("Current Approval"),
          "newer approval refresh",
        );
        test.resolveDeferred("approvals-stale");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["approvalListCount"] == 1
    assert "Current Approval" in result["snapshot"]["approvalListText"]
    assert "Stale Approval" not in result["snapshot"]["approvalListText"]


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (_json_response(403, {"detail": "forbidden"}), "没有权限"),
        (_json_response(404, {"detail": "not found"}), "不存在"),
        (_json_response(429, {"detail": "rate limited"}), "过于频繁"),
    ],
)
def test_approval_known_errors_do_not_fake_success(
    response: dict,
    expected: str,
):
    approval = _approval("approval-1", "task-1", "Known error")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            response,
        ],
        """
        const e = test.elements;
        e["approval-list"].children[0].children[1].children[2].children[0].dispatch(
          "click",
        );
        await test.waitFor(
          () => e["approval-list"].children[0].children[1].children[2].children[0].disabled === false,
          "approval retryable after known error",
        );
        return true;
        """,
    )

    assert expected in result["snapshot"]["approvalMessage"]
    assert "已批准" not in result["snapshot"]["approvalMessage"]
    assert result["snapshot"]["approvalListCount"] == 1


def test_logout_discards_inflight_approval_response():
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([]),
            _approvals_response([]),
            {
                "deferred": "approvals-during-logout",
                "status": 200,
                "body": [_approval("approval-late", "task-late", "Late")],
                "contentType": "application/json",
            },
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["approval-refresh-button"].dispatch("click");
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        test.resolveDeferred("approvals-during-logout");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["approvalListCount"] == 0
    assert result["snapshot"]["approvalState"] == "idle"


def test_approval_completion_refreshes_selected_session_task_area():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    pending_task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Needs approval",
        status="pending_approval",
    )
    queued_task = {
        **pending_task,
        "status": "queued",
        "queued_at": "2026-12-19T12:01:00Z",
    }
    approval = _approval("approval-1", "task-1", "Needs approval")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([approval]),
            _sessions_response([session]),
            _tasks_response([pending_task]),
            _json_response(200, {**approval, "status": "approved"}),
            _json_response(200, queued_task),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-load-status"].dataset.state === "ready" &&
            e["task-list"].textContent.includes("等待审批"),
          "pending task",
        );
        e["approval-list"].children[0].children[1].children[2].children[0].dispatch(
          "click",
        );
        await test.waitFor(
          () =>
            e["approval-message"].textContent.includes("等待 Worker") &&
            e["task-list"].textContent.includes("已进入队列"),
          "task area refresh",
        );
        return true;
        """,
    )

    assert result["snapshot"]["selectedSession"] == "Research Session"
    assert result["snapshot"]["taskListCount"] == 1
    assert "已进入队列" in result["snapshot"]["taskListText"]
    assert "等待审批" not in result["snapshot"]["taskListText"]


def test_task_detail_loads_latest_taskread_and_initial_events():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    stale_task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Original Description",
        status="pending_approval",
    )
    latest_task = {
        **stale_task,
        "status": "running",
        "started_at": "2026-12-19T12:02:00Z",
    }
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([stale_task]),
            _json_response(200, latest_task),
            _json_response(200, []),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "empty",
          "task detail and events",
        );
        return true;
        """,
    )

    assert result["snapshot"]["taskDetailHidden"] is False
    assert result["snapshot"]["taskDetailState"] == "ready"
    detail = result["snapshot"]["taskDetailBodyText"]
    assert "Running" not in detail
    assert "正在执行" in detail
    assert "Original Description" in detail
    assert "项目：Research Project" in detail
    assert "会话：Research Session" in detail
    assert "Policy 风险：高风险" in detail
    assert "正在执行" in result["snapshot"]["taskListText"]
    detail_call = next(
        call for call in result["calls"] if call["url"] == "/api/tasks/task-1"
    )
    event_call = next(
        call
        for call in result["calls"]
        if call["url"].startswith("/api/tasks/task-1/events?")
    )
    assert detail_call["method"] == "GET"
    assert event_call["url"] == (
        "/api/tasks/task-1/events?after_sequence=0&limit=200"
    )


def test_task_detail_and_events_fail_independently_and_refresh_incrementally():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task("task-1", "project-1", "session-1", "Independent GET")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            _json_response(404, {"detail": "task not found"}),
            _json_response(200, [_event(1, "task.created", task_id="task-1")]),
            _json_response(200, {**task, "status": "running"}),
            _json_response(200, [_event(2, "task.started", task_id="task-1")]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "error" &&
            e["task-events-status"].dataset.state === "ready",
          "independent initial failures",
        );
        const initial = {
          detail: e["task-detail-load-status"].dataset.state,
          events: e["task-events-status"].dataset.state,
          eventCount: e["task-events-list"].children.length,
        };
        e["task-detail-refresh-button"].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-list"].children.length === 2,
          "detail retry and incremental events",
        );
        return initial;
        """,
    )

    assert result["result"] == {
        "detail": "error",
        "events": "ready",
        "eventCount": 1,
    }
    assert "正在执行" in result["snapshot"]["taskDetailBodyText"]
    assert result["snapshot"]["taskEventsCount"] == 2
    event_calls = [
        call["url"]
        for call in result["calls"]
        if "/api/tasks/task-1/events?" in call["url"]
    ]
    assert event_calls == [
        "/api/tasks/task-1/events?after_sequence=0&limit=200",
        "/api/tasks/task-1/events?after_sequence=1&limit=200",
    ]


def test_events_sort_dedupe_and_only_whitelisted_content_is_rendered():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task("task-1", "project-1", "session-1", "Events")
    captured_log = "Captured stderr line"
    duplicate_content = "duplicate-seq"
    race_events = [
        _event(
            3,
            "task.log",
            task_id="task-1",
            content=captured_log,
            metadata={
                "pid": 4242,
                "worker_id": "worker-secret",
                "native_session_id": "native-secret",
            },
        ),
        _event(1, "task.created", task_id="task-1"),
        _event(2, "turn.completed", task_id="task-1"),
        _event(4, "process.stop_confirmed", task_id="task-1"),
        _event(
            4,
            "agent.output",
            task_id="task-1",
            content=duplicate_content,
        ),
        _event(5, "process.stop_confirmed", task_id="task-1"),
        _event(
            6,
            "agent.event",
            task_id="task-1",
            content="agent-event-content-hidden",
            metadata={"worker_id": "worker-secret"},
        ),
        _event(
            7,
            "unknown.future.event",
            task_id="task-1",
            content="unknown-event-content-hidden",
            metadata={"pid": 4242},
        ),
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            _json_response(
                200,
                {
                    **task,
                    "status": "succeeded",
                    "result_summary": "stored summary",
                    "exit_code": 0,
                },
            ),
            _json_response(200, race_events),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "events loaded",
        );
        return Array.from(e["task-events-list"].children).map(
          (item) => item.children[0].children[0].textContent,
        );
        """,
    )

    assert result["result"] == ["#1", "#2", "#3", "#4", "#5", "#6", "#7"]
    text = result["snapshot"]["taskEventsText"]
    assert "任务已创建" in text
    assert "模型回合结束（不代表任务成功）" in text
    assert "已捕获日志" in text
    assert captured_log in text
    assert "Agent 输出" in text
    assert duplicate_content in text
    assert "执行进程停止已确认" in text
    assert "未知运行时事件" in text
    for hidden in (
        "4242",
        "worker-secret",
        "native-secret",
        "metadata",
        "agent-event-content-hidden",
        "unknown-event-content-hidden",
    ):
        assert hidden not in text
    assert "任务已取消" not in text
    assert "正在执行" not in text


def test_task_results_and_execution_result_fields_are_structured_and_filtered():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Structured result task",
        status="failed",
        result_summary="Persisted result summary",
        error_message="Persisted task error",
        exit_code=1,
    )
    valid_metadata = {
        "succeeded": True,
        "exit_code": 0,
        "final_answer_truncated": True,
        "final_answer_digest": "sha256:result-digest",
        "execution_id": "execution-secret",
        "job_id": "job-secret",
        "worker_id": "worker-secret",
        "unexpected": "metadata-secret",
    }
    invalid_metadata = {
        "succeeded": "yes",
        "exit_code": "0",
        "final_answer_truncated": 1,
        "final_answer_digest": 42,
        "execution_id": "invalid-execution-secret",
        "job_id": "invalid-job-secret",
    }
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [
                    _event(
                        1,
                        "task.execution_result",
                        task_id="task-1",
                        content="execution-event-content-hidden",
                        metadata=valid_metadata,
                    ),
                    _event(
                        2,
                        "task.execution_result",
                        task_id="task-1",
                        content="invalid-execution-content-hidden",
                        metadata=invalid_metadata,
                    ),
                ],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "structured task result",
        );
        const walk = (node, visit) => {
          visit(node);
          for (const child of node.children || []) {
            walk(child, visit);
          }
        };
        const firstItem = e["task-events-list"].children[0];
        const nodes = [];
        walk(firstItem, (node) => nodes.push(node));
        const technical = nodes.find(
          (node) => node.className === "technical-disclosure",
        );
        const technicalToggle = nodes.find(
          (node) => node.className.includes("technical-toggle"),
        );
        const technicalDetails = nodes.find(
          (node) => node.className === "technical-details",
        );
        const before = {
          hidden: technicalDetails.hidden,
          expanded: technicalToggle.getAttribute("aria-expanded"),
          toggleText: technicalToggle.textContent,
        };
        technicalToggle.dispatch("click");
        return {
          before,
          after: {
            hidden: technicalDetails.hidden,
            expanded: technicalToggle.getAttribute("aria-expanded"),
            toggleText: technicalToggle.textContent,
          },
          technicalPresent: Boolean(technical),
        };
        """,
    )

    detail_text = result["snapshot"]["taskDetailBodyText"]
    for expected in (
        "任务描述",
        "结果摘要",
        "Persisted result summary",
        "任务错误信息",
        "Persisted task error",
        "退出码：1",
    ):
        assert expected in detail_text
    assert "完整最终答案" not in detail_text

    event_text = result["snapshot"]["taskEventsText"]
    for expected in (
        "执行器结果：成功",
        "退出码：0",
        "最终答案被截断：是",
        "sha256:result-digest",
    ):
        assert expected in event_text
    for hidden in (
        "execution-event-content-hidden",
        "invalid-execution-content-hidden",
        "execution-secret",
        "job-secret",
        "worker-secret",
        "metadata-secret",
        "invalid-execution-secret",
        "invalid-job-secret",
    ):
        assert hidden not in event_text
    assert result["result"]["technicalPresent"] is True
    assert result["result"]["before"] == {
        "hidden": True,
        "expanded": "false",
        "toggleText": "展开技术详情",
    }
    assert result["result"]["after"] == {
        "hidden": False,
        "expanded": "true",
        "toggleText": "收起技术详情",
    }


def test_task_detail_shows_final_answer_empty_answer_and_null_summary_fallback():
    cases = (
        (
            "complete-final-answer",
            "succeeded",
            "Complete persisted answer",
            False,
            "Fallback summary must not appear",
            ["最终答案", "Complete persisted answer"],
            ["结果摘要", "Fallback summary must not appear"],
        ),
        (
            "",
            "succeeded",
            "",
            False,
            "Fallback summary must not appear",
            ["最终答案", "最终答案为空。"],
            ["结果摘要", "Fallback summary must not appear"],
        ),
        (
            None,
            "succeeded",
            None,
            False,
            "Historical summary fallback",
            ["结果摘要", "Historical summary fallback"],
            ["最终答案"],
        ),
    )
    for answer, status, persisted, truncated, summary, expected, hidden in cases:
        task = _task(
            "task-1",
            "project-1",
            "session-1",
            "Final answer task",
            status=status,
            result_summary=summary,
            final_answer=persisted,
            final_answer_truncated=truncated,
        )
        result = _run_frontend(
            [
                _authenticated_me(),
                _projects_response([]),
                _history_response([task]),
                _json_response(200, task),
                _json_response(
                    200,
                    [_event(1, "task.created", task_id="task-1")],
                ),
            ],
            """
            const e = test.elements;
            e["history-list"].children[0].children[1].dispatch("click");
            await test.waitFor(
              () =>
                e["task-detail-load-status"].dataset.state === "ready" &&
                e["task-events-status"].dataset.state === "ready",
              "task final answer",
            );
            return e["task-detail-body"].textContent;
            """,
        )
        body = result["result"]
        for item in expected:
            assert item in body
        for item in hidden:
            assert item not in body


def test_long_final_answer_is_safe_expandable_copyable_and_marks_truncation():
    answer = "<img src=x onerror=window.__xss_test__=true>" + ("A" * 1900)
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Long final answer",
        status="succeeded",
        result_summary="Summary fallback must not replace final answer",
        final_answer=answer,
        final_answer_truncated=True,
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.created", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "long final answer",
        );
        const nodes = [];
        const visit = (node) => {
          nodes.push(node);
          for (const child of node.children || []) visit(child);
        };
        visit(e["task-detail-body"]);
        const toggle = nodes.find(
          (node) =>
            node.textContent === "展开全部",
        );
        const copy = nodes.find(
          (node) =>
            node.getAttribute("aria-label") === "复制最终答案",
        );
        const content = nodes.find(
          (node) =>
            node.className === "detail-content-text" &&
            node.textContent.includes("<img"),
        );
        toggle.dispatch("click");
        copy.dispatch("click");
        await test.waitFor(
          () => test.clipboardCalls.length === 1,
          "final answer copy",
        );
        return {
          body: e["task-detail-body"].textContent,
          collapsed: content.dataset.collapsed,
          expanded: toggle.getAttribute("aria-expanded"),
          clipboard: test.clipboardCalls[0],
          xss: Boolean(window.__xss_test__),
        };
        """,
    )
    payload = result["result"]
    assert answer in payload["body"]
    assert "Summary fallback must not replace final answer" not in payload["body"]
    assert (
        "Final answer was truncated; the displayed content is incomplete."
        in payload["body"]
    )
    assert payload["collapsed"] == "false"
    assert payload["expanded"] == "true"
    assert payload["clipboard"] == answer
    assert payload["xss"] is False


def test_multiple_validation_reports_render_known_statuses_and_ignore_invalid_fields():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Validation reports",
        status="failed",
        error_message="Persisted validation failure reason",
    )
    content = "validation-event-content-hidden"
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [
                    _event(
                        1,
                        "task.validation_report",
                        task_id="task-1",
                        content=content,
                        metadata={
                            "validator_version": "r5-1",
                            "validation_status": "passed",
                            "error_code": None,
                            "answer_digest": "sha256:answer-digest",
                            "rule_results": [
                                {
                                    "id": "rule-passed",
                                    "status": "passed",
                                    "reason": None,
                                },
                                {
                                    "id": "rule-failed",
                                    "status": "failed",
                                    "reason": "missing expected text",
                                },
                                {
                                    "id": "rule-error",
                                    "status": "error",
                                    "reason": "filesystem unavailable",
                                },
                                {
                                    "id": "rule-unknown",
                                    "status": "mystery",
                                    "reason": None,
                                },
                                {"id": 7, "status": "passed"},
                                {"id": "bad-status", "status": 1},
                                {
                                    "id": "bad-reason",
                                    "status": "failed",
                                    "reason": {"secret": "rule-metadata-secret"},
                                },
                            ],
                            "reason": "report-level-reason-not-in-metadata",
                            "worker_id": "worker-secret",
                        },
                    ),
                    _event(
                        2,
                        "task.validation_report",
                        task_id="task-1",
                        metadata={
                            "validator_version": "r5-1",
                            "validation_status": "failed",
                            "rule_results": "not-an-array",
                            "internal": "metadata-secret",
                        },
                    ),
                    _event(
                        3,
                        "task.validation_report",
                        task_id="task-1",
                        metadata={
                            "validation_status": "error",
                            "error_code": "validator_error",
                            "rule_results": [],
                        },
                    ),
                    _event(
                        4,
                        "task.validation_report",
                        task_id="task-1",
                        metadata={"validation_status": "mystery"},
                    ),
                ],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "validation reports",
        );
        const nodes = [];
        const visit = (node) => {
          nodes.push(node);
          for (const child of node.children || []) {
            visit(child);
          }
        };
        visit(e["task-events-list"]);
        return {
          reportCount: nodes.filter(
            (node) =>
              node.className.includes("validation-report-details"),
          ).length,
          ruleCount: nodes.filter(
            (node) => node.className === "validation-rule-item",
          ).length,
          digestHidden: nodes.find(
            (node) => node.className === "technical-details",
          ).hidden,
        };
        """,
    )

    text = result["snapshot"]["taskEventsText"]
    for expected in (
        "r5-1",
        "通过（passed）",
        "未通过（failed）",
        "验证错误（error）",
        "未识别状态",
        "rule-passed",
        "rule-failed",
        "missing expected text",
        "rule-error",
        "filesystem unavailable",
        "rule-unknown",
        "validator_error",
        "sha256:answer-digest",
        "Persisted validation failure reason",
    ):
        assert expected in (
            result["snapshot"]["taskDetailBodyText"]
            + " "
            + text
        )
    assert result["result"] == {
        "reportCount": 4,
        "ruleCount": 4,
        "digestHidden": True,
    }
    for hidden in (
        content,
        "mystery",
        "report-level-reason-not-in-metadata",
        "worker-secret",
        "metadata-secret",
        "rule-metadata-secret",
        "invalid-status",
    ):
        assert hidden not in text


def test_event_content_is_safe_text_and_invalid_content_types_are_ignored():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Output content types",
        status="running",
    )
    html_like = "<img src=x onerror=window.__xss_test__=true>"
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [
                    _event(
                        1,
                        "task.log",
                        task_id="task-1",
                        content=html_like,
                        metadata={"worker_id": "hidden-worker"},
                    ),
                    _event(
                        2,
                        "agent.output",
                        task_id="task-1",
                        content=12345,
                    ),
                    _event(
                        3,
                        "task.error",
                        task_id="task-1",
                        content={"text": "hidden-object-content"},
                    ),
                    _event(
                        4,
                        "task.log",
                        task_id="task-1",
                        content=["hidden-list-content"],
                    ),
                    _event(
                        5,
                        "agent.output",
                        task_id="task-1",
                        content="   ",
                    ),
                ],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "event content types",
        );
        const nodes = [];
        const visit = (node) => {
          nodes.push(node);
          for (const child of node.children || []) {
            visit(child);
          }
        };
        visit(e["task-events-list"]);
        return {
          contentNodes: nodes.filter(
            (node) => node.className.includes("captured-output-content"),
          ).length,
          hasInnerHtml:
            "innerHTML" in e["task-events-list"] ||
            nodes.some((node) => "innerHTML" in node),
        };
        """,
    )

    text = result["snapshot"]["taskEventsText"]
    assert html_like in text
    assert result["result"] == {
        "contentNodes": 1,
        "hasInnerHtml": False,
    }
    for hidden in (
        "12345",
        "hidden-object-content",
        "hidden-list-content",
        "hidden-worker",
    ):
        assert hidden not in text


def test_long_text_folds_expands_and_visible_content_can_be_copied():
    description = "\n".join(f"description line {index}" for index in range(20))
    long_log = (
        "https://example.invalid/"
        + ("continuous-path-segment-" * 90)
        + "\nsecond line"
    )
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        description,
        status="failed",
        result_summary="Copyable result summary",
        error_message="Copyable task error",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [
                    _event(
                        1,
                        "task.log",
                        task_id="task-1",
                        content=long_log,
                        metadata={"worker_id": "copy-hidden-metadata"},
                    ),
                    _event(
                        2,
                        "agent.output",
                        task_id="task-1",
                        content="Copyable agent output",
                    ),
                ],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "long text and copy",
        );
        const nodes = [];
        const visit = (node) => {
          nodes.push(node);
          for (const child of node.children || []) {
            visit(child);
          }
        };
        visit(e["task-detail-body"]);
        visit(e["task-events-list"]);
        const toggles = nodes.filter(
          (node) => node.className.includes("text-toggle-button"),
        );
        const collapsedBefore = nodes.filter(
          (node) => node.dataset.collapsed === "true",
        ).length;
        toggles[0].dispatch("click");
        const expanded = {
          aria: toggles[0].getAttribute("aria-expanded"),
          text: toggles[0].textContent,
          collapsed: nodes.filter(
            (node) => node.dataset.collapsed === "true",
          ).length,
        };
        toggles[0].dispatch("click");
        const collapsedAgain = {
          aria: toggles[0].getAttribute("aria-expanded"),
          text: toggles[0].textContent,
          collapsed: nodes.filter(
            (node) => node.dataset.collapsed === "true",
          ).length,
        };
        for (const label of [
          "复制结果摘要",
          "复制任务错误信息",
          "复制已捕获日志",
          "复制Agent 输出",
        ]) {
          const button = nodes.find(
            (node) =>
              node.className.includes("copy-button") &&
              node.getAttribute("aria-label") === label,
          );
          const priorCalls = test.clipboardCalls.length;
          button.dispatch("click");
          await test.waitFor(
            () =>
              test.clipboardCalls.length === priorCalls + 1 &&
              e["task-detail-content-message"].dataset.tone === "success",
            label,
          );
        }
        return {
          toggleCount: toggles.length,
          collapsedBefore,
          expanded,
          collapsedAgain,
          clipboardCalls: test.clipboardCalls.slice(),
          feedback: e["task-detail-content-message"].textContent,
          feedbackTone: e["task-detail-content-message"].dataset.tone,
        };
        """,
    )

    assert result["result"]["toggleCount"] == 2
    assert result["result"]["collapsedBefore"] == 2
    assert result["result"]["expanded"] == {
        "aria": "true",
        "text": "收起",
        "collapsed": 1,
    }
    assert result["result"]["collapsedAgain"] == {
        "aria": "false",
        "text": "展开全部",
        "collapsed": 2,
    }
    assert result["result"]["clipboardCalls"] == [
        "Copyable result summary",
        "Copyable task error",
        long_log,
        "Copyable agent output",
    ]
    assert result["result"]["feedback"] == "已复制Agent 输出。"
    assert result["result"]["feedbackTone"] == "success"
    assert long_log in result["snapshot"]["taskEventsText"]
    assert "copy-hidden-metadata" not in result["snapshot"]["taskEventsText"]


@pytest.mark.parametrize(
    ("clipboard_mode", "expected_message", "expected_calls"),
    [
        (
            "unavailable",
            "当前浏览器不支持自动复制，请手动选择文本复制。",
            0,
        ),
        ("reject", "复制失败，请手动选择文本复制。", 1),
    ],
)
def test_copy_failures_never_report_success(
    clipboard_mode: str,
    expected_message: str,
    expected_calls: int,
):
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Copy failure",
        status="succeeded",
        result_summary="Must not claim copy success",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "copy failure task",
        );
        const nodes = [];
        const visit = (node) => {
          nodes.push(node);
          for (const child of node.children || []) {
            visit(child);
          }
        };
        visit(e["task-detail-body"]);
        visit(e["task-events-list"]);
        const button = nodes.find(
          (node) =>
            node.className.includes("copy-button") &&
            node.getAttribute("aria-label") === "复制结果摘要",
        );
        button.dispatch("click");
        await test.waitFor(
          () => e["task-detail-content-message"].textContent.length > 0,
          "copy feedback",
        );
        return {
          message: e["task-detail-content-message"].textContent,
          tone: e["task-detail-content-message"].dataset.tone,
          calls: test.clipboardCalls.length,
        };
        """,
        clipboard_mode=clipboard_mode,
    )

    assert result["result"] == {
        "message": expected_message,
        "tone": "error",
        "calls": expected_calls,
    }
    assert "已复制" not in result["result"]["message"]


def test_running_task_polls_after_three_seconds_and_advances_event_cursor():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Running poll task",
        status="running",
    )
    refreshed = {**task, "status": "queued"}
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _json_response(200, refreshed),
            _json_response(
                200,
                [_event(2, "task.queued", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "running task loaded",
        );
        const before = {
          calls: test.calls.length,
          timers: test.pendingTimerCount(),
        };
        await test.advanceTime(2999);
        const beforeDeadline = test.calls.length;
        await test.advanceTime(1);
        await test.waitFor(
          () => e["task-events-list"].children.length === 2,
          "first automatic refresh",
        );
        return {
          before,
          beforeDeadline,
          afterCalls: test.calls.length,
          timers: test.pendingTimerCount(),
          historyText: e["history-list"].textContent,
          urls: test.calls
            .slice(before.calls)
            .map((call) => call.url)
            .filter((url) => url.startsWith("/api/tasks/task-1")),
        };
        """,
    )

    assert result["result"]["before"]["timers"] == 1
    assert result["result"]["beforeDeadline"] == result["result"]["before"]["calls"]
    assert result["result"]["afterCalls"] > result["result"]["before"]["calls"]
    assert result["result"]["timers"] == 1
    assert "已进入队列" in result["result"]["historyText"]
    assert result["result"]["urls"] == [
        "/api/tasks/task-1",
        "/api/tasks/task-1/events?after_sequence=1&limit=200",
    ]


def test_poll_cycle_is_single_flight_and_manual_refresh_reuses_it():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Single flight",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _deferred_json_response("poll-detail", 200, task),
            _json_response(
                200,
                [_event(2, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "initial detail",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => test.calls.some((call) => call.url === "/api/tasks/task-1") &&
            e["task-detail-refresh-button"].disabled,
          "deferred poll",
        );
        const inFlightDetails = test.calls.filter(
          (call) => call.url === "/api/tasks/task-1",
        ).length;
        const loadMoreDisabled =
          e["task-events-load-more-button"].disabled;
        await test.advanceTime(6000);
        e["task-detail-refresh-button"].dispatch("click");
        await test.sleep(0);
        const whileBlocked = test.calls.filter(
          (call) => call.url === "/api/tasks/task-1",
        ).length;
        test.resolveDeferred("poll-detail");
        await test.waitFor(
          () => e["task-events-list"].children.length === 2,
          "shared refresh completion",
        );
        return {
          inFlightDetails,
          loadMoreDisabled,
          whileBlocked,
          totalDetails: test.calls.filter(
            (call) => call.url === "/api/tasks/task-1",
          ).length,
          timers: test.pendingTimerCount(),
        };
        """,
    )

    assert result["result"] == {
        "inFlightDetails": 2,
        "loadMoreDisabled": True,
        "whileBlocked": 2,
        "totalDetails": 2,
        "timers": 1,
    }


def test_hidden_page_pauses_timer_and_visible_page_refreshes_immediately():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Visibility task",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "visibility task",
        );
        const activeTimerCount = test.pendingTimerCount();
        test.setVisibility("hidden");
        const hiddenTimerCount = test.pendingTimerCount();
        const callsBeforeAdvance = test.calls.length;
        await test.advanceTime(9000);
        const callsWhileHidden = test.calls.length;
        test.setVisibility("visible");
        await test.waitFor(
          () => e["task-events-list"].children.length === 1,
          "visible immediate refresh",
        );
        return {
          activeTimerCount,
          hiddenTimerCount,
          callsBeforeAdvance,
          callsWhileHidden,
          resumedCalls: test.calls.length,
          timers: test.pendingTimerCount(),
        };
        """,
    )

    assert result["result"]["activeTimerCount"] == 1
    assert result["result"]["hiddenTimerCount"] == 0
    assert result["result"]["callsWhileHidden"] == result["result"]["callsBeforeAdvance"]
    assert result["result"]["resumedCalls"] > result["result"]["callsBeforeAdvance"]
    assert result["result"]["timers"] == 1


def test_hidden_during_refresh_suppresses_followup_event_request_and_reschedules():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Hidden in flight",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _deferred_json_response("hidden-detail", 200, task),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "hidden task",
        );
        await test.advanceTime(3000);
        test.setVisibility("hidden");
        test.resolveDeferred("hidden-detail");
        await test.waitFor(
          () => !e["task-detail-refresh-button"].disabled,
          "hidden refresh completion",
        );
        const beforeVisible = {
          timers: test.pendingTimerCount(),
          eventCalls: test.calls.filter(
            (call) => call.url.includes("/events?"),
          ).length,
        };
        test.setVisibility("visible");
        await test.waitFor(
          () => e["task-events-list"].children.length === 1,
          "visible followup",
        );
        return {
          beforeVisible,
          afterVisibleTimers: test.pendingTimerCount(),
          eventCalls: test.calls.filter(
            (call) => call.url.includes("/events?"),
          ).length,
        };
        """,
    )

    assert result["result"]["beforeVisible"] == {
        "timers": 0,
        "eventCalls": 1,
    }
    assert result["result"]["afterVisibleTimers"] == 1
    assert result["result"]["eventCalls"] == 2


def test_close_clears_timer_and_reopening_does_not_duplicate_timers_or_listeners():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Close cleanup",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _json_response(200, task),
            _json_response(200, []),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "first open",
        );
        const firstTimer = test.pendingTimerCount();
        e["task-detail-close-button"].dispatch("click");
        const closedTimer = test.pendingTimerCount();
        const callsAfterClose = test.calls.length;
        await test.advanceTime(9000);
        const callsAfterHiddenWait = test.calls.length;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "second open",
        );
        return {
          firstTimer,
          closedTimer,
          callsAfterClose,
          callsAfterHiddenWait,
          reopenedTimers: test.pendingTimerCount(),
          listeners: test.visibilityListenerCount(),
        };
        """,
    )

    assert result["result"]["firstTimer"] == 1
    assert result["result"]["closedTimer"] == 0
    assert result["result"]["callsAfterHiddenWait"] == result["result"]["callsAfterClose"]
    assert result["result"]["reopenedTimers"] == 1
    assert result["result"]["listeners"] == 1


def test_switching_task_clears_old_timer_and_late_response_cannot_overwrite_new_task():
    task_a = _task(
        "task-a",
        "project-1",
        "session-1",
        "Task A",
        status="running",
    )
    task_b = _task(
        "task-b",
        "project-1",
        "session-1",
        "Task B",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task_a, task_b]),
            _json_response(200, task_a),
            _json_response(200, []),
            _deferred_json_response("late-task-a", 200, task_a),
            _json_response(200, task_b),
            _json_response(200, []),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "task a",
        );
        await test.advanceTime(3000);
        e["history-list"].children[1].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-body"].textContent.includes("Task B"),
          "task b",
        );
        test.resolveDeferred("late-task-a");
        await test.sleep(0);
        await test.sleep(0);
        return {
          detail: e["task-detail-body"].textContent,
          timers: test.pendingTimerCount(),
          taskAEvents: test.calls.filter(
            (call) => call.url.includes("/task-a/events?"),
          ).length,
        };
        """,
    )

    assert "Task B" in result["result"]["detail"]
    assert "Task A" not in result["result"]["detail"]
    assert result["result"]["taskAEvents"] == 1
    assert result["result"]["timers"] == 1


def test_logout_clears_timer_and_stops_future_automatic_requests():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Logout cleanup",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "logout task",
        );
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        const timerAfterLogout = test.pendingTimerCount();
        const callsAfterLogout = test.calls.length;
        await test.advanceTime(9000);
        return {
          timerAfterLogout,
          callsAfterWait: test.calls.length - callsAfterLogout,
        };
        """,
    )

    assert result["result"] == {"timerAfterLogout": 0, "callsAfterWait": 0}


def test_poll_401_clears_authentication_and_stops_timer():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Expired poll",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _json_response(401, {"detail": "Authentication required"}),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "expired task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "poll 401",
        );
        const timers = test.pendingTimerCount();
        const calls = test.calls.length;
        await test.advanceTime(9000);
        return {
          timers,
          callsAfterWait: test.calls.length - calls,
          detailHidden: e["task-detail-section"].hidden,
        };
        """,
    )

    assert result["result"] == {
        "timers": 0,
        "callsAfterWait": 0,
        "detailHidden": True,
    }


@pytest.mark.parametrize(
    "terminal_status",
    ["succeeded", "failed", "cancelled", "timed_out", "interrupted"],
)
def test_all_terminal_states_stop_task_polling_after_final_events(terminal_status: str):
    running = _task(
        "task-1",
        "project-1",
        "session-1",
        "Terminal poll",
        status="running",
    )
    terminal = {**running, "status": terminal_status}
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([running]),
            _json_response(200, running),
            _json_response(200, []),
            _json_response(200, terminal),
            _json_response(
                200,
                [_event(1, f"task.{terminal_status}", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "terminal task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-events-list"].children.length === 1,
          "terminal final events",
        );
        const timers = test.pendingTimerCount();
        const calls = test.calls.length;
        await test.advanceTime(9000);
        return { timers, callsAfterWait: test.calls.length - calls };
        """,
    )

    assert result["result"] == {"timers": 0, "callsAfterWait": 0}


def test_terminal_event_catchup_is_capped_at_five_pages_then_stops():
    running = _task(
        "task-1",
        "project-1",
        "session-1",
        "Five page catchup",
        status="running",
    )
    succeeded = {**running, "status": "succeeded", "result_summary": "done"}
    event_pages = []
    for page_index in range(5):
        start = page_index * 200 + 2
        event_pages.append(
            _json_response(
                200,
                [
                    _event(
                        sequence,
                        "task.progress",
                        task_id="task-1",
                    )
                    for sequence in range(start, start + 200)
                ],
            )
        )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([running]),
            _json_response(200, running),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _json_response(200, succeeded),
            *event_pages,
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "catchup task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-events-list"].children.length === 1001,
          "bounded terminal catchup",
        );
        const timers = test.pendingTimerCount();
        const calls = test.calls.length;
        await test.advanceTime(9000);
        return {
          timers,
          callsAfterWait: test.calls.length - calls,
          eventUrls: test.calls
            .map((call) => call.url)
            .filter((url) => url.includes("/events?")),
        };
        """,
    )

    assert result["result"]["timers"] == 0
    assert result["result"]["callsAfterWait"] == 0
    assert result["result"]["eventUrls"] == [
        "/api/tasks/task-1/events?after_sequence=0&limit=200",
        "/api/tasks/task-1/events?after_sequence=1&limit=200",
        "/api/tasks/task-1/events?after_sequence=201&limit=200",
        "/api/tasks/task-1/events?after_sequence=401&limit=200",
        "/api/tasks/task-1/events?after_sequence=601&limit=200",
        "/api/tasks/task-1/events?after_sequence=801&limit=200",
    ]


def test_terminal_event_failure_retries_only_events_and_stops_after_success():
    running = _task(
        "task-1",
        "project-1",
        "session-1",
        "Terminal retry",
        status="running",
    )
    succeeded = {**running, "status": "succeeded"}
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([running]),
            _json_response(200, running),
            _json_response(200, []),
            _json_response(200, succeeded),
            _network_error("events temporarily unavailable"),
            _json_response(
                200,
                [_event(1, "task.succeeded", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "terminal retry task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-detail-body"].textContent.includes("执行成功"),
          "terminal detail observed",
        );
        const afterFailure = {
          timers: test.pendingTimerCount(),
          detailCalls: test.calls.filter(
            (call) => call.url === "/api/tasks/task-1",
          ).length,
        };
        await test.advanceTime(6000);
        await test.waitFor(
          () => e["task-events-list"].children.length === 1,
          "event-only retry",
        );
        return {
          afterFailure,
          afterRetry: {
            timers: test.pendingTimerCount(),
            detailCalls: test.calls.filter(
              (call) => call.url === "/api/tasks/task-1",
            ).length,
            eventCalls: test.calls.filter(
              (call) => call.url.includes("/events?"),
            ).length,
          },
        };
        """,
    )

    assert result["result"]["afterFailure"] == {
        "timers": 1,
        "detailCalls": 2,
    }
    assert result["result"]["afterRetry"] == {
        "timers": 0,
        "detailCalls": 2,
        "eventCalls": 3,
    }


def test_terminal_event_retry_limit_is_finite_and_requests_manual_refresh():
    running = _task(
        "task-1",
        "project-1",
        "session-1",
        "Terminal retry limit",
        status="running",
    )
    succeeded = {**running, "status": "succeeded"}
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([running]),
            _json_response(200, running),
            _json_response(200, []),
            _json_response(200, succeeded),
            _network_error("first event failure"),
            _network_error("second event failure"),
            _network_error("third event failure"),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "retry limit task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-detail-body"].textContent.includes("执行成功"),
          "terminal detail",
        );
        const retryTimers = [];
        for (let index = 0; index < 2; index += 1) {
          await test.advanceTime(6000);
          retryTimers.push(test.pendingTimerCount());
        }
        await test.waitFor(
          () => e["task-events-message"].textContent.includes("手动刷新"),
          "manual refresh guidance",
        );
        return {
          retryTimers,
          finalTimers: test.pendingTimerCount(),
          detailCalls: test.calls.filter(
            (call) => call.url === "/api/tasks/task-1",
          ).length,
          eventCalls: test.calls.filter(
            (call) => call.url.includes("/events?"),
          ).length,
        };
        """,
    )

    assert result["result"]["retryTimers"] == [1, 0]
    assert result["result"]["finalTimers"] == 0
    assert result["result"]["detailCalls"] == 2
    assert result["result"]["eventCalls"] == 4


def test_network_failure_preserves_detail_and_retries_after_six_seconds():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Network retry",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _network_error("offline"),
            _json_response(200, []),
            _json_response(200, task),
            _json_response(
                200,
                [_event(2, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "network task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-detail-message"].textContent.includes("刷新失败"),
          "transient failure",
        );
        const afterFailure = {
          detail: e["task-detail-body"].textContent,
          timers: test.pendingTimerCount(),
        };
        await test.advanceTime(5999);
        const beforeRetry = test.calls.filter(
          (call) => call.url === "/api/tasks/task-1",
        ).length;
        await test.advanceTime(1);
        await test.waitFor(
          () => e["task-events-list"].children.length === 2,
          "network retry",
        );
        return {
          afterFailure,
          beforeRetry,
          afterRetry: test.calls.filter(
            (call) => call.url === "/api/tasks/task-1",
          ).length,
          timers: test.pendingTimerCount(),
        };
        """,
    )

    assert "Network retry" in result["result"]["afterFailure"]["detail"]
    assert result["result"]["afterFailure"]["timers"] == 1
    assert result["result"]["beforeRetry"] == 2
    assert result["result"]["afterRetry"] == 3
    assert result["result"]["timers"] == 1


@pytest.mark.parametrize("error_status", [403, 404])
def test_poll_403_or_404_stops_automatic_refresh(error_status: int):
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Access lost",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _json_response(error_status, {"detail": "unavailable"}),
            _json_response(error_status, {"detail": "unavailable"}),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "protected task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-detail-message"].textContent.includes("刷新失败"),
          "protected refresh failure",
        );
        const timers = test.pendingTimerCount();
        const calls = test.calls.length;
        await test.advanceTime(9000);
        return { timers, callsAfterWait: test.calls.length - calls };
        """,
    )

    assert result["result"] == {"timers": 0, "callsAfterWait": 0}


@pytest.mark.parametrize("event_error_status", [403, 404])
def test_event_403_or_404_stops_nonterminal_auto_refresh_and_preserves_data(
    event_error_status: int,
):
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Event access lost",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _json_response(200, task),
            _json_response(
                event_error_status,
                {"detail": "event access lost"},
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "event access task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-events-message"].textContent.includes("事件加载失败"),
          "event access failure",
        );
        const afterFailure = {
          timers: test.pendingTimerCount(),
          calls: test.calls.length,
          detail: e["task-detail-body"].textContent,
          eventCount: e["task-events-list"].children.length,
        };
        await test.advanceTime(6000);
        return {
          afterFailure,
          afterWait: {
            timers: test.pendingTimerCount(),
            calls: test.calls.length,
            detail: e["task-detail-body"].textContent,
            eventCount: e["task-events-list"].children.length,
          },
        };
        """,
    )

    assert result["result"]["afterFailure"]["timers"] == 0
    assert result["result"]["afterFailure"]["calls"] == result["result"]["afterWait"]["calls"]
    assert "Event access lost" in result["result"]["afterFailure"]["detail"]
    assert "正在执行" in result["result"]["afterFailure"]["detail"]
    assert result["result"]["afterFailure"]["eventCount"] == 1
    assert result["result"]["afterWait"] == result["result"]["afterFailure"]


@pytest.mark.parametrize("failure_kind", ["network", "server"])
def test_event_transient_failure_retries_after_six_seconds_and_recovers_three_seconds(
    failure_kind: str,
):
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Event transient failure",
        status="running",
    )
    event_failure = (
        _network_error("events offline")
        if failure_kind == "network"
        else _json_response(503, {"detail": "events unavailable"})
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _json_response(200, task),
            event_failure,
            _json_response(200, task),
            _json_response(
                200,
                [_event(2, "task.progress", task_id="task-1")],
            ),
            _json_response(200, task),
            _json_response(
                200,
                [_event(3, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "transient event task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-events-message"].textContent.includes("事件加载失败"),
          "transient event failure",
        );
        const afterFailure = {
          timers: test.pendingTimerCount(),
          calls: test.calls.length,
        };
        await test.advanceTime(5999);
        const beforeRetry = test.calls.length;
        await test.advanceTime(1);
        await test.waitFor(
          () => e["task-events-list"].children.length === 2,
          "event retry success",
        );
        const afterRecovery = {
          timers: test.pendingTimerCount(),
          calls: test.calls.length,
        };
        await test.advanceTime(2999);
        const beforeNormalTick = test.calls.length;
        await test.advanceTime(1);
        await test.waitFor(
          () => e["task-events-list"].children.length === 3,
          "normal interval recovery",
        );
        return {
          afterFailure,
          beforeRetry,
          afterRecovery,
          beforeNormalTick,
          finalTimers: test.pendingTimerCount(),
        };
        """,
    )

    assert result["result"]["afterFailure"]["timers"] == 1
    assert result["result"]["beforeRetry"] == result["result"]["afterFailure"]["calls"]
    assert result["result"]["afterRecovery"]["calls"] > result["result"]["afterFailure"]["calls"]
    assert result["result"]["afterRecovery"]["timers"] == 1
    assert result["result"]["beforeNormalTick"] == result["result"]["afterRecovery"]["calls"]
    assert result["result"]["finalTimers"] == 1


def test_visible_while_request_in_flight_does_not_start_second_request():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Visible in flight",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _deferred_json_response("visible-inflight-detail", 200, task),
            _json_response(
                200,
                [_event(1, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "visible in-flight task",
        );
        await test.advanceTime(3000);
        const whileInFlight = test.calls.length;
        test.setVisibility("hidden");
        test.setVisibility("visible");
        await test.advanceTime(6000);
        const beforeRelease = test.calls.length;
        const timersBeforeRelease = test.pendingTimerCount();
        test.resolveDeferred("visible-inflight-detail");
        await test.waitFor(
          () => e["task-events-list"].children.length === 1,
          "original in-flight completion",
        );
        return {
          whileInFlight,
          beforeRelease,
          timersBeforeRelease,
          finalTimers: test.pendingTimerCount(),
          eventCount: e["task-events-list"].children.length,
        };
        """,
    )

    assert result["result"]["beforeRelease"] == result["result"]["whileInFlight"]
    assert result["result"]["timersBeforeRelease"] == 0
    assert result["result"]["finalTimers"] == 1
    assert result["result"]["eventCount"] == 1


def test_unknown_task_status_stops_automatic_refresh():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Unknown state",
        status="running",
    )
    unknown = {**task, "status": "future_unknown_state"}
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(200, []),
            _json_response(200, unknown),
            _json_response(200, []),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "unknown task",
        );
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-detail-body"].textContent.includes("未知状态"),
          "unknown status observed",
        );
        const timers = test.pendingTimerCount();
        const calls = test.calls.length;
        await test.advanceTime(9000);
        return { timers, callsAfterWait: test.calls.length - calls };
        """,
    )

    assert result["result"] == {"timers": 0, "callsAfterWait": 0}


def test_cancel_post_blocks_auto_tick_and_running_task_continues_polling():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Cancel running",
        status="running",
    )
    cancel_requested = {
        **task,
        "status": "running",
    }
    result = _run_frontend(
        [
            _authenticated_me("csrf-cancel"),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _deferred_json_response("cancel-post", 200, cancel_requested),
            _json_response(200, cancel_requested),
            _json_response(
                200,
                [
                    _event(
                        2,
                        "task.cancel_requested",
                        task_id="task-1",
                    )
                ],
            ),
            _json_response(200, cancel_requested),
            _json_response(
                200,
                [_event(3, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "cancel task",
        );
        e["task-cancel-button"].dispatch("click");
        e["task-cancel-confirm-button"].dispatch("click");
        await test.waitFor(
          () => test.calls.some(
            (call) => call.url === "/api/tasks/task-1/cancel",
          ),
          "cancel post started",
        );
        const callsWhilePosting = test.calls.length;
        await test.advanceTime(9000);
        const callsAfterPostingWait = test.calls.length;
        test.resolveDeferred("cancel-post");
        await test.waitFor(
          () => e["task-events-list"].children.length === 2,
          "cancel refresh",
        );
        const immediatelyAfterCancel = {
          status: e["task-detail-body"].textContent,
          message: e["task-cancel-message"].textContent,
          timers: test.pendingTimerCount(),
        };
        await test.advanceTime(3000);
        await test.waitFor(
          () => e["task-events-list"].children.length === 3,
          "continued running poll",
        );
        return {
          callsWhilePosting,
          callsAfterPostingWait,
          immediatelyAfterCancel,
          finalTimers: test.pendingTimerCount(),
          postCount: test.calls.filter(
            (call) =>
              call.method === "POST" &&
              call.url === "/api/tasks/task-1/cancel",
          ).length,
        };
        """,
    )

    assert result["result"]["callsAfterPostingWait"] == result["result"]["callsWhilePosting"]
    assert "正在执行" in result["result"]["immediatelyAfterCancel"]["status"]
    assert "任务已取消" not in result["result"]["immediatelyAfterCancel"]["message"]
    assert result["result"]["immediatelyAfterCancel"]["timers"] == 1
    assert result["result"]["finalTimers"] == 1
    assert result["result"]["postCount"] == 1


def test_event_load_more_blocks_auto_tick_and_resumes_scheduling_after_completion():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Paged events",
        status="running",
    )
    pages = []
    for page_index in range(5):
        start = page_index * 200 + 1
        pages.append(
            _json_response(
                200,
                [
                    _event(sequence, "task.progress", task_id="task-1")
                    for sequence in range(start, start + 200)
                ],
            )
        )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _history_response([task]),
            _json_response(200, task),
            *pages,
            _deferred_json_response(
                "load-more-events",
                200,
                [_event(1001, "task.progress", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-events-list"].children.length === 1000,
          "initial event pages",
        );
        const detailCallsBefore = test.calls.filter(
          (call) => call.url === "/api/tasks/task-1",
        ).length;
        e["task-events-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["task-events-load-more-button"].disabled,
          "load more in flight",
        );
        await test.advanceTime(6000);
        const whileLoadingMore = {
          detailCalls: test.calls.filter(
            (call) => call.url === "/api/tasks/task-1",
          ).length,
          timers: test.pendingTimerCount(),
        };
        test.resolveDeferred("load-more-events");
        await test.waitFor(
          () => e["task-events-list"].children.length === 1001,
          "load more completion",
        );
        return {
          detailCallsBefore,
          whileLoadingMore,
          afterCompletionTimers: test.pendingTimerCount(),
        };
        """,
    )

    assert result["result"]["detailCallsBefore"] == 1
    assert result["result"]["whileLoadingMore"] == {
        "detailCalls": 1,
        "timers": 0,
    }
    assert result["result"]["afterCompletionTimers"] == 1


def test_event_initial_catchup_is_capped_and_load_more_continues_from_last_sequence():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task("task-1", "project-1", "session-1", "Many events")
    pages = []
    for page_index in range(5):
        start = page_index * 200 + 1
        pages.append(
            _json_response(
                200,
                [
                    _event(
                        sequence,
                        "task.progress",
                        task_id="task-1",
                    )
                    for sequence in range(start, start + 200)
                ],
            )
        )
    pages.append(
        _json_response(
            200,
            [_event(1001, "task.cancelled", task_id="task-1")],
        )
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            _json_response(200, task),
            *pages,
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-events-list"].children.length === 1000,
          "capped event catchup",
        );
        const capped = {
          count: e["task-events-list"].children.length,
          loadMoreHidden: e["task-events-load-more-button"].hidden,
        };
        e["task-events-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["task-events-list"].children.length === 1001,
          "load more event",
        );
        return capped;
        """,
    )

    assert result["result"] == {"count": 1000, "loadMoreHidden": False}
    assert result["snapshot"]["taskEventsCount"] == 1001
    event_calls = [
        call["url"]
        for call in result["calls"]
        if "/api/tasks/task-1/events?" in call["url"]
    ]
    assert event_calls == [
        "/api/tasks/task-1/events?after_sequence=0&limit=200",
        "/api/tasks/task-1/events?after_sequence=200&limit=200",
        "/api/tasks/task-1/events?after_sequence=400&limit=200",
        "/api/tasks/task-1/events?after_sequence=600&limit=200",
        "/api/tasks/task-1/events?after_sequence=800&limit=200",
        "/api/tasks/task-1/events?after_sequence=1000&limit=200",
    ]


def test_pending_task_cancel_requires_confirmation_then_shows_cancelled():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    pending_task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Cancel pending",
        status="pending_approval",
    )
    cancelled_task = {**pending_task, "status": "cancelled"}
    approval = _approval("approval-1", "task-1", "Cancel pending")
    result = _run_frontend(
        [
            _authenticated_me("csrf-cancel"),
            _projects_response([project]),
            _approvals_response([approval]),
            _sessions_response([session]),
            _tasks_response([pending_task]),
            _json_response(200, pending_task),
            _json_response(
                200,
                [
                    _event(1, "task.created", task_id="task-1"),
                    _event(2, "task.approval_requested", task_id="task-1"),
                ],
            ),
            _json_response(200, cancelled_task),
            _json_response(200, cancelled_task),
            _json_response(
                200,
                [_event(3, "task.cancelled", task_id="task-1")],
            ),
            _approvals_response([]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "task detail",
        );
        const beforeCancelCalls = test.calls.length;
        e["task-cancel-button"].dispatch("click");
        const confirmation = {
          hidden: e["task-cancel-confirmation"].hidden,
          noPost: !test.calls.some((call) => call.url.endsWith("/cancel")),
          callsDelta: test.calls.length - beforeCancelCalls,
        };
        e["task-cancel-confirm-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent === "任务已取消。",
          "pending cancel completion",
        );
        return confirmation;
        """,
    )

    assert result["result"] == {
        "hidden": False,
        "noPost": True,
        "callsDelta": 0,
    }
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/tasks/task-1/cancel"
    ]
    assert len(posts) == 1
    assert posts[0]["method"] == "POST"
    assert posts[0]["body"] is None
    assert posts[0]["headers"]["X-CSRF-Token"] == "csrf-cancel"
    assert result["snapshot"]["taskCancelMessage"] == "任务已取消。"
    assert result["snapshot"]["taskCancelHidden"] is True
    assert "已取消" in result["snapshot"]["taskDetailBodyText"]
    assert result["snapshot"]["approvalListCount"] == 0


def test_running_cancel_waits_for_worker_and_process_stop_confirmed():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    running = _task(
        "task-1",
        "project-1",
        "session-1",
        "Running task",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([running]),
            _json_response(200, running),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _json_response(200, running),
            _json_response(200, running),
            _json_response(
                200,
                [_event(2, "task.cancel_requested", task_id="task-1")],
            ),
            _json_response(200, running),
            _json_response(
                200,
                [_event(3, "process.stop_confirmed", task_id="task-1")],
            ),
            _json_response(200, {**running, "status": "cancelled"}),
            _json_response(
                200,
                [_event(4, "task.cancelled", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "task detail",
        );
        e["task-cancel-button"].dispatch("click");
        e["task-cancel-confirm-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent.includes("等待 Worker"),
          "waiting worker",
        );
        const waiting = {
          taskStatus: e["task-detail-body"].textContent,
          cancelMessage: e["task-cancel-message"].textContent,
          cancelHidden: e["task-cancel-button"].hidden,
        };
        e["task-detail-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent.includes("进程停止已确认"),
          "waiting finalization",
        );
        const stopped = e["task-cancel-message"].textContent;
        e["task-detail-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent === "任务已取消。",
          "final cancelled",
        );
        return { waiting, stopped };
        """,
    )

    assert "正在执行" in result["result"]["waiting"]["taskStatus"]
    assert "已取消" not in result["result"]["waiting"]["taskStatus"]
    assert result["result"]["waiting"]["cancelMessage"].startswith(
        "取消请求已提交"
    )
    assert result["result"]["waiting"]["cancelHidden"] is True
    assert result["result"]["stopped"] == (
        "进程停止已确认，正在等待任务最终状态写入。"
    )
    assert result["snapshot"]["taskCancelMessage"] == "任务已取消。"
    assert "已取消" in result["snapshot"]["taskDetailBodyText"]
    assert (
        len(
            [
                call
                for call in result["calls"]
                if call["url"] == "/api/tasks/task-1/cancel"
            ]
        )
        == 1
    )


@pytest.mark.parametrize(
    "failure_response",
    [
        _network_error("connection dropped"),
        _json_response(503, {"detail": "unavailable"}),
    ],
)
def test_cancel_uncertain_result_requires_manual_refresh_and_never_auto_retries(
    failure_response: dict,
):
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Cancel uncertain",
        status="queued",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [_event(1, "task.created", task_id="task-1")],
            ),
            failure_response,
            _json_response(200, task),
            _json_response(200, []),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "task detail",
        );
        e["task-cancel-button"].dispatch("click");
        e["task-cancel-confirm-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent.includes("结果未确认"),
          "uncertain cancel",
        );
        const uncertain = {
          message: e["task-cancel-message"].textContent,
          hidden: e["task-cancel-button"].hidden,
        };
        e["task-detail-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent.includes("可重新明确确认"),
          "manual cancel verification",
        );
        return uncertain;
        """,
    )

    assert result["result"]["message"] == (
        "取消结果未确认，请刷新详情和事件核对，不要立即重复提交。"
    )
    assert result["result"]["hidden"] is True
    assert result["snapshot"]["taskCancelHidden"] is False
    assert result["snapshot"]["taskCancelConfirmationHidden"] is True
    posts = [
        call
        for call in result["calls"]
        if call["url"] == "/api/tasks/task-1/cancel"
    ]
    assert len(posts) == 1


@pytest.mark.parametrize(
    ("terminal_status", "expected_label"),
    [
        ("succeeded", "执行成功"),
        ("timed_out", "执行超时"),
    ],
)
def test_cancel_409_refreshes_real_terminal_state_without_fake_cancel(
    terminal_status: str,
    expected_label: str,
):
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    running = _task(
        "task-1",
        "project-1",
        "session-1",
        "Race task",
        status="running",
    )
    succeeded = {
        **running,
        "status": terminal_status,
        "result_summary": (
            "finished first" if terminal_status == "succeeded" else None
        ),
        "error_message": (
            "execution timed out" if terminal_status == "timed_out" else None
        ),
        "exit_code": 0 if terminal_status == "succeeded" else None,
    }
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([running]),
            _json_response(200, running),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-1")],
            ),
            _json_response(409, {"detail": "already terminal"}),
            _json_response(200, succeeded),
            _json_response(
                200,
                [_event(2, "task.succeeded", task_id="task-1")],
            ),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "task detail",
        );
        e["task-cancel-button"].dispatch("click");
        e["task-cancel-confirm-button"].dispatch("click");
        await test.waitFor(
          () => !e["task-detail-body"].textContent.includes("正在执行"),
          "409 refresh",
        );
        return true;
        """,
    )

    assert "任务状态已发生变化" in result["snapshot"]["taskCancelMessage"]
    assert "任务已取消" not in result["snapshot"]["taskCancelMessage"]
    assert expected_label in result["snapshot"]["taskDetailBodyText"]
    assert result["snapshot"]["taskCancelHidden"] is True


def test_terminal_task_does_not_offer_cancel():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Done",
        status="succeeded",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            _json_response(200, task),
            _json_response(200, [_event(1, "task.succeeded", task_id="task-1")]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-load-status"].dataset.state === "ready",
          "task detail",
        );
        return e["task-cancel-button"].hidden;
        """,
    )

    assert result["result"] is True
    assert result["snapshot"]["taskCancelHidden"] is True


def test_task_detail_switch_discards_stale_response():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task_a = _task("task-a", "project-1", "session-1", "Task A")
    task_b = _task(
        "task-b",
        "project-1",
        "session-1",
        "Task B",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task_a, task_b]),
            {
                "deferred": "detail-a",
                "status": 200,
                "body": task_a,
                "contentType": "application/json",
            },
            _json_response(200, task_b),
            _json_response(200, [_event(1, "task.started", task_id="task-b")]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        e["task-list"].children[1].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-detail-body"].textContent.includes("Task B"),
          "task b detail",
        );
        test.resolveDeferred("detail-a");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert "Task B" in result["snapshot"]["taskDetailBodyText"]
    assert "Task A" not in result["snapshot"]["taskDetailBodyText"]


def test_approval_opens_cross_session_task_without_inserting_current_task_list():
    current_project = _project("project-1", "Current Project")
    current_session = _session(
        "session-1",
        "project-1",
        "Current Session",
    )
    current_task = _task(
        "task-current",
        "project-1",
        "session-1",
        "Current Task",
    )
    other_task = _task(
        "task-other",
        "project-2",
        "session-2",
        "Other Session Task",
        status="running",
    )
    approval = _approval(
        "approval-other",
        "task-other",
        "Other Session Task",
        project_id="project-2",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([current_project]),
            _approvals_response([approval]),
            _sessions_response([current_session]),
            _tasks_response([current_task]),
            _json_response(200, other_task),
            _json_response(
                200,
                [_event(1, "task.started", task_id="task-other")],
            ),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        const approval = e["approval-list"].children[0];
        approval.children[1].children[3].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "cross session detail",
        );
        return true;
        """,
    )

    assert "Other Session Task" in result["snapshot"]["taskDetailBodyText"]
    assert "task-other" in result["snapshot"]["taskDetailBodyText"]
    assert result["snapshot"]["taskListCount"] == 1
    assert "Current Task" in result["snapshot"]["taskListText"]
    assert "Other Session Task" not in result["snapshot"]["taskListText"]
    assert result["snapshot"]["historyListCount"] == 0
    assert any(
        call["url"] == "/api/tasks/task-other" for call in result["calls"]
    )


def test_logout_discards_late_task_detail_and_event_responses():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task("task-1", "project-1", "session-1", "Late detail")
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            {
                "deferred": "detail-during-logout",
                "status": 200,
                "body": task,
                "contentType": "application/json",
            },
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        test.resolveDeferred("detail-during-logout");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["taskDetailHidden"] is True
    assert result["snapshot"]["taskDetailState"] == "closed"
    assert result["snapshot"]["taskEventsCount"] == 0
    assert result["snapshot"]["taskDetailBodyText"] == ""


def test_approval_uncertain_recovery_pending_gets_exact_detail_and_unlocks():
    approval = _approval("approval-1", "task-1", "Still pending")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _network_error("connection dropped"),
            _json_response(200, approval),
        ],
        """
        const e = test.elements;
        const item = () => e["approval-list"].children[0];
        item().children[1].children[2].children[0].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("结果未确认"),
          "uncertain approval",
        );
        const locked = Array.from(
          item().children[1].children[2].children,
        ).map((button) => button.disabled);
        item().children[1].children[3].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("仍待处理"),
          "recovery pending",
        );
        const recovered = Array.from(
          item().children[1].children[2].children,
        ).map((button) => button.disabled);
        return { locked, recovered };
        """,
    )

    assert result["result"] == {
        "locked": [True, True],
        "recovered": [False, False],
    }
    assert result["snapshot"]["approvalMessage"] == (
        "已重新核对，审批仍待处理，请重新确认操作。"
    )
    assert any(
        call["url"] == "/api/approvals/approval-1"
        and call["method"] == "GET"
        for call in result["calls"]
    )


@pytest.mark.parametrize(
    ("approval_status", "task_status", "expected_message"),
    [
        (
            "approved",
            "queued",
            "已重新核对：审批已通过，任务已进入队列。",
        ),
        (
            "rejected",
            "cancelled",
            "已重新核对：审批已拒绝，任务已取消。",
        ),
        (
            "expired",
            "cancelled",
            "已重新核对：审批状态为 expired，当前任务状态：已取消。",
        ),
    ],
)
def test_approval_uncertain_recovery_processed_updates_task_and_clears_lock(
    approval_status: str,
    task_status: str,
    expected_message: str,
):
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    pending_task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Recovery task",
        status="pending_approval",
    )
    updated_task = {**pending_task, "status": task_status}
    approval = _approval("approval-1", "task-1", "Recovery task")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([approval]),
            _sessions_response([session]),
            _tasks_response([pending_task]),
            _network_error("connection dropped"),
            _json_response(200, {**approval, "status": approval_status}),
            _json_response(200, updated_task),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        const item = e["approval-list"].children[0];
        item.children[1].children[2].children[0].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("结果未确认"),
          "uncertain approval",
        );
        e["approval-list"].children[0].children[1].children[3].dispatch(
          "click",
        );
        await test.waitFor(
          () => e["approval-message"].textContent.includes("已重新核对"),
          "processed recovery",
        );
        return true;
        """,
    )

    assert result["snapshot"]["approvalMessage"] == expected_message
    assert result["snapshot"]["approvalListCount"] == 0
    assert result["snapshot"]["taskListCount"] == 1
    assert result["snapshot"]["taskListText"].find(
        {
            "queued": "已进入队列",
            "cancelled": "已取消",
        }[task_status]
    ) >= 0
    assert any(
        call["url"] == "/api/tasks/task-1" and call["method"] == "GET"
        for call in result["calls"]
    )


def test_approval_recovery_failure_keeps_uncertain_lock_and_message():
    approval = _approval("approval-1", "task-1", "Recovery fails")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _json_response(503, {"detail": "unavailable"}),
            _json_response(404, {"detail": "not found"}),
        ],
        """
        const e = test.elements;
        const item = () => e["approval-list"].children[0];
        item().children[1].children[2].children[0].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("结果未确认"),
          "uncertain",
        );
        item().children[1].children[3].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("无法确认"),
          "recovery failure",
        );
        return Array.from(
          item().children[1].children[2].children,
        ).map((button) => button.disabled);
        """,
    )

    assert result["result"] == [True, True]
    assert "不要立即重复提交审批" in result["snapshot"]["approvalMessage"]
    assert result["snapshot"]["approvalListCount"] == 1


def test_task_detail_401_clears_authentication_and_closes_detail():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task("task-1", "project-1", "session-1", "Expired detail")
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            _json_response(401, {"detail": "Authentication required"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "detail 401",
        );
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["taskDetailHidden"] is True
    assert result["snapshot"]["taskDetailState"] == "closed"
    assert result["snapshot"]["taskEventsCount"] == 0


def test_logout_discards_inflight_event_response():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task = _task("task-1", "project-1", "session-1", "Late events")
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([project]),
            _approvals_response([]),
            _sessions_response([session]),
            _tasks_response([task]),
            _json_response(200, task),
            {
                "deferred": "events-during-logout",
                "status": 200,
                "body": [_event(1, "task.created", task_id="task-1")],
                "contentType": "application/json",
            },
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "task list",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => test.calls.some((call) => call.url.includes("/events?")),
          "event request started",
        );
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        test.resolveDeferred("events-during-logout");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["taskDetailHidden"] is True
    assert result["snapshot"]["taskEventsCount"] == 0
    assert result["snapshot"]["taskEventsText"] == ""


def test_history_initial_load_uses_cross_session_scope_and_cache_fallbacks():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    task_known = _task(
        "task-known",
        "project-1",
        "session-1",
        "Known context task",
        status="succeeded",
    )
    task_unknown = _task(
        "task-unknown",
        "project-9",
        "session-9",
        "Unknown context task",
        status="failed",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _history_response([task_known, task_unknown]),
            _sessions_response([session]),
        ],
        """
        const e = test.elements;
        const initial = {
          state: e["history-load-status"].dataset.state,
          count: e["history-list"].children.length,
          text: e["history-list"].textContent,
        };
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session cache update",
        );
        return initial;
        """,
    )

    assert result["result"]["state"] == "ready"
    assert result["result"]["count"] == 2
    assert "Known context task" in result["result"]["text"]
    assert "项目：Research Project" in result["result"]["text"]
    assert "会话：session-1" in result["result"]["text"]
    assert "项目：project-9" in result["snapshot"]["historyListText"]
    assert "会话：session-9" in result["snapshot"]["historyListText"]
    assert "项目：Research Project" in result["snapshot"]["historyListText"]
    assert "会话：Research Session" in result["snapshot"]["historyListText"]
    history_call = next(
        call
        for call in result["calls"]
        if call["url"].startswith("/api/tasks?offset=0&limit=100")
    )
    assert history_call["url"] == "/api/tasks?offset=0&limit=100"
    assert "project_id" not in history_call["url"]
    assert "session_id" not in history_call["url"]
    assert "user_id" not in history_call["url"]
    assert result["snapshot"]["taskListCount"] == 0


def test_history_empty_state_is_explicit():
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            _history_response([]),
        ]
    )

    assert result["snapshot"]["historyState"] == "empty"
    assert result["snapshot"]["historyListCount"] == 0
    assert "没有历史任务" in result["snapshot"]["historyStatusText"]


def test_history_error_retry_uses_current_filter():
    running_task = _task(
        "task-running",
        "project-1",
        "session-1",
        "Running history item",
        status="running",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            _history_response([]),
            _history_error_response(503, {"detail": "unavailable"}),
            _history_response([running_task]),
        ],
        """
        const e = test.elements;
        e["history-status-filter"].value = "running";
        e["history-status-filter"].dispatch("change");
        await test.waitFor(
          () => e["history-load-status"].dataset.state === "error",
          "history error",
        );
        const failed = {
          filter: e["history-status-filter"].value,
          state: e["history-load-status"].dataset.state,
          refreshHidden: e["history-refresh-button"].hidden,
        };
        e["history-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["history-list"].children.length === 1,
          "history retry",
        );
        return failed;
        """,
    )

    assert result["result"] == {
        "filter": "running",
        "state": "error",
        "refreshHidden": False,
    }
    assert result["snapshot"]["historyFilterValue"] == "running"
    assert result["snapshot"]["historyListCount"] == 1
    assert "Running history item" in result["snapshot"]["historyListText"]
    history_calls = [
        call["url"]
        for call in result["calls"]
        if call["url"].startswith("/api/tasks?offset=")
    ]
    assert history_calls[-2:] == [
        "/api/tasks?offset=0&limit=100&status=running",
        "/api/tasks?offset=0&limit=100&status=running",
    ]


def test_history_filter_change_clears_list_and_discards_stale_response():
    failed_task = _task(
        "task-failed",
        "project-1",
        "session-1",
        "Failed latest",
        status="failed",
    )
    stale_task = _task(
        "task-stale",
        "project-1",
        "session-1",
        "Stale succeeded",
        status="succeeded",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            _history_response([]),
            {
                "deferred": "history-succeeded",
                "status": 200,
                "body": [stale_task],
                "contentType": "application/json",
            },
            _history_response([failed_task]),
        ],
        """
        const e = test.elements;
        e["history-status-filter"].value = "succeeded";
        e["history-status-filter"].dispatch("change");
        const loading = {
          state: e["history-load-status"].dataset.state,
          count: e["history-list"].children.length,
          filter: e["history-status-filter"].value,
        };
        e["history-status-filter"].value = "failed";
        e["history-status-filter"].dispatch("change");
        await test.waitFor(
          () =>
            e["history-load-status"].dataset.state === "ready" &&
            e["history-list"].textContent.includes("Failed latest"),
          "failed filter response",
        );
        test.resolveDeferred("history-succeeded");
        await test.sleep(0);
        await test.sleep(0);
        return loading;
        """,
    )

    assert result["result"] == {
        "state": "loading",
        "count": 0,
        "filter": "succeeded",
    }
    assert result["snapshot"]["historyFilterValue"] == "failed"
    assert result["snapshot"]["historyListCount"] == 1
    assert "Failed latest" in result["snapshot"]["historyListText"]
    assert "Stale succeeded" not in result["snapshot"]["historyListText"]
    history_calls = [
        call["url"]
        for call in result["calls"]
        if call["url"].startswith("/api/tasks?offset=")
    ]
    assert "/api/tasks?offset=0&limit=100&status=succeeded" in history_calls
    assert "/api/tasks?offset=0&limit=100&status=failed" in history_calls


def test_history_pagination_uses_fetched_count_not_deduplicated_length():
    first_page = [
        _task(
            f"task-{index}",
            "project-1",
            "session-1",
            f"History {index}",
        )
        for index in range(100)
    ]
    second_page = [
        *first_page[:2],
        *[
            _task(
                f"task-{index}",
                "project-1",
                "session-1",
                f"History {index}",
            )
            for index in range(100, 198)
        ],
    ]
    third_page = [
        _task("task-198", "project-1", "session-1", "History 198")
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            _history_response(first_page),
            _history_response(second_page),
            _history_response(third_page),
        ],
        """
        const e = test.elements;
        e["history-load-more-button"].dispatch("click");
        const loadingMoreDisabled = e["history-load-more-button"].disabled;
        await test.waitFor(
          () => e["history-list"].children.length === 198,
          "second history page",
        );
        const afterSecond = {
          count: e["history-list"].children.length,
          loadMoreHidden: e["history-load-more-button"].hidden,
          status: e["history-load-status"].textContent,
          loadingMoreDisabled,
        };
        e["history-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["history-list"].children.length === 199,
          "third history page",
        );
        return afterSecond;
        """,
    )

    assert result["result"]["count"] == 198
    assert result["result"]["loadMoreHidden"] is False
    assert result["result"]["loadingMoreDisabled"] is True
    assert "已加载 198 条历史任务" in result["result"]["status"]
    assert "共" not in result["result"]["status"]
    assert result["snapshot"]["historyListCount"] == 199
    history_calls = [
        call["url"]
        for call in result["calls"]
        if call["url"].startswith("/api/tasks?offset=")
    ]
    assert history_calls == [
        "/api/tasks?offset=0&limit=100",
        "/api/tasks?offset=100&limit=100",
        "/api/tasks?offset=200&limit=100",
    ]


def test_history_refresh_replaces_from_offset_zero():
    old_task = _task("task-old", "project-1", "session-1", "Old history")
    new_task = _task(
        "task-new",
        "project-1",
        "session-1",
        "New history",
        status="succeeded",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            _history_response([old_task]),
            _history_response([new_task]),
        ],
        """
        const e = test.elements;
        e["history-refresh-button"].dispatch("click");
        await test.waitFor(
          () =>
            e["history-list"].children.length === 1 &&
            e["history-list"].textContent.includes("New history"),
          "history refresh",
        );
        return true;
        """,
    )

    assert "New history" in result["snapshot"]["historyListText"]
    assert "Old history" not in result["snapshot"]["historyListText"]
    history_calls = [
        call["url"]
        for call in result["calls"]
        if call["url"].startswith("/api/tasks?offset=")
    ]
    assert history_calls[-1] == "/api/tasks?offset=0&limit=100"


def test_history_detail_keeps_history_and_current_selection_isolated():
    current_project = _project("project-1", "Current Project")
    current_session = _session(
        "session-1",
        "project-1",
        "Current Session",
    )
    current_task = _task(
        "task-current",
        "project-1",
        "session-1",
        "Current Session Task",
    )
    historical = _task(
        "task-history",
        "project-9",
        "session-9",
        "Historical Task",
        status="succeeded",
        result_summary="historical summary",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([current_project]),
            _approvals_response([]),
            _history_response([historical]),
            _sessions_response([current_session]),
            _tasks_response([current_task]),
            _json_response(200, historical),
            _json_response(
                200,
                [_event(1, "task.succeeded", task_id="task-history")],
            ),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "current session task",
        );
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "history detail",
        );
        const openState = {
          project: e["selected-project-summary"].textContent,
          session: e["selected-session-summary"].textContent,
          historyCount: e["history-list"].children.length,
          historyText: e["history-list"].textContent,
          detailText: e["task-detail-body"].textContent,
        };
        e["task-detail-close-button"].dispatch("click");
        await test.sleep(0);
        return openState;
        """,
    )

    assert result["result"]["project"] == "Current Project"
    assert result["result"]["session"] == "Current Session"
    assert result["result"]["historyCount"] == 1
    assert "Historical Task" in result["result"]["historyText"]
    assert "Historical Task" in result["result"]["detailText"]
    assert result["snapshot"]["taskDetailHidden"] is True
    assert result["snapshot"]["historyListCount"] == 1
    assert "Historical Task" in result["snapshot"]["historyListText"]
    assert result["snapshot"]["taskListCount"] == 1
    assert "Current Session Task" in result["snapshot"]["taskListText"]
    assert "Historical Task" not in result["snapshot"]["taskListText"]
    assert result["snapshot"]["historyFilterValue"] == ""


def test_detail_update_removes_existing_history_item_when_filter_no_longer_matches():
    succeeded = _task(
        "task-0",
        "project-1",
        "session-1",
        "Initially succeeded",
        status="succeeded",
    )
    cancelled = {**succeeded, "status": "cancelled"}
    history_page = [
        succeeded,
        *[
            _task(
                f"task-{index}",
                "project-1",
                "session-1",
                f"Succeeded {index}",
                status="succeeded",
            )
            for index in range(1, 100)
        ],
    ]
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            _history_response([]),
            _history_response(history_page),
            _json_response(200, cancelled),
            _json_response(200, []),
            _history_response([
                _task(
                    "task-next",
                    "project-1",
                    "session-1",
                    "Next page item",
                    status="succeeded",
                )
            ]),
        ],
        """
        const e = test.elements;
        e["history-status-filter"].value = "succeeded";
        e["history-status-filter"].dispatch("change");
        await test.waitFor(
          () => e["history-list"].children.length === 100,
          "filtered history page",
        );
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["history-list"].children.length === 99,
          "history item removed",
        );
        const removedState = {
          count: e["history-list"].children.length,
          loadMoreHidden: e["history-load-more-button"].hidden,
          text: e["history-list"].textContent,
        };
        e["history-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["history-list"].textContent.includes("Next page item"),
          "next offset after local removal",
        );
        return removedState;
        """,
    )

    assert result["result"]["count"] == 99
    assert result["result"]["loadMoreHidden"] is False
    assert "Initially succeeded" not in result["result"]["text"]
    history_calls = [
        call["url"]
        for call in result["calls"]
        if call["url"].startswith("/api/tasks?offset=")
    ]
    assert history_calls[-1] == (
        "/api/tasks?offset=100&limit=100&status=succeeded"
    )


def test_history_navigation_does_not_reload_and_logout_discards_late_response():
    late_task = _task(
        "task-late",
        "project-1",
        "session-1",
        "Late history",
    )
    result = _run_frontend(
        [
            _authenticated_me("csrf-logout"),
            _projects_response([]),
            _approvals_response([]),
            _history_response([]),
            {
                "deferred": "history-refresh-during-logout",
                "status": 200,
                "body": [late_task],
                "contentType": "application/json",
            },
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        const callsBeforeNavigation = test.calls.length;
        test.sectionTargets
          .find((item) => item.dataset.sectionTarget === "history-section")
          .dispatch("click");
        await test.sleep(0);
        const callsAfterNavigation = test.calls.length;
        e["history-refresh-button"].dispatch("click");
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        test.resolveDeferred("history-refresh-during-logout");
        await test.sleep(0);
        await test.sleep(0);
        return { callsBeforeNavigation, callsAfterNavigation };
        """,
    )

    assert result["result"]["callsAfterNavigation"] == (
        result["result"]["callsBeforeNavigation"]
    )
    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["historyListCount"] == 0
    assert result["snapshot"]["historyState"] == "idle"
    assert result["snapshot"]["historyFilterValue"] == ""


def test_history_and_current_session_tasks_keep_independent_states():
    project = _project("project-1", "Research Project")
    session = _session("session-1", "project-1", "Research Session")
    current_task = _task(
        "task-current",
        "project-1",
        "session-1",
        "Current task",
        status="running",
    )
    historical = _task(
        "task-history",
        "project-9",
        "session-9",
        "Historical task",
        status="succeeded",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _history_response([historical]),
            _sessions_response([session]),
            _tasks_response([current_task]),
            _history_error_response(503, {"detail": "history failed"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "session list",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "session tasks",
        );
        e["history-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["history-message"].textContent.includes("刷新失败"),
          "history failure",
        );
        return true;
        """,
    )

    assert result["snapshot"]["taskState"] == "ready"
    assert result["snapshot"]["taskListCount"] == 1
    assert "Current task" in result["snapshot"]["taskListText"]
    assert result["snapshot"]["historyState"] == "ready"
    assert "刷新失败" in result["snapshot"]["historyMessage"]
    assert "History" not in result["snapshot"]["taskListText"]
    assert "Historical task" in result["snapshot"]["historyListText"]
    assert not any(
        call["method"] != "GET"
        and (
            call["url"] == "/api/tasks"
            or "/approvals/" in call["url"]
            or call["url"].endswith("/cancel")
        )
        for call in result["calls"]
    )


def test_cancel_pending_is_tracked_per_task_across_detail_switches():
    project = _project("project-1", "Project")
    session = _session("session-1", "project-1", "Session")
    task_a = _task(
        "task-a",
        "project-1",
        "session-1",
        "Task A",
        status="running",
    )
    task_b = _task(
        "task-b",
        "project-1",
        "session-1",
        "Task B",
        status="queued",
    )
    cancelled_a = {
        **task_a,
        "status": "cancelled",
    }
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _history_response([]),
            _sessions_response([session]),
            _tasks_response([task_a, task_b]),
            _json_response(200, task_a),
            _json_response(200, []),
            _deferred_json_response("cancel-task-a", 200, cancelled_a),
            _json_response(200, task_b),
            _json_response(200, []),
            _json_response(200, task_a),
            _json_response(200, []),
            _json_response(200, task_b),
            _json_response(200, []),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "sessions",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "tasks",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-detail-body"].textContent.includes("Task A"),
          "task A detail",
        );
        e["task-cancel-button"].dispatch("click");
        e["task-cancel-confirm-button"].dispatch("click");
        await test.waitFor(
          () => test.calls.some((call) => call.url.endsWith("/cancel")),
          "cancel A request",
        );

        e["task-list"].children[1].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-body"].textContent.includes("Task B") &&
            e["task-detail-load-status"].dataset.state === "ready",
          "task B while A pending",
        );
        const bIndependent = {
          hidden: e["task-cancel-button"].hidden,
          disabled: e["task-cancel-button"].disabled,
          text: e["task-detail-body"].textContent,
        };

        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-body"].textContent.includes("Task A") &&
            e["task-detail-load-status"].dataset.state === "ready",
          "return to pending task A",
        );
        const aWhilePending = {
          cancelHidden: e["task-cancel-button"].hidden,
          confirmDisabled: e["task-cancel-confirm-button"].disabled,
          message: e["task-cancel-message"].textContent,
        };
        e["task-cancel-confirm-button"].dispatch("click");
        await test.sleep(0);
        const postsWhilePending = test.calls.filter(
          (call) => call.url.endsWith("/cancel"),
        ).length;

        e["task-list"].children[1].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-body"].textContent.includes("Task B") &&
            e["task-detail-load-status"].dataset.state === "ready",
          "task B before old response",
        );
        const bBeforeResolve = e["task-detail-body"].textContent;
        test.resolveDeferred("cancel-task-a");
        await test.sleep(0);
        await test.sleep(0);
        const bAfterResolve = e["task-detail-body"].textContent;
        return {
          bIndependent,
          aWhilePending,
          postsWhilePending,
          bBeforeResolve,
          bAfterResolve,
        };
        """,
    )

    assert result["result"]["bIndependent"]["hidden"] is False
    assert result["result"]["bIndependent"]["disabled"] is False
    assert "Task B" in result["result"]["bIndependent"]["text"]
    assert result["result"]["aWhilePending"]["cancelHidden"] is True
    assert result["result"]["aWhilePending"]["confirmDisabled"] is True
    assert "正在等待取消请求完成" in result["result"]["aWhilePending"]["message"]
    assert result["result"]["postsWhilePending"] == 1
    assert result["result"]["bBeforeResolve"] == result["result"]["bAfterResolve"]
    assert "Task B" in result["result"]["bAfterResolve"]
    cancel_posts = [
        call
        for call in result["calls"]
        if call["method"] == "POST" and call["url"].endswith("/cancel")
    ]
    assert len(cancel_posts) == 1
    assert cancel_posts[0]["url"] == "/api/tasks/task-a/cancel"
    assert cancel_posts[0]["body"] is None


def test_cancel_uncertain_persists_per_task_and_requires_manual_recheck():
    project = _project("project-1", "Project")
    session = _session("session-1", "project-1", "Session")
    task_a = _task(
        "task-a",
        "project-1",
        "session-1",
        "Task A",
        status="running",
    )
    task_b = _task(
        "task-b",
        "project-1",
        "session-1",
        "Task B",
        status="queued",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _history_response([]),
            _sessions_response([session]),
            _tasks_response([task_a, task_b]),
            _json_response(200, task_a),
            _json_response(200, []),
            _network_error("cancel connection dropped"),
            _json_response(200, task_b),
            _json_response(200, []),
            _json_response(200, task_a),
            _json_response(200, []),
            _json_response(200, task_a),
            _json_response(200, []),
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "sessions",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "tasks",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-detail-body"].textContent.includes("Task A"),
          "task A",
        );
        e["task-cancel-button"].dispatch("click");
        e["task-cancel-confirm-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent.includes("取消结果未确认"),
          "uncertain cancel",
        );

        e["task-list"].children[1].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-body"].textContent.includes("Task B") &&
            e["task-detail-load-status"].dataset.state === "ready",
          "task B",
        );
        const bCanCancel =
          !e["task-cancel-button"].hidden &&
          !e["task-cancel-button"].disabled;

        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-body"].textContent.includes("Task A") &&
            e["task-detail-load-status"].dataset.state === "ready",
          "return to task A",
        );
        const persisted = {
          hidden: e["task-cancel-button"].hidden,
          message: e["task-cancel-message"].textContent,
        };
        e["task-cancel-confirm-button"].dispatch("click");
        await test.sleep(0);
        const postsBeforeRecheck = test.calls.filter(
          (call) => call.url.endsWith("/cancel"),
        ).length;

        e["task-detail-refresh-button"].dispatch("click");
        await test.waitFor(
          () => e["task-cancel-message"].textContent.includes("可重新明确确认取消"),
          "manual cancel recheck",
        );
        const afterRecheck = {
          hidden: e["task-cancel-button"].hidden,
          disabled: e["task-cancel-button"].disabled,
          message: e["task-cancel-message"].textContent,
        };
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout clears cancel state",
        );
        return { bCanCancel, persisted, postsBeforeRecheck, afterRecheck };
        """,
    )

    assert result["result"]["bCanCancel"] is True
    assert result["result"]["persisted"]["hidden"] is True
    assert "取消结果未确认" in result["result"]["persisted"]["message"]
    assert result["result"]["postsBeforeRecheck"] == 1
    assert result["result"]["afterRecheck"]["hidden"] is False
    assert result["result"]["afterRecheck"]["disabled"] is False
    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["taskDetailHidden"] is True
    cancel_posts = [
        call
        for call in result["calls"]
        if call["method"] == "POST" and call["url"].endswith("/cancel")
    ]
    assert len(cancel_posts) == 1


def test_history_detail_does_not_insert_unloaded_same_session_task():
    project = _project("project-1", "Project")
    session = _session("session-1", "project-1", "Session")
    current_page = [
        _task(
            f"task-current-{index}",
            "project-1",
            "session-1",
            f"Current {index}",
            status="running",
        )
        for index in range(100)
    ]
    history_task = _task(
        "task-history",
        "project-1",
        "session-1",
        "Historical same-session task",
        status="succeeded",
    )
    refreshed_history_task = {
        **history_task,
        "result_summary": "updated from detail",
    }
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([]),
            _history_response([history_task]),
            _sessions_response([session]),
            _tasks_response(current_page),
            _json_response(200, refreshed_history_task),
            _json_response(200, []),
            _tasks_response([]),
        ],
        """
        const e = test.elements;
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "sessions",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "first task page",
        );
        const beforeCount = e["task-list"].children.length;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-detail-body"].textContent.includes("Historical same-session task"),
          "history detail",
        );
        const afterDetail = {
          taskCount: e["task-list"].children.length,
          taskText: e["task-list"].textContent,
          historyText: e["history-list"].textContent,
          project: e["selected-project-summary"].textContent,
          session: e["selected-session-summary"].textContent,
        };
        e["task-load-more-button"].dispatch("click");
        await test.waitFor(
          () => e["task-load-more-button"].hidden === true,
          "next task page",
        );
        return { beforeCount, afterDetail };
        """,
    )

    assert result["result"]["beforeCount"] == 100
    assert result["result"]["afterDetail"]["taskCount"] == 100
    assert "Historical same-session task" not in result["result"]["afterDetail"]["taskText"]
    assert "updated from detail" in result["result"]["afterDetail"]["historyText"]
    assert result["result"]["afterDetail"]["project"] == "Project"
    assert result["result"]["afterDetail"]["session"] == "Session"
    task_calls = [
        call["url"]
        for call in result["calls"]
        if call["url"].startswith("/api/tasks?session_id=")
    ]
    assert task_calls[-1] == (
        "/api/tasks?session_id=session-1&offset=100&limit=100"
    )


def test_unknown_event_type_is_fail_closed_and_never_reaches_dom():
    task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Unknown event task",
        status="succeeded",
    )
    hidden_type = "secret.internal.command.with.details"
    hidden_content = "SYNTHETIC-EVENT-CONTENT"
    hidden_metadata = {
        "worker_id": "worker-secret",
        "pid": 4242,
        "native_session_id": "native-secret",
    }
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([]),
            _history_response([task]),
            _json_response(200, task),
            _json_response(
                200,
                [
                    _event(
                        7,
                        hidden_type,
                        task_id="task-1",
                        content=hidden_content,
                        metadata=hidden_metadata,
                        created_at="2026-12-19T12:34:56Z",
                    )
                ],
            ),
        ],
        """
        const e = test.elements;
        e["history-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-events-status"].dataset.state === "ready",
          "unknown event loaded",
        );
        const hiddenType = "secret.internal.command.with.details";
        const attributeLeaks = [];
        const visit = (node) => {
          for (const [name, value] of node.attributes.entries()) {
            if (String(value).includes(hiddenType)) {
              attributeLeaks.push(`${name}=${value}`);
            }
          }
          for (const value of Object.values(node.dataset || {})) {
            if (String(value).includes(hiddenType)) {
              attributeLeaks.push(`dataset=${value}`);
            }
          }
          for (const child of node.children || []) {
            visit(child);
          }
        };
        visit(e["task-events-list"]);
        return {
          attributeLeaks,
          sequenceText: e["task-events-list"].children[0].children[0].children[0].textContent,
        };
        """,
    )

    assert result["result"]["attributeLeaks"] == []
    assert result["result"]["sequenceText"] == "#7"
    events_text = result["snapshot"]["taskEventsText"]
    assert "未知运行时事件" in events_text
    assert "#7" in events_text
    for hidden in (
        hidden_type,
        hidden_content,
        "worker-secret",
        "4242",
        "native-secret",
    ):
        assert hidden not in events_text


def test_logout_401_clears_all_browser_state_and_discards_late_responses():
    project = _project("project-1", "Project")
    session = _session("session-1", "project-1", "Session")
    approval = _approval("approval-1", "task-a", "Approval")
    historical = _task(
        "task-history",
        "project-1",
        "session-1",
        "Historical task",
        status="succeeded",
    )
    task_a = _task(
        "task-a",
        "project-1",
        "session-1",
        "Task A",
        status="queued",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([project]),
            _approvals_response([approval]),
            _history_response([historical]),
            _network_error("approval connection dropped"),
            _sessions_response([session]),
            _tasks_response([task_a]),
            _json_response(200, task_a),
            _json_response(200, []),
            _deferred_json_response("history-after-logout", 200, []),
            _deferred_json_response(
                "cancel-after-logout",
                200,
                {**task_a, "status": "cancelled"},
            ),
            _json_response(401, {"detail": "Authentication required"}),
        ],
        """
        const e = test.elements;
        const approvalItem = () => e["approval-list"].children[0];
        approvalItem().children[1].children[2].children[0].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("结果未确认"),
          "uncertain approval",
        );
        e["project-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["session-load-status"].dataset.state === "ready",
          "sessions",
        );
        e["session-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () => e["task-load-status"].dataset.state === "ready",
          "tasks",
        );
        e["task-list"].children[0].children[1].dispatch("click");
        await test.waitFor(
          () =>
            e["task-detail-load-status"].dataset.state === "ready" &&
            e["task-detail-body"].textContent.includes("Task A"),
          "task detail",
        );
        e["history-refresh-button"].dispatch("click");
        e["task-cancel-button"].dispatch("click");
        e["task-cancel-confirm-button"].dispatch("click");
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout 401 cleanup",
        );
        test.resolveDeferred("history-after-logout");
        test.resolveDeferred("cancel-after-logout");
        await test.sleep(0);
        await test.sleep(0);
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["currentUser"] == ""
    assert result["snapshot"]["projectListCount"] == 0
    assert result["snapshot"]["sessionListCount"] == 0
    assert result["snapshot"]["taskListCount"] == 0
    assert result["snapshot"]["approvalListCount"] == 0
    assert result["snapshot"]["historyListCount"] == 0
    assert result["snapshot"]["taskDetailHidden"] is True
    assert result["snapshot"]["taskDetailState"] == "closed"
    assert result["snapshot"]["taskDetailBodyText"] == ""
    assert result["snapshot"]["taskEventsCount"] == 0
    assert result["snapshot"]["loginMessage"] == "会话已失效，请重新登录。"
    logout_call = next(
        call for call in result["calls"] if call["url"] == "/api/auth/logout"
    )
    assert logout_call["method"] == "POST"
    assert logout_call["headers"]["X-CSRF-Token"] == "csrf-token"


@pytest.mark.parametrize(
    "failure_response",
    [
        _network_error("logout connection dropped"),
        _json_response(403, {"detail": "Forbidden"}),
        _json_response(503, {"detail": "service unavailable"}),
    ],
)
def test_logout_non_401_failures_preserve_authenticated_state(
    failure_response: dict,
):
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            failure_response,
        ],
        """
        const e = test.elements;
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => e["main-message"].textContent.startsWith("退出未确认"),
          "logout failure",
        );
        return true;
        """,
    )

    assert result["snapshot"]["state"] == "authenticated"
    assert result["snapshot"]["view"] == "main"
    assert result["snapshot"]["currentUser"] == "Alice (alice)"
    assert result["snapshot"]["mainMessage"].startswith("退出未确认：")


def test_approval_recovery_invalidates_older_pending_list_response():
    approval = _approval("approval-1", "task-1", "Recovery approval")
    approved = {**approval, "status": "approved"}
    queued_task = _task(
        "task-1",
        "project-1",
        "session-1",
        "Recovered task",
        status="queued",
    )
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _approvals_response([approval]),
            _history_response([]),
            _network_error("approval decision dropped"),
            _deferred_json_response("stale-approval-list", 200, [approval]),
            _json_response(200, approved),
            _json_response(200, queued_task),
        ],
        """
        const e = test.elements;
        const item = () => e["approval-list"].children[0];
        item().children[1].children[2].children[0].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("结果未确认"),
          "uncertain approval",
        );
        e["approval-refresh-button"].dispatch("click");
        await test.waitFor(
          () => test.calls.some((call) => call.url.startsWith("/api/approvals?")),
          "pending list request",
        );
        item().children[1].children[3].dispatch("click");
        await test.waitFor(
          () => e["approval-message"].textContent.includes("已重新核对"),
          "approval recovery",
        );
        const afterRecovery = {
          count: e["approval-list"].children.length,
          text: e["approval-list"].textContent,
          message: e["approval-message"].textContent,
        };
        test.resolveDeferred("stale-approval-list");
        await test.sleep(0);
        await test.sleep(0);
        return {
          afterRecovery,
          finalCount: e["approval-list"].children.length,
          finalText: e["approval-list"].textContent,
          finalMessage: e["approval-message"].textContent,
        };
        """,
    )

    assert result["result"]["afterRecovery"]["count"] == 0
    assert result["result"]["afterRecovery"]["message"] == (
        "已重新核对：审批已通过，任务已进入队列。"
    )
    assert result["result"]["finalCount"] == 0
    assert "Recovery approval" not in result["result"]["finalText"]
    assert result["result"]["finalMessage"] == (
        "已重新核对：审批已通过，任务已进入队列。"
    )
    assert any(
        call["method"] == "GET" and call["url"] == "/api/approvals/approval-1"
        for call in result["calls"]
    )
    approval_posts = [
        call
        for call in result["calls"]
        if call["method"] == "POST" and "/approvals/" in call["url"]
    ]
    assert len(approval_posts) == 1
    assert approval_posts[0]["url"] == "/api/approvals/approval-1/approve"


def test_authentication_retry_is_single_flight_and_discards_stale_responses():
    auth_body = _authenticated_me("csrf-retry")["body"]
    result = _run_frontend(
        [
            _network_error("initial authentication unavailable"),
            _deferred_json_response("auth-retry", 200, auth_body),
            _projects_response([]),
            _approvals_response([]),
            _history_response([]),
        ],
        """
        const e = test.elements;
        const before = {
          state: document.body.dataset.authState,
          disabled: e["auth-retry-button"].disabled,
        };
        e["auth-retry-button"].dispatch("click");
        e["auth-retry-button"].dispatch("click");
        await test.waitFor(
          () =>
            test.calls.filter((call) => call.url === "/api/auth/me").length === 2,
          "single retry request",
        );
        const during = {
          disabled: e["auth-retry-button"].disabled,
          meCalls: test.calls.filter((call) => call.url === "/api/auth/me").length,
        };
        test.resolveDeferred("auth-retry");
        await test.waitFor(
          () =>
            document.body.dataset.authState === "authenticated" &&
            e["history-load-status"].dataset.state === "empty",
          "authenticated after retry",
        );
        return {
          before,
          during,
          after: {
            disabled: e["auth-retry-button"].disabled,
            meCalls: test.calls.filter((call) => call.url === "/api/auth/me").length,
          },
        };
        """,
    )

    assert result["result"]["before"] == {
        "state": "error",
        "disabled": False,
    }
    assert result["result"]["during"]["disabled"] is True
    assert result["result"]["during"]["meCalls"] == 2
    assert result["result"]["after"]["disabled"] is False
    assert result["result"]["after"]["meCalls"] == 2
    assert result["snapshot"]["state"] == "authenticated"


def test_late_authentication_retry_cannot_restore_session_after_logout():
    auth_me = _authenticated_me("csrf-old-retry")
    login = _login_success("csrf-login")
    result = _run_frontend(
        [
            _network_error("initial authentication unavailable"),
            _deferred_json_response("old-auth-retry", 200, auth_me["body"]),
            login,
            _projects_response([]),
            _approvals_response([]),
            _history_response([]),
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const e = test.elements;
        e["auth-retry-button"].dispatch("click");
        await test.waitFor(
          () => test.calls.filter((call) => call.url === "/api/auth/me").length === 2,
          "deferred retry",
        );
        e["login-username"].value = "alice";
        e["login-password"].value = "synthetic-password";
        e["login-form"].dispatch("submit");
        await test.waitFor(
          () =>
            document.body.dataset.authState === "authenticated" &&
            e["project-load-status"].dataset.state === "empty",
          "login before old retry",
        );
        e["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout before old retry",
        );
        const callsBeforeResolve = test.calls.length;
        test.resolveDeferred("old-auth-retry");
        await test.sleep(0);
        await test.sleep(0);
        return {
          callsBeforeResolve,
          callsAfterResolve: test.calls.length,
        };
        """,
    )

    assert result["result"]["callsAfterResolve"] == result["result"]["callsBeforeResolve"]
    assert result["snapshot"]["state"] == "unauthenticated"
    assert result["snapshot"]["view"] == "login"
    assert result["snapshot"]["currentUser"] == ""
    assert result["snapshot"]["projectListCount"] == 0


@pytest.mark.parametrize(
    ("stored_theme", "system_dark", "expected"),
    [
        ("light", True, "light"),
        ("dark", False, "dark"),
        ("system", False, "light"),
        ("system", True, "dark"),
    ],
)
def test_preferences_apply_light_dark_and_system_modes(
    stored_theme: str,
    system_dark: bool,
    expected: str,
):
    result = _run_preferences(
        storage={"remoteagent.theme": stored_theme},
        system_dark=system_dark,
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        const api = window.RemoteAgentPreferences;
        return {
          preference: api.getThemePreference(),
          resolved: api.getResolvedTheme(),
        };
        """,
    )

    assert result["result"]["preference"] == stored_theme
    assert result["result"]["resolved"] == expected
    assert result["snapshot"]["rootAttributes"]["data-theme"] == expected
    assert (
        result["snapshot"]["rootAttributes"]["data-theme-preference"]
        == stored_theme
    )
    assert result["snapshot"]["selectValue"] == stored_theme
    assert result["snapshot"]["selectListenerCount"] == 1


def test_preferences_system_mode_follows_media_changes_but_fixed_mode_does_not():
    system_result = _run_preferences(
        storage={"remoteagent.theme": "system"},
        system_dark=True,
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        const api = window.RemoteAgentPreferences;
        const initial = api.getResolvedTheme();
        test.setSystemDark(false);
        const light = {
          resolved: api.getResolvedTheme(),
          root: document.documentElement.getAttribute("data-theme"),
        };
        test.setSystemDark(true);
        return {
          initial,
          light,
          dark: api.getResolvedTheme(),
        };
        """,
    )
    fixed_result = _run_preferences(
        storage={"remoteagent.theme": "dark"},
        system_dark=True,
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        const api = window.RemoteAgentPreferences;
        test.setSystemDark(false);
        return {
          resolved: api.getResolvedTheme(),
          root: document.documentElement.getAttribute("data-theme"),
        };
        """,
    )

    assert system_result["result"] == {
        "initial": "dark",
        "light": {"resolved": "light", "root": "light"},
        "dark": "dark",
    }
    assert system_result["snapshot"]["mediaListenerCount"] == 1
    assert system_result["snapshot"]["setCalls"] == []
    assert "remoteagent.theme" not in system_result["snapshot"]["setCalls"]
    assert fixed_result["result"] == {"resolved": "dark", "root": "dark"}
    assert fixed_result["snapshot"]["mediaListenerCount"] == 1


def test_preferences_theme_switch_is_immediate_persistent_and_does_not_fetch():
    first = _run_preferences(
        storage={"remoteagent.theme": "system"},
        system_dark=False,
        window_fetch=True,
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        test.selectTheme("dark");
        return {
          preference: window.RemoteAgentPreferences.getThemePreference(),
          resolved: window.RemoteAgentPreferences.getResolvedTheme(),
          root: document.documentElement.getAttribute("data-theme"),
        };
        """,
    )
    reloaded = _run_preferences(
        storage=first["snapshot"]["storageValues"],
        system_dark=False,
        window_fetch=True,
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        return {
          preference: window.RemoteAgentPreferences.getThemePreference(),
          resolved: window.RemoteAgentPreferences.getResolvedTheme(),
        };
        """,
    )

    assert first["result"] == {
        "preference": "dark",
        "resolved": "dark",
        "root": "dark",
    }
    assert first["snapshot"]["setCalls"] == [["remoteagent.theme", "dark"]]
    assert reloaded["result"] == {
        "preference": "dark",
        "resolved": "dark",
    }
    assert reloaded["snapshot"]["rootAttributes"]["data-theme"] == "dark"
    assert reloaded["snapshot"]["selectValue"] == "dark"


def test_preferences_invalid_values_fallback_without_overwriting_storage():
    result = _run_preferences(
        storage={
            "remoteagent.theme": "sepia",
            "remoteagent.locale": "fr-FR",
        },
        system_dark=False,
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        const api = window.RemoteAgentPreferences;
        return {
          theme: api.getThemePreference(),
          locale: api.getLocale(),
          resolved: api.getResolvedTheme(),
        };
        """,
    )

    assert result["result"] == {
        "theme": "system",
        "locale": "zh-CN",
        "resolved": "light",
    }
    assert result["snapshot"]["rootAttributes"]["lang"] == "zh-CN"
    assert result["snapshot"]["rootDataset"]["locale"] == "zh-CN"
    assert result["snapshot"]["setCalls"] == []
    assert result["snapshot"]["storageValues"] == {
        "remoteagent.theme": "sepia",
        "remoteagent.locale": "fr-FR",
    }


def test_preferences_storage_access_uses_only_whitelisted_keys():
    result = _run_preferences(
        storage={
            "unrelated.application.key": "preserve-me",
            "remoteagent.theme": "light",
        },
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        const api = window.RemoteAgentPreferences;
        api.setThemePreference("dark");
        api.setLocale("en-US");
        return {
          theme: api.getThemePreference(),
          locale: api.getLocale(),
        };
        """,
    )

    allowed = {"remoteagent.theme", "remoteagent.locale"}
    assert result["result"] == {"theme": "dark", "locale": "en-US"}
    assert set(result["snapshot"]["getCalls"]) == allowed
    assert {
        key for key, _value in result["snapshot"]["setCalls"]
    } == allowed
    assert result["snapshot"]["storageValues"] == {
        "unrelated.application.key": "preserve-me",
        "remoteagent.theme": "dark",
        "remoteagent.locale": "en-US",
    }
    assert result["snapshot"]["apiFrozen"] is True
    assert set(result["snapshot"]["apiKeys"]) == {
        "LOCALES",
        "STORAGE_KEYS",
        "THEMES",
        "applyTheme",
        "getLocale",
        "getResolvedTheme",
        "getThemePreference",
        "setLocale",
        "setThemePreference",
    }
    for forbidden_api in (
        "getItem",
        "setItem",
        "removeItem",
        "clear",
        "storage",
    ):
        assert forbidden_api not in result["snapshot"]["apiKeys"]


def test_preferences_locale_reservation_sets_lang_and_data_locale():
    result = _run_preferences(
        script="""
        const api = window.RemoteAgentPreferences;
        const initial = {
          locale: api.getLocale(),
          lang: document.documentElement.getAttribute("lang"),
          dataLocale: document.documentElement.dataset.locale,
        };
        const changed = api.setLocale("en-US");
        const invalid = api.setLocale("de-DE");
        return { initial, changed, invalid, current: api.getLocale() };
        """,
    )

    assert result["result"] == {
        "initial": {
            "locale": "zh-CN",
            "lang": "zh-CN",
            "dataLocale": "zh-CN",
        },
        "changed": "en-US",
        "invalid": "zh-CN",
        "current": "zh-CN",
    }
    assert result["snapshot"]["setCalls"] == [
        ["remoteagent.locale", "en-US"],
        ["remoteagent.locale", "zh-CN"],
    ]


@pytest.mark.parametrize(
    ("storage_mode", "initial_theme", "expected_storage_theme"),
    [
        ("unavailable", None, None),
        ("get_throws", None, "dark"),
        ("set_throws", "light", "light"),
    ],
)
def test_preferences_survive_storage_unavailable_and_throwing_access(
    storage_mode: str,
    initial_theme: str | None,
    expected_storage_theme: str | None,
):
    storage = (
        {"remoteagent.theme": initial_theme}
        if initial_theme is not None
        else {}
    )
    result = _run_preferences(
        storage=storage,
        storage_mode=storage_mode,
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        const api = window.RemoteAgentPreferences;
        const before = api.getThemePreference();
        const resolved = api.setThemePreference("dark");
        return {
          before,
          resolved,
          preference: api.getThemePreference(),
          root: document.documentElement.getAttribute("data-theme"),
        };
        """,
    )

    assert result["result"]["preference"] == "dark"
    assert result["result"]["resolved"] == "dark"
    assert result["result"]["root"] == "dark"
    assert result["snapshot"]["storageValues"].get(
        "remoteagent.theme"
    ) == expected_storage_theme


def test_preferences_initialization_registers_handlers_once():
    result = _run_preferences(
        script="""
        test.installThemeSelect();
        test.fireDomReady();
        test.rerunPreferences();
        test.rerunPreferences();
        test.selectTheme("dark");
        return window.RemoteAgentPreferences.getResolvedTheme();
        """,
    )

    assert result["result"] == "dark"
    assert result["snapshot"]["mediaListenerCount"] == 1
    assert result["snapshot"]["selectListenerCount"] == 1
    assert result["snapshot"]["setCalls"] == [["remoteagent.theme", "dark"]]


def test_preferences_defer_select_binding_until_dom_is_ready():
    result = _run_preferences(
        storage={"remoteagent.theme": "dark"},
        script="""
        const before = {
          ready: document.readyState,
          selectValue: test.installThemeSelect().value,
        };
        test.fireDomReady();
        return before;
        """,
    )

    assert result["result"] == {"ready": "loading", "selectValue": ""}
    assert result["snapshot"]["selectValue"] == "dark"
    assert result["snapshot"]["selectListenerCount"] == 1


def test_dual_navigation_synchronizes_aria_current_without_api_requests():
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
        ],
        """
        const targets = test.sectionTargets;
        const sidebar = targets.filter(
          (item) => item.dataset.navigation === "sidebar",
        );
        const bottom = targets.filter(
          (item) => item.dataset.navigation === "bottom",
        );
        const states = () =>
          Object.fromEntries(
            targets.map((item) => [
              `${item.dataset.navigation}:${item.dataset.sectionTarget}`,
              item.attributes.get("aria-current") || null,
            ]),
          );
        const callsBefore = test.calls.length;
        sidebar
          .find((item) => item.dataset.sectionTarget === "task-section")
          .dispatch("click");
        const afterSidebar = states();
        const callsAfterSidebar = test.calls.length;
        bottom
          .find((item) => item.dataset.sectionTarget === "history-section")
          .dispatch("click");
        await test.sleep(0);
        return {
          sidebarCount: sidebar.length,
          bottomCount: bottom.length,
          callsBefore,
          callsAfterSidebar,
          callsAfterBottom: test.calls.length,
          afterSidebar,
          afterBottom: states(),
        };
        """,
    )

    assert result["result"]["sidebarCount"] == 5
    assert result["result"]["bottomCount"] == 5
    assert result["result"]["callsAfterSidebar"] == result["result"]["callsBefore"]
    assert result["result"]["callsAfterBottom"] == result["result"]["callsBefore"]
    assert result["result"]["afterSidebar"]["sidebar:task-section"] == "location"
    assert result["result"]["afterSidebar"]["bottom:task-section"] == "location"
    assert result["result"]["afterSidebar"]["sidebar:project-section"] is None
    assert result["result"]["afterBottom"]["sidebar:history-section"] == "location"
    assert result["result"]["afterBottom"]["bottom:history-section"] == "location"
    assert result["result"]["afterBottom"]["sidebar:task-section"] is None
    assert result["result"]["afterBottom"]["bottom:task-section"] is None
    assert result["snapshot"]["bottomNavHidden"] is False


def test_bottom_navigation_visibility_follows_auth_state():
    result = _run_frontend(
        [
            _authenticated_me(),
            _projects_response([]),
            _json_response(200, {"status": "logged_out"}),
        ],
        """
        const authenticated = {
          state: document.body.dataset.authState,
          bottomHidden: test.elements["bottom-nav"].hidden,
        };
        test.elements["logout-button"].dispatch("click");
        await test.waitFor(
          () => document.body.dataset.authState === "unauthenticated",
          "logout",
        );
        return {
          authenticated,
          loggedOut: {
            state: document.body.dataset.authState,
            bottomHidden: test.elements["bottom-nav"].hidden,
          },
        };
        """,
    )

    assert result["result"]["authenticated"] == {
        "state": "authenticated",
        "bottomHidden": False,
    }
    assert result["result"]["loggedOut"] == {
        "state": "unauthenticated",
        "bottomHidden": True,
    }
    assert result["snapshot"]["view"] == "login"
