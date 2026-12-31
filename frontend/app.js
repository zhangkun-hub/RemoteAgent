"use strict";

(() => {
  const PAGE_SIZE = 100;
  const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);
  const TASK_AUTO_REFRESH_INTERVAL_MS = 3000;
  const TASK_AUTO_REFRESH_RETRY_INTERVAL_MS = 6000;
  const TASK_TERMINAL_EVENT_RETRY_LIMIT = 2;
  const TASK_POLLABLE_STATUSES = new Set([
    "pending_approval",
    "queued",
    "running",
  ]);
  const TASK_TERMINAL_STATUSES = new Set([
    "succeeded",
    "failed",
    "cancelled",
    "timed_out",
    "interrupted",
  ]);
  const LONG_TEXT_CHAR_LIMIT = 1600;
  const LONG_TEXT_LINE_LIMIT = 18;
  const EVENT_CONTENT_LABELS = Object.freeze({
    "task.log": "已捕获日志",
    "agent.output": "Agent 输出",
    "task.error": "任务错误信息",
  });
  const VALIDATION_STATUS_LABELS = Object.freeze({
    passed: "通过",
    failed: "未通过",
    error: "验证错误",
  });
  const EVENT_DISPLAY_LABELS = Object.freeze({
    "task.created": "任务已创建",
    "task.policy_decision": "已完成执行策略检查",
    "task.approval_requested": "已请求所有者审批",
    "task.approval_approved": "审批已通过",
    "task.approval_rejected": "审批已拒绝",
    "task.validation_spec": "已记录结果验证规则",
    "task.queued": "任务已进入队列",
    "task.started": "任务开始执行",
    "task.policy_execution_blocked": "执行前策略检查已阻止任务",
    "task.execution_result": "执行结果事件",
    "task.validation_report": "已记录结果验证报告",
    "task.cancel_requested": "已请求取消任务",
    "task.cancelled": "任务已取消",
    "task.succeeded": "任务执行成功",
    "task.failed": "任务执行失败",
    "task.timed_out": "任务执行超时",
    "task.interrupted": "任务执行中断",
    "process.start_requested": "已请求启动执行进程",
    "execution.created": "已绑定受监督执行",
    "process.job_created": "已创建进程监督 Job",
    "process.started": "执行进程已启动",
    "process.stop_requested": "已请求停止执行进程",
    "process.stop_confirmed": "执行进程停止已确认",
    "recovery.manual_review_required": "任务需要人工检查",
    "task.log": "已捕获日志",
    "agent.output": "Agent 输出",
    "task.error": "任务错误信息",
    "agent.event": "Agent 运行时事件（内容隐藏）",
    "agent.session": "Agent 会话事件（内容隐藏）",
    "turn.completed": "模型回合结束（不代表任务成功）",
    "process.output_overflow": "进程输出超过限制",
  });
  const views = Array.from(document.querySelectorAll("[data-view]"));
  const sectionTargets = Array.from(
    document.querySelectorAll("[data-section-target]"),
  );
  const elements = {
    body: document.body,
    bottomNav: document.getElementById("bottom-nav"),
    currentUser: document.getElementById("current-user"),
    logoutButton: document.getElementById("logout-button"),
    loginForm: document.getElementById("login-form"),
    loginUsername: document.getElementById("login-username"),
    loginPassword: document.getElementById("login-password"),
    loginSubmit: document.getElementById("login-submit"),
    loginMessage: document.getElementById("login-message"),
    authErrorPanel: document.getElementById("auth-error-panel"),
    authErrorMessage: document.getElementById("auth-error-message"),
    authRetryButton: document.getElementById("auth-retry-button"),
    mainMessage: document.getElementById("main-message"),
    selectedProjectSummary: document.getElementById("selected-project-summary"),
    selectedSessionSummary: document.getElementById("selected-session-summary"),
    projectLoadStatus: document.getElementById("project-load-status"),
    projectMessage: document.getElementById("project-message"),
    projectList: document.getElementById("project-list"),
    projectRetryButton: document.getElementById("project-retry-button"),
    projectLoadMoreButton: document.getElementById("project-load-more-button"),
    managedProjectForm: document.getElementById("managed-project-form"),
    managedProjectName: document.getElementById("managed-project-name"),
    managedProjectDescription: document.getElementById(
      "managed-project-description",
    ),
    managedProjectSubmit: document.getElementById("managed-project-submit"),
    managedProjectMessage: document.getElementById("managed-project-message"),
    existingProjectForm: document.getElementById("existing-project-form"),
    existingProjectName: document.getElementById("existing-project-name"),
    existingProjectPath: document.getElementById("existing-project-path"),
    existingProjectDescription: document.getElementById(
      "existing-project-description",
    ),
    existingProjectSubmit: document.getElementById("existing-project-submit"),
    existingProjectMessage: document.getElementById("existing-project-message"),
    sessionLoadStatus: document.getElementById("session-load-status"),
    sessionMessage: document.getElementById("session-message"),
    sessionList: document.getElementById("session-list"),
    sessionRetryButton: document.getElementById("session-retry-button"),
    sessionLoadMoreButton: document.getElementById(
      "session-load-more-button",
    ),
    sessionForm: document.getElementById("session-form"),
    sessionCreateFieldset: document.getElementById("session-create-fieldset"),
    sessionTitleInput: document.getElementById("session-title-input"),
    sessionCreateHelp: document.getElementById("session-create-help"),
    sessionCreateMessage: document.getElementById("session-create-message"),
    sessionSubmit: document.getElementById("session-submit"),
    taskLoadStatus: document.getElementById("task-load-status"),
    taskMessage: document.getElementById("task-message"),
    taskList: document.getElementById("task-list"),
    taskRefreshButton: document.getElementById("task-refresh-button"),
    taskLoadMoreButton: document.getElementById("task-load-more-button"),
    taskForm: document.getElementById("task-form"),
    taskCreateFieldset: document.getElementById("task-create-fieldset"),
    taskCreateHint: document.getElementById("task-create-hint"),
    taskDescription: document.getElementById("task-description"),
    taskCreateMessage: document.getElementById("task-create-message"),
    taskSubmit: document.getElementById("task-submit"),
    approvalLoadStatus: document.getElementById("approval-load-status"),
    approvalMessage: document.getElementById("approval-message"),
    approvalList: document.getElementById("approval-list"),
    approvalRefreshButton: document.getElementById("approval-refresh-button"),
    approvalLoadMoreButton: document.getElementById(
      "approval-load-more-button",
    ),
    taskDetailSection: document.getElementById("task-detail-section"),
    taskDetailTitle: document.getElementById("task-detail-title"),
    taskDetailCloseButton: document.getElementById(
      "task-detail-close-button",
    ),
    taskDetailLoadStatus: document.getElementById("task-detail-load-status"),
    taskDetailMessage: document.getElementById("task-detail-message"),
    taskDetailBody: document.getElementById("task-detail-body"),
    taskDetailContentMessage: document.getElementById(
      "task-detail-content-message",
    ),
    taskDetailRefreshButton: document.getElementById(
      "task-detail-refresh-button",
    ),
    taskCancelButton: document.getElementById("task-cancel-button"),
    taskCancelConfirmation: document.getElementById(
      "task-cancel-confirmation",
    ),
    taskCancelConfirmButton: document.getElementById(
      "task-cancel-confirm-button",
    ),
    taskCancelBackButton: document.getElementById("task-cancel-back-button"),
    taskCancelMessage: document.getElementById("task-cancel-message"),
    taskEventsStatus: document.getElementById("task-events-status"),
    taskEventsMessage: document.getElementById("task-events-message"),
    taskEventsList: document.getElementById("task-events-list"),
    taskEventsLoadMoreButton: document.getElementById(
      "task-events-load-more-button",
    ),
    historyStatusFilter: document.getElementById("history-status-filter"),
    historyLoadStatus: document.getElementById("history-load-status"),
    historyMessage: document.getElementById("history-message"),
    historyList: document.getElementById("history-list"),
    historyRefreshButton: document.getElementById("history-refresh-button"),
    historyLoadMoreButton: document.getElementById("history-load-more-button"),
    historyLimitNote: document.getElementById("history-limit-note"),
  };

  const auth = {
    status: "initializing",
    user: null,
    csrfToken: null,
    initializationPending: false,
    initializationVersion: 0,
  };
  const workspace = {
    generation: 0,
    projects: [],
    selectedProjectId: null,
    projectLoadState: "idle",
    projectError: "",
    projectCreatePending: false,
    projectRequestVersion: 0,
    projectOffset: 0,
    projectHasMore: false,
    projectLoadingMore: false,
    sessions: [],
    selectedSessionId: null,
    sessionLoadState: "no-project",
    sessionError: "",
    sessionCreatePending: false,
    sessionRequestVersion: 0,
    sessionOffset: 0,
    sessionHasMore: false,
    sessionLoadingMore: false,
    tasks: [],
    taskLoadState: "idle",
    taskError: "",
    taskCreatePending: false,
    taskCreationUnconfirmed: false,
    taskRequestVersion: 0,
    taskOffset: 0,
    taskHasMore: false,
    taskLoadingMore: false,
    approvals: [],
    approvalLoadState: "idle",
    approvalError: "",
    approvalRequestVersion: 0,
    approvalOffset: 0,
    approvalHasMore: false,
    approvalLoadingMore: false,
    approvalPendingIds: new Set(),
    approvalUncertainById: new Map(),
    approvalRecoveryPendingIds: new Set(),
    approvalReasons: new Map(),
    selectedTaskId: null,
    taskDetail: null,
    taskDetailLoadState: "closed",
    taskDetailError: "",
    taskDetailErrorStatus: 0,
    taskDetailRequestVersion: 0,
    taskDetailOrigin: null,
    events: [],
    lastLoadedSequence: 0,
    eventsLoadState: "idle",
    eventsError: "",
    eventsErrorStatus: 0,
    eventsRequestVersion: 0,
    hasMoreEvents: false,
    eventsLoadingMore: false,
    cancelPendingByTaskId: new Set(),
    cancelUncertainByTaskId: new Set(),
    cancelRequestedObserved: false,
    processStopConfirmedObserved: false,
    historyTasks: [],
    historyLoadState: "idle",
    historyError: "",
    historyStatusFilter: "",
    historyRequestVersion: 0,
    historyFetchedCount: 0,
    historyNextOffset: 0,
    historyHasMore: false,
    historyLoadingMore: false,
    historyInitialized: false,
  };
  let currentView = "initializing";
  let resolveReady;
  const ready = new Promise((resolve) => {
    resolveReady = resolve;
  });
  const taskDetailRefreshesInFlight = new Map();
  const taskAutoRefresh = {
    timerId: null,
    taskId: null,
    generation: null,
    token: 0,
    inFlight: null,
    active: false,
    mode: "idle",
    failureCount: 0,
    terminalEventRetryCount: 0,
  };

  class ApiError extends Error {
    constructor({
      status = 0,
      code = "request_failed",
      message = "请求失败。",
      detail = null,
    }) {
      super(message);
      this.name = "ApiError";
      this.status = status;
      this.code = code;
      this.detail = detail;
    }
  }

  function setAuthState(status) {
    auth.status = status;
    elements.body.dataset.authState = status;
  }

  function setMessage(element, text, tone = "info") {
    element.textContent = text;
    element.dataset.tone = tone;
  }

  function clearAuthentication() {
    auth.user = null;
    auth.csrfToken = null;
    elements.currentUser.textContent = "";
    elements.currentUser.hidden = true;
    elements.logoutButton.hidden = true;
  }

  function invalidateAuthenticationRequest() {
    auth.initializationVersion += 1;
    auth.initializationPending = false;
    elements.authRetryButton.disabled = false;
  }

  function showView(name) {
    const hasView = views.some((view) => view.dataset.view === name);
    if (!hasView) {
      return false;
    }

    currentView = name;
    for (const view of views) {
      view.hidden = view.dataset.view !== name;
    }
    elements.bottomNav.hidden = name !== "main";
    return true;
  }

  function getCurrentView() {
    return currentView;
  }

  function showUnauthenticated(message = "", tone = "info") {
    invalidateAuthenticationRequest();
    resetWorkspaceState();
    clearAuthentication();
    setAuthState("unauthenticated");
    elements.loginForm.hidden = false;
    elements.authErrorPanel.hidden = true;
    elements.loginPassword.value = "";
    setMessage(elements.loginMessage, message, tone);
    showView("login");
  }

  function showInitializationError(message) {
    setAuthState("error");
    elements.loginForm.hidden = true;
    elements.authErrorPanel.hidden = false;
    setMessage(elements.authErrorMessage, message, "error");
    setMessage(elements.loginMessage, "", "info");
    showView("login");
  }

  function showAuthenticated(user, csrfToken) {
    invalidateAuthenticationRequest();
    auth.user = user;
    auth.csrfToken = csrfToken;
    setAuthState("authenticated");
    elements.currentUser.textContent =
      user.display_name && user.display_name !== user.username
        ? `${user.display_name} (${user.username})`
        : user.username;
    elements.currentUser.hidden = false;
    elements.logoutButton.hidden = false;
    elements.logoutButton.disabled = false;
    elements.logoutButton.textContent = "退出";
    elements.loginForm.hidden = false;
    elements.authErrorPanel.hidden = true;
    elements.loginPassword.value = "";
    setMessage(elements.loginMessage, "", "info");
    setMessage(elements.mainMessage, "", "info");
    resetWorkspaceState();
    showView("main");
  }

  function messageForStatus(status) {
    if (status === 401) {
      return "登录状态已失效，请重新登录。";
    }
    if (status === 403) {
      return "没有权限执行此操作。";
    }
    if (status === 409) {
      return "当前状态已发生变化，请刷新后重试。";
    }
    if (status === 422) {
      return "请求内容无效，请检查输入。";
    }
    if (status === 429) {
      return "请求过于频繁，请稍后再试。";
    }
    if (status >= 500) {
      return "RemoteAgent 服务暂时不可用，请稍后重试。";
    }
    return `请求失败（HTTP ${status}）。`;
  }

  function resolveApiUrl(path) {
    if (
      typeof path !== "string" ||
      !path.startsWith("/api/") ||
      path.startsWith("//")
    ) {
      throw new ApiError({
        status: 0,
        code: "invalid_api_path",
        message: "API 路径无效。",
      });
    }

    const url = new URL(path, window.location.origin);
    if (
      url.origin !== window.location.origin ||
      !url.pathname.startsWith("/api/")
    ) {
      throw new ApiError({
        status: 0,
        code: "invalid_api_path",
        message: "只允许访问同源 RemoteAgent API。",
      });
    }
    return `${url.pathname}${url.search}`;
  }

  function createHttpError(status, payload) {
    const detail =
      payload &&
      typeof payload === "object" &&
      Object.prototype.hasOwnProperty.call(payload, "detail")
        ? payload.detail
        : payload;
    return new ApiError({
      status,
      code: `http_${status}`,
      message: messageForStatus(status),
      detail,
    });
  }

  async function readResponse(response) {
    const text = await response.text();
    const contentType = (
      response.headers.get("content-type") || ""
    ).toLowerCase();

    if (!text) {
      return null;
    }
    if (contentType.includes("application/json")) {
      try {
        return JSON.parse(text);
      } catch (error) {
        if (response.ok) {
          throw new ApiError({
            status: response.status,
            code: "invalid_json_response",
            message: "服务返回了无法解析的数据。",
          });
        }
        return text;
      }
    }
    return text;
  }

  async function performRequest(
    path,
    options = {},
    { csrf = true, handleUnauthorized = true } = {},
  ) {
    const url = resolveApiUrl(path);
    const method = String(options.method || "GET").toUpperCase();
    const headers = { Accept: "application/json" };
    const request = {
      method,
      credentials: "same-origin",
      headers,
    };

    if (options.json !== undefined) {
      request.body = JSON.stringify(options.json);
      headers["Content-Type"] = "application/json";
    }

    if (!SAFE_METHODS.has(method) && csrf) {
      if (!auth.csrfToken) {
        if (handleUnauthorized) {
          showUnauthenticated("登录状态已失效，请重新登录。", "error");
        }
        throw new ApiError({
          status: 401,
          code: "csrf_unavailable",
          message: "登录状态已失效，请重新登录。",
        });
      }
      headers["X-CSRF-Token"] = auth.csrfToken;
    }

    let response;
    try {
      response = await window.fetch(url, request);
    } catch (error) {
      throw new ApiError({
        status: 0,
        code: "network_error",
        message: "无法连接 RemoteAgent 服务，请检查网络或后端是否运行。",
        detail: error instanceof Error ? error.message : null,
      });
    }

    const payload = await readResponse(response);
    if (!response.ok) {
      const error = createHttpError(response.status, payload);
      if (response.status === 401 && handleUnauthorized) {
        showUnauthenticated("会话已失效，请重新登录。", "error");
      }
      throw error;
    }
    return payload;
  }

  function apiRequest(path, options = {}) {
    return performRequest(path, options, {
      csrf: true,
      handleUnauthorized: true,
    });
  }

  function createTextElement(tagName, className, text = "") {
    const element = document.createElement(tagName);
    element.className = className;
    element.textContent = text;
    return element;
  }

  function createStatusBadge(status) {
    const labels = {
      active: "可用",
      archived: "已归档",
      closed: "已关闭",
      pending: "待审批",
      approved: "已批准",
      rejected: "已拒绝",
      expired: "已过期",
      pending_approval: "等待审批",
      queued: "已进入队列",
      running: "正在执行",
      succeeded: "执行成功",
      failed: "执行失败",
      cancelled: "已取消",
      timed_out: "执行超时",
      interrupted: "执行中断",
    };
    const label = labels[status] || "未知状态";
    const badge = createTextElement("span", "status-badge", label);
    badge.dataset.status = status || "unknown";
    return badge;
  }

  function projectTypeLabel(value) {
    if (value === "mapped") {
      return "已有路径映射";
    }
    if (value === "managed") {
      return "RemoteAgent 项目";
    }
    return "未知类型";
  }

  function formatTimestamp(value) {
    if (!value) {
      return "";
    }
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) {
      return String(value);
    }
    const pad = (part) => String(part).padStart(2, "0");
    return (
      `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ` +
      `${pad(date.getHours())}:${pad(date.getMinutes())}`
    );
  }

  function isValidProject(value) {
    return (
      value &&
      typeof value === "object" &&
      typeof value.id === "string" &&
      typeof value.name === "string" &&
      typeof value.project_type === "string" &&
      typeof value.status === "string" &&
      typeof value.root_path === "string"
    );
  }

  function isValidSession(value) {
    return (
      value &&
      typeof value === "object" &&
      typeof value.id === "string" &&
      typeof value.project_id === "string" &&
      typeof value.status === "string"
    );
  }

  function isValidTask(value) {
    return (
      value &&
      typeof value === "object" &&
      typeof value.id === "string" &&
      (value.project_id === null ||
        typeof value.project_id === "string") &&
      typeof value.session_id === "string" &&
      typeof value.task_type === "string" &&
      typeof value.description === "string" &&
      typeof value.status === "string"
    );
  }

  function isValidApproval(value) {
    return (
      value &&
      typeof value === "object" &&
      typeof value.id === "string" &&
      typeof value.task_id === "string" &&
      typeof value.approval_type === "string" &&
      typeof value.status === "string" &&
      value.request_details &&
      typeof value.request_details === "object"
    );
  }

  function mergeById(current, incoming) {
    const merged = [];
    const seen = new Set();
    for (const item of [...current, ...incoming]) {
      if (!item || seen.has(item.id)) {
        continue;
      }
      seen.add(item.id);
      merged.push(item);
    }
    return merged;
  }

  function upsertById(current, item) {
    const index = current.findIndex((entry) => entry.id === item.id);
    if (index >= 0) {
      const next = current.slice();
      next[index] = item;
      return next;
    }
    return [item, ...current];
  }

  function selectedProject() {
    return (
      workspace.projects.find(
        (project) => project.id === workspace.selectedProjectId,
      ) || null
    );
  }

  function selectedSession() {
    return (
      workspace.sessions.find(
        (session) => session.id === workspace.selectedSessionId,
      ) || null
    );
  }

  function setProjectFormPending(pending) {
    workspace.projectCreatePending = pending;
    elements.managedProjectSubmit.disabled = pending;
    elements.existingProjectSubmit.disabled = pending;
    elements.managedProjectSubmit.textContent = pending
      ? "正在创建…"
      : "创建项目";
    elements.existingProjectSubmit.textContent = pending
      ? "正在注册…"
      : "注册已有项目";
  }

  function syncSessionCreationControls() {
    const project = selectedProject();
    const canCreate = Boolean(
      auth.status === "authenticated" &&
        project &&
        project.status === "active",
    );
    elements.sessionCreateFieldset.disabled =
      !canCreate || workspace.sessionCreatePending;
    elements.sessionSubmit.disabled =
      !canCreate || workspace.sessionCreatePending;
    elements.sessionSubmit.textContent = workspace.sessionCreatePending
      ? "正在创建…"
      : "创建会话";

    if (!project) {
      elements.sessionCreateHelp.textContent = "请先选择一个可用项目。";
    } else if (project.status !== "active") {
      elements.sessionCreateHelp.textContent =
        "已归档项目可以浏览会话，但不能创建新会话。";
    } else if (workspace.sessionCreatePending) {
      elements.sessionCreateHelp.textContent = "正在提交会话创建请求…";
    } else {
      elements.sessionCreateHelp.textContent =
        "会话创建后可在后续批次用于 Codex 任务。";
    }
  }

  function renderSelectionSummary() {
    const project = selectedProject();
    const session = selectedSession();
    elements.selectedProjectSummary.textContent = project
      ? project.name
      : "未选择";
    elements.selectedSessionSummary.textContent = session
      ? session.title || "未命名会话"
      : "未选择";
  }

  function renderProjectList() {
    elements.projectList.textContent = "";
    for (const project of workspace.projects) {
      const item = document.createElement("article");
      item.className = "resource-item";
      item.dataset.projectId = project.id;
      item.dataset.selected = String(
        project.id === workspace.selectedProjectId,
      );

      const main = createTextElement("div", "resource-main");
      const header = createTextElement("div", "resource-header");
      header.appendChild(
        createTextElement(
          "h4",
          "resource-title",
          project.name || "未命名项目",
        ),
      );
      header.appendChild(createStatusBadge(project.status));
      main.appendChild(header);

      if (project.description) {
        main.appendChild(
          createTextElement(
            "p",
            "resource-description",
            project.description,
          ),
        );
      }
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `类型：${projectTypeLabel(project.project_type)}`,
        ),
      );
      main.appendChild(
        createTextElement(
          "p",
          "resource-path path",
          `路径：${project.root_path}`,
        ),
      );

      const isSelected = project.id === workspace.selectedProjectId;
      const button = createTextElement(
        "button",
        "resource-button",
        isSelected ? "已选择" : "选择项目",
      );
      button.type = "button";
      button.disabled =
        isSelected ||
        workspace.sessionCreatePending ||
        workspace.taskCreatePending;
      button.addEventListener("click", () => {
        selectProject(project.id);
      });

      item.appendChild(main);
      item.appendChild(button);
      elements.projectList.appendChild(item);
    }
  }

  function renderProjectState() {
    elements.projectLoadStatus.dataset.state = workspace.projectLoadState;
    elements.projectRetryButton.hidden = true;
    elements.projectLoadMoreButton.hidden = true;
    elements.projectLoadMoreButton.disabled =
      workspace.projectLoadingMore || workspace.projectCreatePending;
    elements.projectLoadMoreButton.textContent = workspace.projectLoadingMore
      ? "正在加载…"
      : "加载更多项目";

    if (workspace.projectLoadState === "loading") {
      setMessage(elements.projectLoadStatus, "正在加载项目…");
      elements.projectList.textContent = "";
    } else if (workspace.projectLoadState === "empty") {
      setMessage(elements.projectLoadStatus, "当前用户还没有项目。");
      elements.projectList.textContent = "";
    } else if (workspace.projectLoadState === "error") {
      setMessage(
        elements.projectLoadStatus,
        workspace.projectError || "项目加载失败。",
        "error",
      );
      elements.projectRetryButton.hidden = false;
      elements.projectList.textContent = "";
    } else if (workspace.projectLoadState === "ready") {
      const suffix = workspace.projectHasMore ? "，可继续加载。" : "。";
      setMessage(
        elements.projectLoadStatus,
        `已加载 ${workspace.projects.length} 个项目${suffix}`,
      );
      renderProjectList();
      elements.projectLoadMoreButton.hidden = !workspace.projectHasMore;
    } else {
      setMessage(elements.projectLoadStatus, "尚未加载项目。");
      elements.projectList.textContent = "";
    }
    renderSelectionSummary();
    syncSessionCreationControls();
    if (workspace.historyInitialized) {
      renderHistoryState();
    }
  }

  function renderSessionList() {
    elements.sessionList.textContent = "";
    for (const session of workspace.sessions) {
      const item = document.createElement("article");
      item.className = "resource-item";
      item.dataset.sessionId = session.id;
      item.dataset.selected = String(
        session.id === workspace.selectedSessionId,
      );

      const main = createTextElement("div", "resource-main");
      const header = createTextElement("div", "resource-header");
      header.appendChild(
        createTextElement(
          "h4",
          "resource-title",
          session.title || "未命名会话",
        ),
      );
      header.appendChild(createStatusBadge(session.status));
      main.appendChild(header);
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `创建时间：${formatTimestamp(session.created_at) || "未知"}`,
        ),
      );
      if (session.last_activity_at) {
        main.appendChild(
          createTextElement(
            "p",
            "resource-meta",
            `最近活动：${formatTimestamp(session.last_activity_at)}`,
          ),
        );
      }

      const isSelected = session.id === workspace.selectedSessionId;
      const isClosed = session.status !== "active";
      const button = createTextElement(
        "button",
        "resource-button",
        isClosed ? "已关闭" : isSelected ? "已选择" : "选择会话",
      );
      button.type = "button";
      button.disabled =
        isClosed ||
        isSelected ||
        workspace.taskCreatePending ||
        workspace.sessionCreatePending;
      button.addEventListener("click", () => {
        selectSession(session.id);
      });

      item.appendChild(main);
      item.appendChild(button);
      elements.sessionList.appendChild(item);
    }
  }

  function renderSessionState() {
    elements.sessionLoadStatus.dataset.state = workspace.sessionLoadState;
    elements.sessionRetryButton.hidden = true;
    elements.sessionLoadMoreButton.hidden = true;
    elements.sessionLoadMoreButton.disabled =
      workspace.sessionLoadingMore || workspace.sessionCreatePending;
    elements.sessionLoadMoreButton.textContent = workspace.sessionLoadingMore
      ? "正在加载…"
      : "加载更多会话";

    if (workspace.sessionLoadState === "no-project") {
      setMessage(elements.sessionLoadStatus, "请先选择一个项目。");
      elements.sessionList.textContent = "";
    } else if (workspace.sessionLoadState === "loading") {
      setMessage(elements.sessionLoadStatus, "正在加载会话…");
      elements.sessionList.textContent = "";
    } else if (workspace.sessionLoadState === "empty") {
      setMessage(elements.sessionLoadStatus, "该项目还没有会话。");
      elements.sessionList.textContent = "";
    } else if (workspace.sessionLoadState === "error") {
      setMessage(
        elements.sessionLoadStatus,
        workspace.sessionError || "会话加载失败。",
        "error",
      );
      elements.sessionRetryButton.hidden = false;
      elements.sessionList.textContent = "";
    } else if (workspace.sessionLoadState === "ready") {
      const suffix = workspace.sessionHasMore ? "，可继续加载。" : "。";
      setMessage(
        elements.sessionLoadStatus,
        `已加载 ${workspace.sessions.length} 个会话${suffix}`,
      );
      renderSessionList();
      elements.sessionLoadMoreButton.hidden = !workspace.sessionHasMore;
    }
    renderSelectionSummary();
    syncSessionCreationControls();
    if (workspace.historyInitialized) {
      renderHistoryState();
    }
  }

  function resetSessionState() {
    workspace.sessionRequestVersion += 1;
    workspace.sessions = [];
    workspace.selectedSessionId = null;
    workspace.sessionLoadState = "no-project";
    workspace.sessionError = "";
    workspace.sessionOffset = 0;
    workspace.sessionHasMore = false;
    workspace.sessionLoadingMore = false;
    resetTaskState();
    resetTaskDetailState();
    renderSessionState();
  }

  function reconcileProjectSelection() {
    const selected = selectedProject();
    if (!selected) {
      workspace.selectedProjectId = null;
      workspace.selectedSessionId = null;
      workspace.sessions = [];
      workspace.sessionLoadState = "no-project";
      workspace.sessionHasMore = false;
      workspace.sessionOffset = 0;
      workspace.sessionRequestVersion += 1;
    } else if (
      workspace.selectedSessionId &&
      !workspace.sessions.some(
        (session) =>
          session.id === workspace.selectedSessionId &&
          session.status === "active",
      )
    ) {
      workspace.selectedSessionId = null;
    }
    renderSelectionSummary();
    syncSessionCreationControls();
  }

  function resetWorkspaceState() {
    workspace.generation += 1;
    workspace.projectRequestVersion += 1;
    workspace.sessionRequestVersion += 1;
    workspace.taskRequestVersion += 1;
    workspace.approvalRequestVersion += 1;
    workspace.projects = [];
    workspace.selectedProjectId = null;
    workspace.projectLoadState = "idle";
    workspace.projectError = "";
    workspace.projectCreatePending = false;
    workspace.projectOffset = 0;
    workspace.projectHasMore = false;
    workspace.projectLoadingMore = false;
    workspace.sessions = [];
    workspace.selectedSessionId = null;
    workspace.sessionLoadState = "no-project";
    workspace.sessionError = "";
    workspace.sessionCreatePending = false;
    workspace.sessionOffset = 0;
    workspace.sessionHasMore = false;
    workspace.sessionLoadingMore = false;
    workspace.tasks = [];
    workspace.taskLoadState = "idle";
    workspace.taskError = "";
    workspace.taskCreatePending = false;
    workspace.taskCreationUnconfirmed = false;
    workspace.taskOffset = 0;
    workspace.taskHasMore = false;
    workspace.taskLoadingMore = false;
    workspace.approvals = [];
    workspace.approvalLoadState = "idle";
    workspace.approvalError = "";
    workspace.approvalOffset = 0;
    workspace.approvalHasMore = false;
    workspace.approvalLoadingMore = false;
    workspace.approvalPendingIds.clear();
    workspace.approvalUncertainById.clear();
    workspace.approvalRecoveryPendingIds.clear();
    workspace.approvalReasons.clear();
    workspace.cancelPendingByTaskId.clear();
    workspace.cancelUncertainByTaskId.clear();
    resetTaskDetailState();
    resetHistoryState();

    elements.managedProjectForm.reset();
    elements.existingProjectForm.reset();
    elements.sessionForm.reset();
    elements.taskForm.reset();
    setMessage(elements.projectMessage, "", "info");
    setMessage(elements.managedProjectMessage, "", "info");
    setMessage(elements.existingProjectMessage, "", "info");
    setMessage(elements.sessionMessage, "", "info");
    setMessage(elements.sessionCreateMessage, "", "info");
    setMessage(elements.taskMessage, "", "info");
    setMessage(elements.taskCreateMessage, "", "info");
    setMessage(elements.approvalMessage, "", "info");
    elements.projectList.textContent = "";
    elements.sessionList.textContent = "";
    elements.taskList.textContent = "";
    elements.approvalList.textContent = "";
    setProjectFormPending(false);
    renderProjectState();
    renderSessionState();
    renderTaskState();
    renderApprovalState();
  }

  function resourceError(error, context) {
    if (!(error instanceof ApiError)) {
      return "请求失败，请稍后重试。";
    }
    if (error.status === 0) {
      return error.message;
    }
    if (error.status === 403) {
      return context === "project-create"
        ? "该路径不在后端配置的允许范围内，或当前账户无权限。"
        : "没有权限执行此操作。";
    }
    if (error.status === 404) {
      return "资源不存在或当前账户无权访问。";
    }
    if (error.status === 409) {
      return context === "project-create"
        ? "项目名称、路径或目录存在冲突，请更换后重试。"
        : "资源状态冲突，请刷新列表后重试。";
    }
    if (error.status === 422) {
      return context === "project-create"
        ? "项目名称、路径或描述不符合要求。"
        : context === "session-create"
          ? "会话标题或项目参数无效。"
          : context === "task-create"
            ? "任务描述或请求参数无效。"
          : "列表查询参数无效。";
    }
    if (error.status === 429) {
      return "请求过于频繁，请稍后再试。";
    }
    return error.message;
  }

  function requestIsCurrent(generation, version, kind) {
    if (
      generation !== workspace.generation ||
      auth.status !== "authenticated"
    ) {
      return false;
    }
    return kind === "project"
      ? version === workspace.projectRequestVersion
      : version === workspace.sessionRequestVersion;
  }

  async function loadProjects({ mode = "initial", ensureProject = null } = {}) {
    if (
      mode === "more" &&
      (workspace.projectLoadingMore || !workspace.projectHasMore)
    ) {
      return null;
    }

    const generation = workspace.generation;
    const version = ++workspace.projectRequestVersion;
    if (mode === "more") {
      workspace.projectLoadingMore = true;
    } else if (mode === "initial") {
      workspace.projectLoadingMore = false;
      workspace.projects = [];
      workspace.projectOffset = 0;
      workspace.projectHasMore = false;
      workspace.projectLoadState = "loading";
      workspace.projectError = "";
    }
    renderProjectState();

    const offset = mode === "more" ? workspace.projectOffset : 0;
    try {
      const data = await apiRequest(
        `/api/projects?offset=${offset}&limit=${PAGE_SIZE}`,
        { method: "GET" },
      );
      if (!requestIsCurrent(generation, version, "project")) {
        return null;
      }
      if (!Array.isArray(data) || !data.every(isValidProject)) {
        throw new ApiError({
          status: 502,
          code: "invalid_project_list",
          message: "服务返回的项目列表格式无效。",
        });
      }

      const ensured =
        ensureProject && isValidProject(ensureProject) ? [ensureProject] : [];
      const incoming = mode === "more" ? data : [...ensured, ...data];
      workspace.projects =
        mode === "more"
          ? mergeById(workspace.projects, incoming)
          : mergeById([], incoming);
      workspace.projectOffset = workspace.projects.length;
      workspace.projectHasMore = data.length === PAGE_SIZE;
      workspace.projectLoadState =
        workspace.projects.length > 0 ? "ready" : "empty";
      reconcileProjectSelection();
      return data;
    } catch (error) {
      if (!requestIsCurrent(generation, version, "project")) {
        return null;
      }
      if (error instanceof ApiError && error.status === 401) {
        return null;
      }
      if (mode === "refresh" && workspace.projects.length > 0) {
        setMessage(
          elements.projectMessage,
          "项目已创建，但列表刷新失败。",
          "error",
        );
        return null;
      }
      if (mode === "more") {
        setMessage(
          elements.projectMessage,
          "加载更多项目失败，已保留现有列表。",
          "error",
        );
        return null;
      }
      workspace.projectLoadState = "error";
      workspace.projectError = resourceError(error, "project-list");
      return null;
    } finally {
      if (requestIsCurrent(generation, version, "project")) {
        workspace.projectLoadingMore = false;
        renderProjectState();
      }
    }
  }

  async function loadSessions(
    projectId,
    { mode = "initial", ensureSession = null } = {},
  ) {
    if (!projectId) {
      resetSessionState();
      return null;
    }
    if (
      mode === "more" &&
      (workspace.sessionLoadingMore || !workspace.sessionHasMore)
    ) {
      return null;
    }

    const generation = workspace.generation;
    const version = ++workspace.sessionRequestVersion;
    if (mode === "more") {
      workspace.sessionLoadingMore = true;
    } else if (mode === "initial") {
      workspace.sessionLoadingMore = false;
      workspace.sessions = [];
      workspace.selectedSessionId = null;
      workspace.sessionOffset = 0;
      workspace.sessionHasMore = false;
      workspace.sessionLoadState = "loading";
      workspace.sessionError = "";
    }
    renderSessionState();

    const offset = mode === "more" ? workspace.sessionOffset : 0;
    try {
      const data = await apiRequest(
        `/api/sessions?offset=${offset}&limit=${PAGE_SIZE}&project_id=${encodeURIComponent(projectId)}`,
        { method: "GET" },
      );
      if (
        !requestIsCurrent(generation, version, "session") ||
        workspace.selectedProjectId !== projectId
      ) {
        return null;
      }
      if (
        !Array.isArray(data) ||
        !data.every(
          (item) => isValidSession(item) && item.project_id === projectId,
        )
      ) {
        throw new ApiError({
          status: 502,
          code: "invalid_session_list",
          message: "服务返回的会话列表格式无效。",
        });
      }

      const ensured =
        ensureSession && isValidSession(ensureSession) ? [ensureSession] : [];
      const incoming = mode === "more" ? data : [...ensured, ...data];
      workspace.sessions =
        mode === "more"
          ? mergeById(workspace.sessions, incoming)
          : mergeById([], incoming);
      workspace.sessionOffset = workspace.sessions.length;
      workspace.sessionHasMore = data.length === PAGE_SIZE;
      workspace.sessionLoadState =
        workspace.sessions.length > 0 ? "ready" : "empty";
      if (
        workspace.selectedSessionId &&
        !workspace.sessions.some(
          (session) =>
            session.id === workspace.selectedSessionId &&
            session.status === "active",
        )
      ) {
        workspace.selectedSessionId = null;
      }
      return data;
    } catch (error) {
      if (
        !requestIsCurrent(generation, version, "session") ||
        workspace.selectedProjectId !== projectId
      ) {
        return null;
      }
      if (error instanceof ApiError && error.status === 401) {
        return null;
      }
      if (mode === "refresh" && workspace.sessions.length > 0) {
        setMessage(
          elements.sessionMessage,
          "会话已创建，但列表刷新失败。",
          "error",
        );
        return null;
      }
      if (mode === "more") {
        setMessage(
          elements.sessionMessage,
          "加载更多会话失败，已保留现有列表。",
          "error",
        );
        return null;
      }
      workspace.sessionLoadState = "error";
      workspace.sessionError = resourceError(error, "session-list");
      return null;
    } finally {
      if (
        requestIsCurrent(generation, version, "session") &&
        workspace.selectedProjectId === projectId
      ) {
        workspace.sessionLoadingMore = false;
        renderSessionState();
      }
    }
  }

  function taskStatusLabel(status) {
    const labels = {
      pending_approval: "等待审批",
      queued: "已进入队列",
      running: "正在执行",
      succeeded: "执行成功",
      failed: "执行失败",
      cancelled: "已取消",
      timed_out: "执行超时",
      interrupted: "执行中断",
    };
    return labels[status] || "未知状态";
  }

  function policyRiskLabel(risk) {
    if (!risk || typeof risk !== "string") {
      return "";
    }
    const labels = {
      low: "低风险",
      medium: "中风险",
      high: "高风险",
      critical: "严重风险",
    };
    return labels[risk] || `未知风险（${risk}）`;
  }

  function syncTaskCreationControls() {
    const project = selectedProject();
    const session = selectedSession();
    const canCreate = Boolean(
      auth.status === "authenticated" &&
        project &&
        project.status === "active" &&
        session &&
        session.status === "active" &&
        session.project_id === project.id,
    );
    const blocked =
      !canCreate ||
      workspace.taskCreatePending ||
      workspace.taskCreationUnconfirmed;
    elements.taskCreateFieldset.disabled = blocked;
    elements.taskSubmit.disabled = blocked;
    elements.taskSubmit.textContent = workspace.taskCreatePending
      ? "正在创建…"
      : "创建任务";

    if (workspace.taskCreatePending) {
      elements.taskCreateHint.textContent = "正在提交任务创建请求…";
    } else if (workspace.taskCreationUnconfirmed) {
      elements.taskCreateHint.textContent =
        "任务创建结果未确认，请先刷新任务列表核对。";
    } else if (!project) {
      elements.taskCreateHint.textContent = "请先选择一个可用项目。";
    } else if (project.status !== "active") {
      elements.taskCreateHint.textContent =
        "已归档项目不能创建任务。";
    } else if (!session) {
      elements.taskCreateHint.textContent = "请先选择一个可用会话。";
    } else if (session.status !== "active") {
      elements.taskCreateHint.textContent = "已关闭会话不能创建任务。";
    } else if (session.project_id !== project.id) {
      elements.taskCreateHint.textContent =
        "当前会话不属于已选择的项目。";
    } else {
      elements.taskCreateHint.textContent =
        "将创建一个 Generic Codex 任务，创建后等待当前用户审批。";
    }
  }

  function createTaskCard(
    task,
    { showProjectSession = false, origin = "session-task" } = {},
  ) {
    const item = document.createElement("article");
    item.className = "resource-item task-item";
    item.dataset.taskId = task.id;

    const main = createTextElement("div", "resource-main");
    const header = createTextElement("div", "resource-header");
    header.appendChild(
      createTextElement(
        "h4",
        "resource-title",
        task.task_type || "未命名任务类型",
      ),
    );
    header.appendChild(createStatusBadge(task.status));
    main.appendChild(header);
    main.appendChild(
      createTextElement("p", "task-description", task.description || ""),
    );
    main.appendChild(
      createTextElement("p", "resource-meta", `任务 ID：${task.id}`),
    );
    if (showProjectSession) {
      const project = workspace.projects.find(
        (entry) => entry.id === task.project_id,
      );
      const session = workspace.sessions.find(
        (entry) => entry.id === task.session_id,
      );
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta path",
          `项目：${
            task.project_id === null
              ? "Projectless（无项目）"
              : project
                ? project.name
                : task.project_id
          }`,
        ),
      );
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta path",
          `会话：${
            session ? session.title || "未命名会话" : task.session_id
          }`,
        ),
      );
    }
    main.appendChild(
      createTextElement(
        "p",
        "resource-meta",
        `Agent：${task.agent_type || "后端默认"}`,
      ),
    );
    main.appendChild(
      createTextElement(
        "p",
        "resource-meta",
        `创建时间：${formatTimestamp(task.created_at) || "未知"}`,
      ),
    );
    if (task.queued_at) {
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `排队时间：${formatTimestamp(task.queued_at)}`,
        ),
      );
    }
    if (task.started_at) {
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `开始时间：${formatTimestamp(task.started_at)}`,
        ),
      );
    }
    if (task.finished_at) {
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `结束时间：${formatTimestamp(task.finished_at)}`,
        ),
      );
    }

    const policy =
      task.policy_decision_json &&
      typeof task.policy_decision_json === "object"
        ? task.policy_decision_json
        : null;
    if (policy && typeof policy.risk === "string") {
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `Policy 风险：${policyRiskLabel(policy.risk)}`,
        ),
      );
    }
    if (task.result_summary) {
      main.appendChild(
        createTextElement(
          "p",
          "resource-summary summary",
          `结果摘要：${task.result_summary}`,
        ),
      );
    }
    if (task.error_message) {
      main.appendChild(
        createTextElement(
          "p",
          "resource-error",
          `错误：${task.error_message}`,
        ),
      );
    }
    if (task.exit_code !== null && task.exit_code !== undefined) {
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `退出码：${task.exit_code}`,
        ),
      );
    }

    const detailButton = createTextElement(
      "button",
      "resource-button",
      "查看详情",
    );
    detailButton.type = "button";
    detailButton.addEventListener("click", () => {
      openTaskDetail(task.id, { origin });
    });
    item.appendChild(main);
    item.appendChild(detailButton);
    return item;
  }

  function renderTaskList() {
    elements.taskList.textContent = "";
    for (const task of workspace.tasks) {
      elements.taskList.appendChild(
        createTaskCard(task, {
          showProjectSession: false,
          origin: "session-task",
        }),
      );
    }
  }

  function resetHistoryState() {
    workspace.historyRequestVersion += 1;
    workspace.historyTasks = [];
    workspace.historyLoadState = "idle";
    workspace.historyError = "";
    workspace.historyStatusFilter = "";
    workspace.historyFetchedCount = 0;
    workspace.historyNextOffset = 0;
    workspace.historyHasMore = false;
    workspace.historyLoadingMore = false;
    workspace.historyInitialized = false;
    elements.historyStatusFilter.value = "";
    setMessage(elements.historyMessage, "", "info");
    renderHistoryState();
  }

  function renderHistoryState() {
    elements.historyLoadStatus.dataset.state = workspace.historyLoadState;
    elements.historyRefreshButton.hidden =
      workspace.historyLoadState === "idle" ||
      workspace.historyLoadState === "loading";
    elements.historyRefreshButton.disabled = workspace.historyLoadingMore;
    elements.historyRefreshButton.textContent = workspace.historyLoadingMore
      ? "正在刷新…"
      : "刷新历史任务";
    elements.historyLoadMoreButton.hidden =
      workspace.historyLoadState !== "ready" ||
      !workspace.historyHasMore;
    elements.historyLoadMoreButton.disabled = workspace.historyLoadingMore;
    elements.historyLoadMoreButton.textContent = workspace.historyLoadingMore
      ? "正在加载…"
      : "加载更多历史";

    if (workspace.historyLoadState === "loading") {
      setMessage(elements.historyLoadStatus, "正在加载历史任务…");
      elements.historyList.textContent = "";
    } else if (workspace.historyLoadState === "empty") {
      setMessage(elements.historyLoadStatus, "当前筛选没有历史任务。");
      elements.historyList.textContent = "";
    } else if (workspace.historyLoadState === "error") {
      setMessage(
        elements.historyLoadStatus,
        workspace.historyError || "历史任务加载失败。",
        "error",
      );
      elements.historyList.textContent = "";
    } else if (workspace.historyLoadState === "ready") {
      const suffix = workspace.historyHasMore ? "，可继续加载。" : "。";
      setMessage(
        elements.historyLoadStatus,
        `已加载 ${workspace.historyTasks.length} 条历史任务${suffix}`,
      );
      elements.historyList.textContent = "";
      for (const task of workspace.historyTasks) {
        elements.historyList.appendChild(
          createTaskCard(task, {
            showProjectSession: true,
            origin: "history",
          }),
        );
      }
    } else {
      setMessage(elements.historyLoadStatus, "尚未加载历史任务。");
      elements.historyList.textContent = "";
    }
  }

  function historyFilterQuery(offset) {
    const statusPart = workspace.historyStatusFilter
      ? `&status=${encodeURIComponent(workspace.historyStatusFilter)}`
      : "";
    return `/api/tasks?offset=${offset}&limit=${PAGE_SIZE}${statusPart}`;
  }

  async function loadHistory({ mode = "initial" } = {}) {
    if (auth.status !== "authenticated") {
      return false;
    }
    if (
      mode === "more" &&
      (workspace.historyLoadingMore || !workspace.historyHasMore)
    ) {
      return false;
    }

    const generation = workspace.generation;
    const version = ++workspace.historyRequestVersion;
    const filter = workspace.historyStatusFilter;
    if (mode === "more") {
      workspace.historyLoadingMore = true;
    } else if (mode === "initial") {
      workspace.historyTasks = [];
      workspace.historyFetchedCount = 0;
      workspace.historyNextOffset = 0;
      workspace.historyHasMore = false;
      workspace.historyLoadState = "loading";
      workspace.historyError = "";
    }
    setMessage(elements.historyMessage, "", "info");
    renderHistoryState();

    const offset =
      mode === "more" ? workspace.historyNextOffset : 0;
    try {
      const data = await apiRequest(historyFilterQuery(offset), {
        method: "GET",
      });
      if (
        generation !== workspace.generation ||
        version !== workspace.historyRequestVersion ||
        filter !== workspace.historyStatusFilter ||
        auth.status !== "authenticated"
      ) {
        return false;
      }
      if (!Array.isArray(data) || !data.every(isValidTask)) {
        throw new ApiError({
          status: 502,
          code: "invalid_history_list",
          message: "服务返回的历史任务列表格式无效。",
        });
      }

      const fetched = data.length;
      if (mode === "more") {
        workspace.historyTasks = mergeById(workspace.historyTasks, data);
        workspace.historyFetchedCount += fetched;
      } else {
        workspace.historyTasks = mergeById([], data);
        workspace.historyFetchedCount = fetched;
      }
      workspace.historyNextOffset = workspace.historyFetchedCount;
      workspace.historyHasMore = fetched === PAGE_SIZE;
      workspace.historyInitialized = true;
      workspace.historyLoadState =
        workspace.historyTasks.length > 0 ? "ready" : "empty";
      return true;
    } catch (error) {
      if (
        generation !== workspace.generation ||
        version !== workspace.historyRequestVersion ||
        filter !== workspace.historyStatusFilter
      ) {
        return false;
      }
      if (error instanceof ApiError && error.status === 401) {
        return false;
      }
      if (mode === "more") {
        setMessage(
          elements.historyMessage,
          "加载更多历史失败，已保留现有列表。",
          "error",
        );
        return false;
      }
      if (mode === "refresh" && workspace.historyTasks.length > 0) {
        setMessage(
          elements.historyMessage,
          "历史任务刷新失败，已保留现有列表。",
          "error",
        );
        return false;
      }
      workspace.historyLoadState = "error";
      workspace.historyError = resourceError(error, "history-list");
      return false;
    } finally {
      if (
        generation === workspace.generation &&
        version === workspace.historyRequestVersion &&
        filter === workspace.historyStatusFilter
      ) {
        workspace.historyLoadingMore = false;
        renderHistoryState();
      }
    }
  }

  function changeHistoryFilter(status) {
    workspace.historyStatusFilter = status;
    workspace.historyRequestVersion += 1;
    workspace.historyTasks = [];
    workspace.historyFetchedCount = 0;
    workspace.historyNextOffset = 0;
    workspace.historyHasMore = false;
    workspace.historyLoadState = "loading";
    workspace.historyError = "";
    setMessage(elements.historyMessage, "", "info");
    renderHistoryState();
    void loadHistory({ mode: "initial" });
  }

  function updateTaskInHistoryIfPresent(task) {
    if (
      !workspace.historyInitialized ||
      !isValidTask(task) ||
      !workspace.historyTasks.some((item) => item.id === task.id)
    ) {
      return;
    }
    const matches =
      !workspace.historyStatusFilter ||
      task.status === workspace.historyStatusFilter;
    if (matches) {
      workspace.historyTasks = workspace.historyTasks.map((item) =>
        item.id === task.id ? task : item,
      );
    } else {
      workspace.historyTasks = workspace.historyTasks.filter(
        (item) => item.id !== task.id,
      );
    }
    workspace.historyLoadState =
      workspace.historyTasks.length > 0 ? "ready" : "empty";
    renderHistoryState();
  }

  function renderTaskState() {
    elements.taskLoadStatus.dataset.state = workspace.taskLoadState;
    const hasSession = Boolean(selectedSession());
    elements.taskRefreshButton.hidden =
      !hasSession || workspace.taskLoadState === "loading";
    elements.taskRefreshButton.disabled =
      workspace.taskLoadingMore || workspace.taskCreatePending;
    elements.taskRefreshButton.textContent = workspace.taskLoadingMore
      ? "正在刷新…"
      : "刷新任务列表";
    elements.taskLoadMoreButton.hidden =
      workspace.taskLoadState !== "ready" || !workspace.taskHasMore;
    elements.taskLoadMoreButton.disabled =
      workspace.taskLoadingMore || workspace.taskCreatePending;
    elements.taskLoadMoreButton.textContent = workspace.taskLoadingMore
      ? "正在加载…"
      : "加载更多任务";

    if (workspace.taskLoadState === "loading") {
      setMessage(elements.taskLoadStatus, "正在加载任务…");
      elements.taskList.textContent = "";
    } else if (workspace.taskLoadState === "empty") {
      setMessage(elements.taskLoadStatus, "当前会话还没有任务。");
      elements.taskList.textContent = "";
    } else if (workspace.taskLoadState === "error") {
      setMessage(
        elements.taskLoadStatus,
        workspace.taskError || "任务加载失败。",
        "error",
      );
      elements.taskList.textContent = "";
    } else if (workspace.taskLoadState === "ready") {
      const suffix = workspace.taskHasMore ? "，可继续加载。" : "。";
      setMessage(
        elements.taskLoadStatus,
        `已加载 ${workspace.tasks.length} 个任务${suffix}`,
      );
      renderTaskList();
    } else {
      setMessage(elements.taskLoadStatus, "请先选择一个会话。");
      elements.taskList.textContent = "";
    }
    syncTaskCreationControls();
  }

  function resetTaskState() {
    workspace.taskRequestVersion += 1;
    workspace.tasks = [];
    workspace.taskLoadState = "idle";
    workspace.taskError = "";
    workspace.taskCreationUnconfirmed = false;
    workspace.taskOffset = 0;
    workspace.taskHasMore = false;
    workspace.taskLoadingMore = false;
    renderTaskState();
  }

  async function loadTasks(sessionId, { mode = "initial" } = {}) {
    if (!selectedSession() || workspace.selectedSessionId !== sessionId) {
      resetTaskState();
      return false;
    }
    if (mode === "more" && (workspace.taskLoadingMore || !workspace.taskHasMore)) {
      return false;
    }

    const generation = workspace.generation;
    const version = ++workspace.taskRequestVersion;
    const wasUnconfirmed = workspace.taskCreationUnconfirmed;
    if (mode === "more") {
      workspace.taskLoadingMore = true;
    } else if (mode === "initial") {
      workspace.taskLoadingMore = false;
      workspace.tasks = [];
      workspace.taskOffset = 0;
      workspace.taskHasMore = false;
      workspace.taskLoadState = "loading";
      workspace.taskError = "";
    }
    renderTaskState();

    const offset = mode === "more" ? workspace.taskOffset : 0;
    try {
      const data = await apiRequest(
        `/api/tasks?session_id=${encodeURIComponent(sessionId)}&offset=${offset}&limit=${PAGE_SIZE}`,
        { method: "GET" },
      );
      if (
        generation !== workspace.generation ||
        version !== workspace.taskRequestVersion ||
        workspace.selectedSessionId !== sessionId ||
        auth.status !== "authenticated"
      ) {
        return false;
      }
      if (
        !Array.isArray(data) ||
        !data.every(
          (item) => isValidTask(item) && item.session_id === sessionId,
        )
      ) {
        throw new ApiError({
          status: 502,
          code: "invalid_task_list",
          message: "服务返回的任务列表格式无效。",
        });
      }

      workspace.tasks =
        mode === "more" ? mergeById(workspace.tasks, data) : mergeById([], data);
      workspace.taskOffset = workspace.tasks.length;
      workspace.taskHasMore = data.length === PAGE_SIZE;
      workspace.taskLoadState =
        workspace.tasks.length > 0 ? "ready" : "empty";
      workspace.taskCreationUnconfirmed = false;
      if (wasUnconfirmed) {
        setMessage(
          elements.taskMessage,
          "任务列表已刷新，请核对任务创建结果。",
          "info",
        );
      }
      return true;
    } catch (error) {
      if (
        generation !== workspace.generation ||
        version !== workspace.taskRequestVersion ||
        workspace.selectedSessionId !== sessionId
      ) {
        return false;
      }
      if (error instanceof ApiError && error.status === 401) {
        return false;
      }
      if (mode === "more") {
        setMessage(
          elements.taskMessage,
          "加载更多任务失败，已保留现有列表。",
          "error",
        );
        return false;
      }
      if (mode === "refresh" && workspace.tasks.length > 0) {
        setMessage(
          elements.taskMessage,
          "任务列表刷新失败，已保留现有列表。",
          "error",
        );
        return false;
      }
      workspace.taskLoadState = "error";
      workspace.taskError = resourceError(error, "task-list");
      return false;
    } finally {
      if (
        generation === workspace.generation &&
        version === workspace.taskRequestVersion &&
        workspace.selectedSessionId === sessionId
      ) {
        workspace.taskLoadingMore = false;
        renderTaskState();
      }
    }
  }

  function updateExistingTaskInWorkspace(task) {
    if (!isValidTask(task)) {
      return;
    }
    updateTaskInHistoryIfPresent(task);
    if (task.session_id !== workspace.selectedSessionId) {
      return;
    }
    if (!workspace.tasks.some((item) => item.id === task.id)) {
      return;
    }
    workspace.tasks = workspace.tasks.map((item) =>
      item.id === task.id ? task : item,
    );
    renderTaskState();
  }

  async function createTask() {
    if (workspace.taskCreatePending || workspace.taskCreationUnconfirmed) {
      return;
    }
    const project = selectedProject();
    const session = selectedSession();
    if (
      auth.status !== "authenticated" ||
      !project ||
      project.status !== "active" ||
      !session ||
      session.status !== "active" ||
      session.project_id !== project.id
    ) {
      setMessage(
        elements.taskCreateMessage,
        "当前项目和会话不满足创建任务的条件。",
        "error",
      );
      return;
    }

    const description = elements.taskDescription.value.trim();
    if (!description) {
      setMessage(elements.taskCreateMessage, "请输入任务描述。", "error");
      return;
    }

    const generation = workspace.generation;
    const projectId = project.id;
    const sessionId = session.id;
    workspace.taskCreatePending = true;
    setMessage(elements.taskCreateMessage, "正在创建任务…", "info");
    setMessage(elements.taskMessage, "", "info");
    renderProjectList();
    renderSessionList();
    renderTaskState();

    try {
      const created = await apiRequest("/api/tasks", {
        method: "POST",
        json: {
          project_id: projectId,
          session_id: sessionId,
          agent_type: "codex",
          task_type: "agent_task",
          description,
        },
      });
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (
        !isValidTask(created) ||
        created.project_id !== projectId ||
        created.session_id !== sessionId
      ) {
        throw new ApiError({
          status: 502,
          code: "invalid_task_response",
          message: "服务返回的任务数据不完整。",
        });
      }

      const matchesCurrentSelection =
        workspace.selectedProjectId === projectId &&
        workspace.selectedSessionId === sessionId;
      if (matchesCurrentSelection) {
        workspace.tasks = upsertById(workspace.tasks, created);
        workspace.taskOffset = workspace.tasks.length;
        workspace.taskLoadState = "ready";
        elements.taskDescription.value = "";
        setMessage(
          elements.taskCreateMessage,
          `任务已创建，当前状态：${taskStatusLabel(created.status)}。`,
          "success",
        );
        renderTaskState();
      } else {
        setMessage(
          elements.taskMessage,
          "任务已在之前选择的会话中创建，当前列表未修改。",
          "info",
        );
      }

      const approvalsOk = await loadApprovals({
        mode: "refresh",
        silentFailure: true,
      });
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (!approvalsOk) {
        if (matchesCurrentSelection) {
          setMessage(
            elements.taskCreateMessage,
            "任务已创建，但待审批列表刷新失败。",
            "error",
          );
        } else {
          setMessage(
            elements.taskMessage,
            "任务已在之前选择的会话中创建，但待审批列表刷新失败。",
            "error",
          );
        }
      }
    } catch (error) {
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (error instanceof ApiError && error.status === 401) {
        return;
      }
      if (
        !(error instanceof ApiError) ||
        error.status === 0 ||
        error.status >= 500
      ) {
        workspace.taskCreationUnconfirmed = true;
        setMessage(
          elements.taskCreateMessage,
          "任务创建结果未确认。请刷新当前会话的任务列表核对，不要立即重复提交。",
          "error",
        );
      } else {
        setMessage(
          elements.taskCreateMessage,
          `创建失败：${resourceError(error, "task-create")}`,
          "error",
        );
      }
    } finally {
      if (generation === workspace.generation) {
        workspace.taskCreatePending = false;
        renderProjectList();
        renderSessionList();
        renderTaskState();
      }
    }
  }

  function eventDisplayInfo(eventType) {
    if (
      typeof eventType === "string" &&
      Object.prototype.hasOwnProperty.call(EVENT_DISPLAY_LABELS, eventType)
    ) {
      return {
        label: EVENT_DISPLAY_LABELS[eventType],
        showType: true,
      };
    }
    return {
      label: "未知运行时事件",
      showType: false,
    };
  }

  function isNonEmptyString(value) {
    return typeof value === "string" && value.trim().length > 0;
  }

  function isRecord(value) {
    return value !== null && typeof value === "object" && !Array.isArray(value);
  }

  function hasOwn(record, key) {
    return Object.prototype.hasOwnProperty.call(record, key);
  }

  function isLongText(value) {
    if (value.length > LONG_TEXT_CHAR_LIMIT) {
      return true;
    }
    let lines = 1;
    for (let index = 0; index < value.length; index += 1) {
      if (value[index] === "\r") {
        lines += 1;
        if (value[index + 1] === "\n") {
          index += 1;
        }
      } else if (value[index] === "\n") {
        lines += 1;
      }
      if (lines > LONG_TEXT_LINE_LIMIT) {
        return true;
      }
    }
    return false;
  }

  function setTaskDetailContentMessage(text, tone = "info") {
    if (elements.taskDetailContentMessage) {
      setMessage(elements.taskDetailContentMessage, text, tone);
    }
  }

  async function copyTaskContent(text, label) {
    const clipboard =
      typeof navigator !== "undefined" && navigator
        ? navigator.clipboard
        : null;
    if (!clipboard || typeof clipboard.writeText !== "function") {
      setTaskDetailContentMessage(
        "当前浏览器不支持自动复制，请手动选择文本复制。",
        "error",
      );
      return;
    }
    try {
      await clipboard.writeText(text);
      setTaskDetailContentMessage(`已复制${label}。`, "success");
    } catch (_error) {
      setTaskDetailContentMessage(
        "复制失败，请手动选择文本复制。",
        "error",
      );
    }
  }

  function createCopyButton(text, label) {
    const button = createTextElement(
      "button",
      "copy-button secondary-button compact-button",
      "复制",
    );
    button.type = "button";
    button.setAttribute("aria-label", `复制${label}`);
    button.addEventListener("click", () => {
      copyTaskContent(text, label);
    });
    return button;
  }

  function createExpandableText(
    text,
    className = "detail-content-text",
    copyLabel = null,
  ) {
    const wrapper = createTextElement("div", "expandable-text");
    const actions = createTextElement("div", "content-actions");
    if (copyLabel) {
      actions.appendChild(createCopyButton(text, copyLabel));
    }
    if (actions.children.length > 0) {
      wrapper.appendChild(actions);
    }

    const content = createTextElement("p", className, text);
    const collapsible = isLongText(text);
    if (collapsible) {
      content.dataset.collapsed = "true";
    }
    wrapper.appendChild(content);

    if (collapsible) {
      const toggle = createTextElement(
        "button",
        "text-toggle-button secondary-button compact-button",
        "展开全部",
      );
      toggle.type = "button";
      toggle.setAttribute("aria-expanded", "false");
      toggle.addEventListener("click", () => {
        const collapsed = content.dataset.collapsed === "true";
        content.dataset.collapsed = collapsed ? "false" : "true";
        toggle.setAttribute("aria-expanded", collapsed ? "true" : "false");
        toggle.textContent = collapsed ? "收起" : "展开全部";
      });
      wrapper.appendChild(toggle);
    }
    return wrapper;
  }

  function createContentCard(
    title,
    text,
    { className = "", copyLabel = null } = {},
  ) {
    const card = createTextElement(
      "section",
      `detail-content-card ${className}`.trim(),
    );
    card.appendChild(
      createTextElement("h4", "detail-content-title", title),
    );
    card.appendChild(createExpandableText(text, "detail-content-text", copyLabel));
    return card;
  }

  function createTechnicalDetails(entries) {
    const wrapper = createTextElement("div", "technical-disclosure");
    const toggle = createTextElement(
      "button",
      "technical-toggle secondary-button compact-button",
      "展开技术详情",
    );
    toggle.type = "button";
    toggle.setAttribute("aria-expanded", "false");
    const details = createTextElement("div", "technical-details");
    details.hidden = true;
    for (const entry of entries) {
      details.appendChild(
        createTextElement("p", "technical-detail-row", entry),
      );
    }
    toggle.addEventListener("click", () => {
      const expanded = toggle.getAttribute("aria-expanded") === "true";
      details.hidden = expanded;
      toggle.setAttribute("aria-expanded", expanded ? "false" : "true");
      toggle.textContent = expanded ? "展开技术详情" : "收起技术详情";
    });
    wrapper.appendChild(toggle);
    wrapper.appendChild(details);
    return wrapper;
  }

  function validationStatusText(status) {
    return Object.prototype.hasOwnProperty.call(
      VALIDATION_STATUS_LABELS,
      status,
    )
      ? `${VALIDATION_STATUS_LABELS[status]}（${status}）`
      : "未识别状态";
  }

  function createExecutionResultDetails(event) {
    const metadata = event.metadata_json;
    if (!isRecord(metadata)) {
      return null;
    }
    const panel = createTextElement(
      "div",
      "structured-event-details execution-result-details",
    );
    if (hasOwn(metadata, "succeeded") && typeof metadata.succeeded === "boolean") {
      panel.appendChild(
        createTextElement(
          "p",
          "structured-field",
          `执行器结果：${metadata.succeeded ? "成功" : "未成功"}`,
        ),
      );
    }
    if (
      hasOwn(metadata, "exit_code") &&
      (Number.isInteger(metadata.exit_code) || metadata.exit_code === null)
    ) {
      panel.appendChild(
        createTextElement(
          "p",
          "structured-field",
          `退出码：${
            metadata.exit_code === null ? "未提供" : metadata.exit_code
          }`,
        ),
      );
    }
    if (
      hasOwn(metadata, "final_answer_truncated") &&
      typeof metadata.final_answer_truncated === "boolean"
    ) {
      panel.appendChild(
        createTextElement(
          "p",
          "structured-field",
          `最终答案被截断：${metadata.final_answer_truncated ? "是" : "否"}`,
        ),
      );
    }
    if (
      hasOwn(metadata, "final_answer_digest") &&
      isNonEmptyString(metadata.final_answer_digest)
    ) {
      panel.appendChild(
        createTechnicalDetails([
          `最终答案哈希：${metadata.final_answer_digest}`,
        ]),
      );
    }
    return panel.children.length > 0 ? panel : null;
  }

  function createValidationRuleItem(rule) {
    if (!isRecord(rule)) {
      return null;
    }
    if (
      !hasOwn(rule, "id") ||
      !isNonEmptyString(rule.id) ||
      !hasOwn(rule, "status") ||
      !isNonEmptyString(rule.status)
    ) {
      return null;
    }
    if (
      hasOwn(rule, "reason") &&
      rule.reason !== null &&
      typeof rule.reason !== "string"
    ) {
      return null;
    }
    const item = createTextElement("li", "validation-rule-item");
    const header = createTextElement("div", "validation-rule-header");
    header.appendChild(
      createTextElement("span", "validation-rule-id", rule.id),
    );
    header.appendChild(
      createTextElement(
        "span",
        "validation-rule-status",
        `验证结果：${validationStatusText(rule.status)}`,
      ),
    );
    item.appendChild(header);
    if (isNonEmptyString(rule.reason)) {
      item.appendChild(
        createExpandableText(
          rule.reason,
          "validation-rule-reason detail-content-text",
        ),
      );
    }
    return item;
  }

  function createValidationReportDetails(event) {
    const metadata = event.metadata_json;
    if (!isRecord(metadata)) {
      return null;
    }
    const panel = createTextElement(
      "div",
      "structured-event-details validation-report-details",
    );
    if (
      hasOwn(metadata, "validator_version") &&
      isNonEmptyString(metadata.validator_version)
    ) {
      panel.appendChild(
        createTextElement(
          "p",
          "structured-field",
          `验证器版本：${metadata.validator_version}`,
        ),
      );
    }
    if (
      hasOwn(metadata, "validation_status") &&
      isNonEmptyString(metadata.validation_status)
    ) {
      panel.appendChild(
        createTextElement(
          "p",
          "structured-field",
          `验证状态：${validationStatusText(metadata.validation_status)}`,
        ),
      );
    }
    if (hasOwn(metadata, "error_code") && isNonEmptyString(metadata.error_code)) {
      panel.appendChild(
        createTextElement(
          "p",
          "structured-field",
          `错误码：${metadata.error_code}`,
        ),
      );
    }
    if (hasOwn(metadata, "rule_results") && Array.isArray(metadata.rule_results)) {
      const rules = createTextElement("ol", "validation-rule-list");
      for (const rule of metadata.rule_results) {
        const item = createValidationRuleItem(rule);
        if (item) {
          rules.appendChild(item);
        }
      }
      if (rules.children.length > 0) {
        panel.appendChild(
          createTextElement("p", "structured-section-label", "规则结果"),
        );
        panel.appendChild(rules);
      }
    }
    if (
      hasOwn(metadata, "answer_digest") &&
      isNonEmptyString(metadata.answer_digest)
    ) {
      panel.appendChild(
        createTechnicalDetails([`答案哈希：${metadata.answer_digest}`]),
      );
    }
    return panel.children.length > 0 ? panel : null;
  }

  function renderTaskEventDetails(item, event) {
    if (
      Object.prototype.hasOwnProperty.call(
        EVENT_CONTENT_LABELS,
        event.event_type,
      ) &&
      isNonEmptyString(event.content)
    ) {
      item.appendChild(
        createExpandableText(
          event.content,
          "event-content captured-output-content",
          EVENT_CONTENT_LABELS[event.event_type],
        ),
      );
      return;
    }
    if (event.event_type === "task.execution_result") {
      const details = createExecutionResultDetails(event);
      if (details) {
        item.appendChild(details);
      }
    } else if (event.event_type === "task.validation_report") {
      const details = createValidationReportDetails(event);
      if (details) {
        item.appendChild(details);
      }
    }
  }

  function isTaskTerminalStatus(status) {
    return TASK_TERMINAL_STATUSES.has(status);
  }

  function isTaskPollableStatus(status) {
    return TASK_POLLABLE_STATUSES.has(status);
  }

  function isPageVisible() {
    return !document || document.visibilityState !== "hidden";
  }

  function taskDetailRefreshKey(taskId, generation = workspace.generation) {
    return `${generation}:${taskId}`;
  }

  function hasTaskDetailRefreshInFlight(taskId) {
    if (!taskId) {
      return false;
    }
    return taskDetailRefreshesInFlight.has(taskDetailRefreshKey(taskId));
  }

  function getTaskDetailRefreshInFlight(taskId) {
    if (!taskId) {
      return null;
    }
    const entry = taskDetailRefreshesInFlight.get(
      taskDetailRefreshKey(taskId),
    );
    return entry ? entry.promise : null;
  }

  function runSharedTaskDetailRefresh(taskId, options) {
    const generation = workspace.generation;
    const key = taskDetailRefreshKey(taskId, generation);
    const existing = taskDetailRefreshesInFlight.get(key);
    if (existing) {
      return existing.promise;
    }
    const entry = {};
    const promise = refreshTaskDetailAndEvents(taskId, options).finally(() => {
      if (taskDetailRefreshesInFlight.get(key) === entry) {
        taskDetailRefreshesInFlight.delete(key);
      }
      if (
        generation === workspace.generation &&
        workspace.selectedTaskId === taskId
      ) {
        renderTaskDetailState();
        renderTaskEventsState();
      }
    });
    entry.promise = promise;
    taskDetailRefreshesInFlight.set(key, entry);
    renderTaskDetailState();
    renderTaskEventsState();
    return promise;
  }

  function isTaskAutoRefreshActiveFor(taskId) {
    return Boolean(
      taskId &&
        taskAutoRefresh.active &&
        taskAutoRefresh.taskId === taskId &&
        taskAutoRefresh.generation === workspace.generation,
    );
  }

  function clearTaskAutoRefreshTimer() {
    if (taskAutoRefresh.timerId !== null) {
      clearTimeout(taskAutoRefresh.timerId);
      taskAutoRefresh.timerId = null;
    }
  }

  function stopTaskAutoRefresh(renderControls = false) {
    clearTaskAutoRefreshTimer();
    taskAutoRefresh.token += 1;
    taskAutoRefresh.taskId = null;
    taskAutoRefresh.generation = null;
    taskAutoRefresh.inFlight = null;
    taskAutoRefresh.active = false;
    taskAutoRefresh.mode = "idle";
    taskAutoRefresh.failureCount = 0;
    taskAutoRefresh.terminalEventRetryCount = 0;
    if (renderControls && workspace.selectedTaskId) {
      renderTaskDetailState();
      renderTaskEventsState();
    }
  }

  function isTaskAutoRefreshIdentityCurrent(token, taskId) {
    return Boolean(
      token === taskAutoRefresh.token &&
        taskAutoRefresh.taskId === taskId &&
        taskAutoRefresh.generation === workspace.generation &&
        workspace.selectedTaskId === taskId &&
        workspace.taskDetail &&
        workspace.taskDetail.id === taskId &&
        auth.status === "authenticated",
    );
  }

  function isTaskRefreshRetryableStatus(status) {
    return status === 0 || status >= 500;
  }

  function isTaskPollingStopErrorStatus(status) {
    return new Set([401, 403, 404]).has(status);
  }

  function scheduleTaskAutoRefresh(delay = TASK_AUTO_REFRESH_INTERVAL_MS) {
    clearTaskAutoRefreshTimer();
    const taskId = taskAutoRefresh.taskId;
    const token = taskAutoRefresh.token;
    if (
      !taskId ||
      !isTaskAutoRefreshIdentityCurrent(token, taskId) ||
      !isPageVisible() ||
      isCancelPending(taskId) ||
      workspace.eventsLoadingMore ||
      hasTaskDetailRefreshInFlight(taskId)
    ) {
      return;
    }
    const status = workspace.taskDetail.status;
    if (
      taskAutoRefresh.mode === "terminal_events"
        ? !isTaskTerminalStatus(status)
        : !isTaskPollableStatus(status)
    ) {
      return;
    }
    const mode = taskAutoRefresh.mode;
    taskAutoRefresh.timerId = setTimeout(() => {
      taskAutoRefresh.timerId = null;
      if (!isTaskAutoRefreshIdentityCurrent(token, taskId)) {
        return;
      }
      if (mode === "terminal_events") {
        void runTerminalTaskEventRetry(token);
      } else {
        void runTaskAutoRefresh(token);
      }
    }, delay);
  }

  function startTaskAutoRefresh(taskId) {
    stopTaskAutoRefresh();
    if (
      auth.status !== "authenticated" ||
      workspace.selectedTaskId !== taskId ||
      !workspace.taskDetail ||
      workspace.taskDetail.id !== taskId ||
      !isTaskPollableStatus(workspace.taskDetail.status)
    ) {
      return;
    }
    taskAutoRefresh.taskId = taskId;
    taskAutoRefresh.generation = workspace.generation;
    taskAutoRefresh.mode = "normal";
    scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_INTERVAL_MS);
  }

  function prepareTerminalTaskEventRetry(taskId) {
    if (taskAutoRefresh.taskId !== taskId) {
      stopTaskAutoRefresh();
      taskAutoRefresh.taskId = taskId;
      taskAutoRefresh.generation = workspace.generation;
    }
    taskAutoRefresh.mode = "terminal_events";
    taskAutoRefresh.terminalEventRetryCount = 0;
  }

  function continueTaskAutoRefreshAfterRefresh(taskId, result) {
    if (
      auth.status !== "authenticated" ||
      workspace.selectedTaskId !== taskId ||
      !workspace.taskDetail ||
      workspace.taskDetail.id !== taskId
    ) {
      return;
    }
    const status = workspace.taskDetail.status;

    if (!result.detailOk) {
      const errorStatus = workspace.taskDetailErrorStatus;
      if (isTaskPollingStopErrorStatus(errorStatus)) {
        stopTaskAutoRefresh(true);
        return;
      }
      if (taskAutoRefresh.taskId !== taskId) {
        return;
      }
      taskAutoRefresh.mode = "normal";
      taskAutoRefresh.failureCount += 1;
      scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_RETRY_INTERVAL_MS);
      return;
    }

    if (isTaskPollableStatus(status)) {
      if (
        taskAutoRefresh.taskId !== taskId ||
        taskAutoRefresh.generation !== workspace.generation
      ) {
        startTaskAutoRefresh(taskId);
        return;
      }
      taskAutoRefresh.mode = "normal";
      if (!result.eventsOk) {
        const eventErrorStatus = workspace.eventsErrorStatus;
        if (!isTaskRefreshRetryableStatus(eventErrorStatus)) {
          stopTaskAutoRefresh(true);
          return;
        }
        taskAutoRefresh.failureCount += 1;
        taskAutoRefresh.terminalEventRetryCount = 0;
        scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_RETRY_INTERVAL_MS);
        return;
      }
      taskAutoRefresh.failureCount = 0;
      taskAutoRefresh.terminalEventRetryCount = 0;
      scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_INTERVAL_MS);
      return;
    }

    if (!isTaskTerminalStatus(status)) {
      stopTaskAutoRefresh(true);
      return;
    }

    if (result.eventsOk) {
      stopTaskAutoRefresh(true);
      return;
    }

    const eventErrorStatus = workspace.eventsErrorStatus;
    if (
      isTaskPollingStopErrorStatus(eventErrorStatus) ||
      !isTaskRefreshRetryableStatus(eventErrorStatus)
    ) {
      stopTaskAutoRefresh(true);
      return;
    }

    if (taskAutoRefresh.taskId !== taskId) {
      prepareTerminalTaskEventRetry(taskId);
    } else {
      taskAutoRefresh.mode = "terminal_events";
    }
    if (
      taskAutoRefresh.terminalEventRetryCount >=
      TASK_TERMINAL_EVENT_RETRY_LIMIT
    ) {
      setMessage(
        elements.taskEventsMessage,
        "最终事件暂未加载完成，请稍后手动刷新。",
        "error",
      );
      stopTaskAutoRefresh(true);
      return;
    }
    taskAutoRefresh.terminalEventRetryCount += 1;
    scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_RETRY_INTERVAL_MS);
  }

  async function runTaskAutoRefresh(token) {
    const taskId = taskAutoRefresh.taskId;
    if (
      !taskId ||
      !isTaskAutoRefreshIdentityCurrent(token, taskId) ||
      !isPageVisible()
    ) {
      return;
    }
    if (
      isCancelPending(taskId) ||
      workspace.eventsLoadingMore ||
      hasTaskDetailRefreshInFlight(taskId)
    ) {
      scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_INTERVAL_MS);
      return;
    }
    if (!isTaskPollableStatus(workspace.taskDetail.status)) {
      stopTaskAutoRefresh(true);
      return;
    }

    taskAutoRefresh.active = true;
    renderTaskDetailState();
    renderTaskEventsState();
    try {
      const promise = runSharedTaskDetailRefresh(taskId, {
        initial: false,
        maxEventPages: 1,
        terminalMaxEventPages: 5,
        skipEventsWhenHidden: true,
      });
      taskAutoRefresh.inFlight = promise;
      const result = await promise;
      if (!isTaskAutoRefreshIdentityCurrent(token, taskId)) {
        return;
      }
      continueTaskAutoRefreshAfterRefresh(taskId, result);
    } catch (_error) {
      if (isTaskAutoRefreshIdentityCurrent(token, taskId)) {
        taskAutoRefresh.failureCount += 1;
        scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_RETRY_INTERVAL_MS);
      }
    } finally {
      if (
        token === taskAutoRefresh.token &&
        taskId === taskAutoRefresh.taskId
      ) {
        taskAutoRefresh.active = false;
        taskAutoRefresh.inFlight = null;
        renderTaskDetailState();
        renderTaskEventsState();
      }
    }
  }

  async function runTerminalTaskEventRetry(token) {
    const taskId = taskAutoRefresh.taskId;
    if (
      !taskId ||
      taskAutoRefresh.mode !== "terminal_events" ||
      !isTaskAutoRefreshIdentityCurrent(token, taskId) ||
      !isPageVisible() ||
      !isTaskTerminalStatus(workspace.taskDetail.status)
    ) {
      return;
    }
    if (
      isCancelPending(taskId) ||
      workspace.eventsLoadingMore ||
      hasTaskDetailRefreshInFlight(taskId)
    ) {
      scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_RETRY_INTERVAL_MS);
      return;
    }

    taskAutoRefresh.active = true;
    renderTaskDetailState();
    renderTaskEventsState();
    try {
      const promise = loadTaskEvents(taskId, {
        initial: false,
        maxPages: 5,
      });
      taskAutoRefresh.inFlight = promise;
      const eventResult = await promise;
      if (!isTaskAutoRefreshIdentityCurrent(token, taskId)) {
        return;
      }
      continueTaskAutoRefreshAfterRefresh(taskId, {
        detailOk: true,
        eventsOk: eventResult.ok,
        eventsComplete: eventResult.complete,
      });
    } catch (_error) {
      if (isTaskAutoRefreshIdentityCurrent(token, taskId)) {
        continueTaskAutoRefreshAfterRefresh(taskId, {
          detailOk: true,
          eventsOk: false,
          eventsComplete: false,
        });
      }
    } finally {
      if (
        token === taskAutoRefresh.token &&
        taskId === taskAutoRefresh.taskId
      ) {
        taskAutoRefresh.active = false;
        taskAutoRefresh.inFlight = null;
        renderTaskDetailState();
        renderTaskEventsState();
      }
    }
  }

  function handleTaskVisibilityChange() {
    const taskId = taskAutoRefresh.taskId;
    if (!taskId) {
      return;
    }
    const token = taskAutoRefresh.token;
    if (!isPageVisible()) {
      clearTaskAutoRefreshTimer();
      return;
    }
    if (
      !isTaskAutoRefreshIdentityCurrent(token, taskId) ||
      taskAutoRefresh.active ||
      taskAutoRefresh.inFlight
    ) {
      return;
    }
    if (taskAutoRefresh.mode === "terminal_events") {
      void runTerminalTaskEventRetry(token);
    } else {
      void runTaskAutoRefresh(token);
    }
  }

  function resumeTaskAutoRefreshAfterBlockingOperation(taskId) {
    if (
      !taskId ||
      taskAutoRefresh.taskId !== taskId ||
      taskAutoRefresh.active ||
      taskAutoRefresh.inFlight ||
      !isTaskAutoRefreshIdentityCurrent(taskAutoRefresh.token, taskId) ||
      !isPageVisible()
    ) {
      return;
    }
    const status = workspace.taskDetail.status;
    if (isTaskTerminalStatus(status)) {
      if (taskAutoRefresh.mode === "terminal_events") {
        scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_RETRY_INTERVAL_MS);
      } else {
        stopTaskAutoRefresh();
      }
      return;
    }
    if (isTaskPollableStatus(status)) {
      scheduleTaskAutoRefresh(TASK_AUTO_REFRESH_INTERVAL_MS);
    } else {
      stopTaskAutoRefresh();
    }
  }

  function resetTaskDetailState() {
    stopTaskAutoRefresh();
    workspace.taskDetailRequestVersion += 1;
    workspace.eventsRequestVersion += 1;
    workspace.selectedTaskId = null;
    workspace.taskDetail = null;
    workspace.taskDetailLoadState = "closed";
    workspace.taskDetailError = "";
    workspace.taskDetailErrorStatus = 0;
    workspace.taskDetailOrigin = null;
    workspace.events = [];
    workspace.lastLoadedSequence = 0;
    workspace.eventsLoadState = "idle";
    workspace.eventsError = "";
    workspace.eventsErrorStatus = 0;
    workspace.hasMoreEvents = false;
    workspace.eventsLoadingMore = false;
    workspace.cancelRequestedObserved = false;
    workspace.processStopConfirmedObserved = false;
    elements.taskCancelConfirmation.hidden = true;
    setMessage(elements.taskCancelMessage, "", "info");
    setMessage(elements.taskDetailMessage, "", "info");
    setTaskDetailContentMessage("", "info");
    setMessage(elements.taskEventsMessage, "", "info");
    renderTaskDetailState();
    renderTaskEventsState();
  }

  function closeTaskDetail() {
    const origin = workspace.taskDetailOrigin;
    resetTaskDetailState();
    if (origin === "history") {
      elements.historyList.scrollIntoView({ block: "start" });
    }
  }

  function createDetailRow(label, value) {
    return createTextElement("p", "detail-row", `${label}：${value}`);
  }

  function renderTaskDetailBody() {
    elements.taskDetailBody.textContent = "";
    const task = workspace.taskDetail;
    if (!task) {
      return;
    }
    const project = workspace.projects.find(
      (item) => item.id === task.project_id,
    );
    const session = workspace.sessions.find(
      (item) => item.id === task.session_id,
    );

    const grid = createTextElement("div", "detail-grid");
    grid.appendChild(createDetailRow("任务 ID", task.id));
    grid.appendChild(
      createDetailRow(
        "项目",
        task.project_id === null
          ? "Projectless（无项目）"
          : project
            ? `${project.name} (${task.project_id})`
            : task.project_id,
      ),
    );
    grid.appendChild(
      createDetailRow(
        "会话",
        session
          ? `${session.title || "未命名会话"} (${task.session_id})`
          : task.session_id,
      ),
    );
    grid.appendChild(
      createDetailRow("Agent", task.agent_type || "后端默认"),
    );
    grid.appendChild(createDetailRow("任务类型", task.task_type));
    grid.appendChild(createDetailRow("状态", taskStatusLabel(task.status)));
    grid.appendChild(
      createDetailRow(
        "创建时间",
        formatTimestamp(task.created_at) || "未知",
      ),
    );
    if (task.queued_at) {
      grid.appendChild(
        createDetailRow("排队时间", formatTimestamp(task.queued_at)),
      );
    }
    if (task.started_at) {
      grid.appendChild(
        createDetailRow("开始时间", formatTimestamp(task.started_at)),
      );
    }
    if (task.finished_at) {
      grid.appendChild(
        createDetailRow("结束时间", formatTimestamp(task.finished_at)),
      );
    }
    if (task.exit_code !== null && task.exit_code !== undefined) {
      grid.appendChild(createDetailRow("退出码", task.exit_code));
    }

    const policy =
      task.policy_decision_json &&
      typeof task.policy_decision_json === "object"
        ? task.policy_decision_json
        : null;
    if (policy) {
      if (typeof policy.risk === "string") {
        grid.appendChild(
          createDetailRow("Policy 风险", policyRiskLabel(policy.risk)),
        );
      }
      if (typeof policy.approval_scope === "string") {
        grid.appendChild(
          createDetailRow("审批范围", policy.approval_scope),
        );
      }
      if (typeof policy.rule_id === "string") {
        grid.appendChild(createDetailRow("Policy 规则", policy.rule_id));
      }
      if (typeof policy.adapter_type === "string") {
        grid.appendChild(
          createDetailRow("Adapter 类型", policy.adapter_type),
        );
      }
      if (typeof policy.execution_profile_id === "string") {
        grid.appendChild(
          createDetailRow(
            "执行 Profile",
            policy.execution_profile_id,
          ),
        );
      }
    }
    elements.taskDetailBody.appendChild(grid);
    if (isNonEmptyString(task.description)) {
      elements.taskDetailBody.appendChild(
        createContentCard("任务描述", task.description, {
          className: "task-description-card",
        }),
      );
    }
    const hasPersistedFinalAnswer =
      Object.prototype.hasOwnProperty.call(task, "final_answer") &&
      typeof task.final_answer === "string";
    if (hasPersistedFinalAnswer) {
      const finalAnswerCard = createContentCard(
        "最终答案",
        task.final_answer,
        {
          className: "task-final-answer-card",
          copyLabel: "最终答案",
        },
      );
      if (task.final_answer.length === 0) {
        finalAnswerCard.appendChild(
          createTextElement(
            "p",
            "form-message",
            "最终答案为空。",
          ),
        );
      }
      elements.taskDetailBody.appendChild(finalAnswerCard);
      if (task.final_answer_truncated === true) {
        elements.taskDetailBody.appendChild(
          createTextElement(
            "p",
            "form-message error-message",
            "Final answer was truncated; the displayed content is incomplete.",
          ),
        );
      }
    } else if (isNonEmptyString(task.result_summary)) {
      elements.taskDetailBody.appendChild(
        createContentCard("结果摘要", task.result_summary, {
          className: "task-result-summary-card",
          copyLabel: "结果摘要",
        }),
      );
    }
    if (isNonEmptyString(task.error_message)) {
      elements.taskDetailBody.appendChild(
        createContentCard("任务错误信息", task.error_message, {
          className: "task-error-card",
          copyLabel: "任务错误信息",
        }),
      );
    }
  }

  function cancellableTaskStatus(status) {
    return new Set(["pending_approval", "queued", "running"]).has(status);
  }

  function isCancelPending(taskId) {
    return Boolean(taskId) && workspace.cancelPendingByTaskId.has(taskId);
  }

  function isCancelUncertain(taskId) {
    return Boolean(taskId) && workspace.cancelUncertainByTaskId.has(taskId);
  }

  function renderTaskDetailState() {
    const open =
      workspace.taskDetailLoadState !== "closed" || workspace.selectedTaskId;
    const cancelPending = isCancelPending(workspace.selectedTaskId);
    elements.taskDetailSection.hidden = !open;
    elements.taskDetailLoadStatus.dataset.state =
      workspace.taskDetailLoadState;
    elements.taskDetailRefreshButton.hidden =
      workspace.taskDetailLoadState === "closed" ||
      !workspace.selectedTaskId;
    elements.taskDetailRefreshButton.disabled =
      workspace.taskDetailLoadState === "loading" ||
      cancelPending ||
      workspace.eventsLoadingMore ||
      hasTaskDetailRefreshInFlight(workspace.selectedTaskId) ||
      isTaskAutoRefreshActiveFor(workspace.selectedTaskId);
    elements.taskDetailCloseButton.disabled = cancelPending;

    if (workspace.taskDetailLoadState === "loading") {
      setMessage(elements.taskDetailLoadStatus, "正在加载任务详情…");
    } else if (workspace.taskDetailLoadState === "error") {
      setMessage(
        elements.taskDetailLoadStatus,
        workspace.taskDetailError || "任务详情加载失败。",
        "error",
      );
    } else if (workspace.taskDetailLoadState === "ready") {
      setMessage(elements.taskDetailLoadStatus, "任务详情已加载。");
    } else {
      setMessage(elements.taskDetailLoadStatus, "");
    }
    renderTaskDetailBody();

    const task = workspace.taskDetail;
    const canCancel =
      task &&
      cancellableTaskStatus(task.status) &&
      !isCancelPending(task.id) &&
      !isCancelUncertain(task.id) &&
      !workspace.cancelRequestedObserved;
    elements.taskCancelButton.hidden = !canCancel;
    elements.taskCancelButton.disabled = isCancelPending(task && task.id);
    elements.taskCancelButton.textContent = isCancelPending(task && task.id)
      ? "正在请求取消…"
      : "取消任务";
    if (!canCancel) {
      elements.taskCancelConfirmation.hidden = true;
    }
    elements.taskCancelConfirmButton.disabled = isCancelPending(task && task.id);
    elements.taskCancelBackButton.disabled = isCancelPending(task && task.id);
  }

  function renderTaskEventsState() {
    const cancelPending = isCancelPending(workspace.selectedTaskId);
    elements.taskEventsStatus.dataset.state = workspace.eventsLoadState;
    elements.taskEventsLoadMoreButton.hidden =
      !workspace.selectedTaskId ||
      !workspace.hasMoreEvents ||
      workspace.eventsLoadState === "loading";
    elements.taskEventsLoadMoreButton.disabled =
      workspace.eventsLoadingMore ||
      cancelPending ||
      hasTaskDetailRefreshInFlight(workspace.selectedTaskId) ||
      isTaskAutoRefreshActiveFor(workspace.selectedTaskId);
    elements.taskEventsLoadMoreButton.textContent = workspace.eventsLoadingMore
      ? "正在加载…"
      : "加载更多事件";

    if (workspace.eventsLoadState === "loading") {
      setMessage(elements.taskEventsStatus, "正在加载执行事件…");
    } else if (workspace.eventsLoadState === "error") {
      setMessage(
        elements.taskEventsStatus,
        workspace.eventsError || "执行事件加载失败。",
        "error",
      );
    } else if (workspace.eventsLoadState === "ready") {
      const suffix = workspace.hasMoreEvents
        ? "，仍有更多事件需要加载。"
        : "。";
      setMessage(
        elements.taskEventsStatus,
        `已加载 ${workspace.events.length} 条执行事件${suffix}`,
      );
    } else if (workspace.eventsLoadState === "empty") {
      setMessage(elements.taskEventsStatus, "当前没有执行事件。");
    } else {
      setMessage(elements.taskEventsStatus, "");
    }

    elements.taskEventsList.textContent = "";
    for (const event of workspace.events) {
      const display = eventDisplayInfo(event.event_type);
      const item = createTextElement("li", "event-item");
      const meta = createTextElement("div", "event-meta");
      meta.appendChild(
        createTextElement(
          "span",
          "event-sequence",
          `#${event.sequence}`,
        ),
      );
      meta.appendChild(
        createTextElement(
          "span",
          "",
          formatTimestamp(event.created_at) || "时间未知",
        ),
      );
      if (display.showType) {
        meta.appendChild(
          createTextElement("span", "event-type", event.event_type),
        );
      }
      item.appendChild(meta);
      item.appendChild(
        createTextElement(
          "p",
          "event-label",
          display.label,
        ),
      );
      renderTaskEventDetails(item, event);
      elements.taskEventsList.appendChild(item);
    }
  }

  function normalizeEvents(data, taskId) {
    if (
      !Array.isArray(data) ||
      !data.every(
        (event) =>
          event &&
          typeof event === "object" &&
          typeof event.sequence === "number" &&
          typeof event.event_type === "string" &&
          event.task_id === taskId,
      )
    ) {
      throw new ApiError({
        status: 502,
        code: "invalid_event_list",
        message: "服务返回的事件列表格式无效。",
      });
    }
    return data.slice().sort((left, right) => left.sequence - right.sequence);
  }

  function mergeEvents(current, incoming) {
    const bySequence = new Map();
    for (const event of [...current, ...incoming]) {
      bySequence.set(event.sequence, event);
    }
    const merged = Array.from(bySequence.values()).sort(
      (left, right) => left.sequence - right.sequence,
    );
    workspace.lastLoadedSequence =
      merged.length > 0 ? merged[merged.length - 1].sequence : 0;
    workspace.cancelRequestedObserved = merged.some(
      (event) => event.event_type === "task.cancel_requested",
    );
    workspace.processStopConfirmedObserved = merged.some(
      (event) => event.event_type === "process.stop_confirmed",
    );
    return merged;
  }

  async function loadTaskDetail(taskId, { initial = false } = {}) {
    if (!taskId || workspace.selectedTaskId !== taskId) {
      return false;
    }
    const generation = workspace.generation;
    const version = ++workspace.taskDetailRequestVersion;
    workspace.taskDetailErrorStatus = 0;
    if (initial || !workspace.taskDetail) {
      workspace.taskDetail = null;
      workspace.taskDetailLoadState = "loading";
      workspace.taskDetailError = "";
    }
    setMessage(elements.taskDetailMessage, "", "info");
    renderTaskDetailState();

    try {
      const task = await apiRequest(
        `/api/tasks/${encodeURIComponent(taskId)}`,
        { method: "GET" },
      );
      if (
        generation !== workspace.generation ||
        version !== workspace.taskDetailRequestVersion ||
        workspace.selectedTaskId !== taskId ||
        auth.status !== "authenticated"
      ) {
        return false;
      }
      if (!isValidTask(task) || task.id !== taskId) {
        throw new ApiError({
          status: 502,
          code: "invalid_task_detail",
          message: "服务返回的任务详情格式无效。",
        });
      }
      workspace.taskDetail = task;
      workspace.taskDetailLoadState = "ready";
      workspace.taskDetailError = "";
      workspace.taskDetailErrorStatus = 0;
      updateExistingTaskInWorkspace(task);
      if (task.status !== "running") {
        workspace.processStopConfirmedObserved =
          task.status === "cancelled" ||
          workspace.processStopConfirmedObserved;
      }
      return true;
    } catch (error) {
      if (
        generation !== workspace.generation ||
        version !== workspace.taskDetailRequestVersion ||
        workspace.selectedTaskId !== taskId
      ) {
        return false;
      }
      workspace.taskDetailErrorStatus =
        error instanceof ApiError ? error.status : 0;
      if (error instanceof ApiError && error.status === 401) {
        return false;
      }
      if (workspace.taskDetail) {
        setMessage(
          elements.taskDetailMessage,
          `任务详情刷新失败：${resourceError(error, "task-detail")}`,
          "error",
        );
      } else {
        workspace.taskDetailLoadState = "error";
        workspace.taskDetailError = resourceError(error, "task-detail");
      }
      return false;
    } finally {
      if (
        generation === workspace.generation &&
        version === workspace.taskDetailRequestVersion &&
        workspace.selectedTaskId === taskId
      ) {
        renderTaskDetailState();
      }
    }
  }

  async function loadTaskEvents(
    taskId,
    { initial = false, maxPages = 1 } = {},
  ) {
    if (!taskId || workspace.selectedTaskId !== taskId) {
      return { ok: false, complete: false };
    }
    const generation = workspace.generation;
    const version = ++workspace.eventsRequestVersion;
    workspace.eventsErrorStatus = 0;
    if (initial) {
      workspace.events = [];
      workspace.lastLoadedSequence = 0;
      workspace.hasMoreEvents = false;
      workspace.eventsLoadState = "loading";
      workspace.eventsError = "";
      workspace.cancelRequestedObserved = false;
      workspace.processStopConfirmedObserved = false;
    } else {
      workspace.eventsLoadingMore = true;
    }
    setMessage(elements.taskEventsMessage, "", "info");
    renderTaskEventsState();

    let pages = 0;
    let complete = false;
    try {
      while (pages < maxPages) {
        const data = await apiRequest(
          `/api/tasks/${encodeURIComponent(taskId)}/events?after_sequence=${workspace.lastLoadedSequence}&limit=200`,
          { method: "GET" },
        );
        if (
          generation !== workspace.generation ||
          version !== workspace.eventsRequestVersion ||
          workspace.selectedTaskId !== taskId ||
          auth.status !== "authenticated"
        ) {
          return { ok: false, complete: false };
        }
        const ordered = normalizeEvents(data, taskId);
        workspace.events = mergeEvents(workspace.events, ordered);
        workspace.hasMoreEvents = data.length === 200;
        workspace.eventsLoadState =
          workspace.events.length > 0 ? "ready" : "empty";
        workspace.eventsErrorStatus = 0;
        pages += 1;
        if (!workspace.hasMoreEvents) {
          complete = true;
          break;
        }
      }
      renderTaskDetailState();
      return { ok: true, complete };
    } catch (error) {
      if (
        generation !== workspace.generation ||
        version !== workspace.eventsRequestVersion ||
        workspace.selectedTaskId !== taskId
      ) {
        return { ok: false, complete: false };
      }
      workspace.eventsErrorStatus =
        error instanceof ApiError ? error.status : 0;
      if (error instanceof ApiError && error.status === 401) {
        return { ok: false, complete: false };
      }
      if (workspace.events.length > 0) {
        setMessage(
          elements.taskEventsMessage,
          "事件加载失败，已保留当前时间线。",
          "error",
        );
      } else {
        workspace.eventsLoadState = "error";
        workspace.eventsError = resourceError(error, "task-events");
      }
      return { ok: false, complete: false };
    } finally {
      if (
        generation === workspace.generation &&
        version === workspace.eventsRequestVersion &&
        workspace.selectedTaskId === taskId
      ) {
        workspace.eventsLoadingMore = false;
        renderTaskEventsState();
        renderTaskDetailState();
        resumeTaskAutoRefreshAfterBlockingOperation(taskId);
      }
    }
  }

  async function refreshTaskDetailAndEvents(
    taskId,
    {
      initial = false,
      maxEventPages = 1,
      terminalMaxEventPages = maxEventPages,
      skipEventsWhenHidden = false,
    } = {},
  ) {
    if (!taskId || workspace.selectedTaskId !== taskId) {
      return { detailOk: false, eventsOk: false, eventsComplete: false };
    }
    const detailOk = await loadTaskDetail(taskId, { initial });
    if (
      auth.status !== "authenticated" ||
      workspace.selectedTaskId !== taskId
    ) {
      return { detailOk: false, eventsOk: false, eventsComplete: false };
    }
    const currentTask = workspace.taskDetail;
    if (skipEventsWhenHidden && !isPageVisible()) {
      return {
        detailOk,
        eventsOk: false,
        eventsComplete: false,
        eventsSkipped: true,
        detailErrorStatus: workspace.taskDetailErrorStatus,
        eventsErrorStatus: workspace.eventsErrorStatus,
      };
    }
    const terminal =
      detailOk &&
      currentTask &&
      currentTask.id === taskId &&
      isTaskTerminalStatus(currentTask.status);
    const eventResult = await loadTaskEvents(taskId, {
      initial,
      maxPages: terminal ? terminalMaxEventPages : maxEventPages,
    });
    return {
      detailOk,
      eventsOk: eventResult.ok,
      eventsComplete: eventResult.complete,
      detailErrorStatus: workspace.taskDetailErrorStatus,
      eventsErrorStatus: workspace.eventsErrorStatus,
    };
  }

  async function openTaskDetail(
    taskId,
    { origin = "session-task" } = {},
  ) {
    if (auth.status !== "authenticated") {
      return;
    }
    resetTaskDetailState();
    workspace.selectedTaskId = taskId;
    workspace.taskDetailOrigin = origin;
    workspace.taskDetailLoadState = "loading";
    workspace.eventsLoadState = "loading";
    setMessage(elements.taskDetailMessage, "", "info");
    setMessage(elements.taskCancelMessage, "", "info");
    setMessage(elements.taskEventsMessage, "", "info");
    if (isCancelPending(taskId)) {
      setMessage(elements.taskCancelMessage, "正在等待取消请求完成…", "info");
    } else if (isCancelUncertain(taskId)) {
      setMessage(
        elements.taskCancelMessage,
        "取消结果未确认，请刷新详情和事件核对，不要立即重复提交。",
        "error",
      );
    }
    renderTaskDetailState();
    renderTaskEventsState();
    elements.taskDetailSection.scrollIntoView({ block: "start" });
    const initialResult = await refreshTaskDetailAndEvents(taskId, {
      initial: true,
      maxEventPages: 5,
      terminalMaxEventPages: 5,
    });
    continueTaskAutoRefreshAfterRefresh(taskId, initialResult);
  }

  function cancelStatusMessage(task) {
    if (!task) {
      return "取消请求已提交，但任务状态刷新失败。";
    }
    if (task.status === "cancelled") {
      return "任务已取消。";
    }
    if (
      task.status === "running" &&
      workspace.processStopConfirmedObserved
    ) {
      return "进程停止已确认，正在等待任务最终状态写入。";
    }
    if (
      task.status === "running" &&
      workspace.cancelRequestedObserved
    ) {
      return "取消请求已提交，正在等待 Worker 确认进程停止。";
    }
    if (workspace.hasMoreEvents) {
      return "取消请求已提交，但仍有更多事件尚未加载，请继续刷新核对。";
    }
    if (task.status === "running") {
      return "取消请求已提交，但尚未在已加载事件中观察到取消标记，请稍后刷新核对。";
    }
    return `取消请求已提交，当前任务状态：${taskStatusLabel(task.status)}。`;
  }

  async function cancelSelectedTask() {
    const task = workspace.taskDetail;
    if (
      !task ||
      task.id !== workspace.selectedTaskId ||
      !cancellableTaskStatus(task.status) ||
      workspace.cancelRequestedObserved ||
      isCancelPending(task.id) ||
      isCancelUncertain(task.id)
    ) {
      return;
    }

    const generation = workspace.generation;
    const taskId = task.id;
    const priorStatus = task.status;
    workspace.cancelPendingByTaskId.add(taskId);
    workspace.cancelUncertainByTaskId.delete(taskId);
    elements.taskCancelConfirmation.hidden = true;
    setMessage(elements.taskCancelMessage, "正在提交取消请求…", "info");
    clearTaskAutoRefreshTimer();
    renderTaskDetailState();

    try {
      const pendingRefresh =
        (isTaskAutoRefreshActiveFor(taskId) && taskAutoRefresh.inFlight) ||
        getTaskDetailRefreshInFlight(taskId);
      if (pendingRefresh) {
        setMessage(
          elements.taskCancelMessage,
          "正在等待当前刷新完成，然后提交取消请求…",
          "info",
        );
        await pendingRefresh;
        if (
          generation !== workspace.generation ||
          auth.status !== "authenticated"
        ) {
          return;
        }
      }
      const response = await apiRequest(
        `/api/tasks/${encodeURIComponent(taskId)}/cancel`,
        { method: "POST" },
      );
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (!isValidTask(response) || response.id !== taskId) {
        throw new ApiError({
          status: 502,
          code: "invalid_cancel_response",
          message: "服务返回的任务数据不完整。",
        });
      }
      updateExistingTaskInWorkspace(response);
      if (workspace.selectedTaskId !== taskId) {
        return;
      }
      workspace.taskDetail = response;
      renderTaskDetailState();
      const refresh = await runSharedTaskDetailRefresh(taskId, {
        initial: false,
        maxEventPages: 5,
        terminalMaxEventPages: 5,
      });
      if (
        generation !== workspace.generation ||
        workspace.selectedTaskId !== taskId ||
        auth.status !== "authenticated"
      ) {
        return;
      }

      let approvalsOk = true;
      if (priorStatus === "pending_approval") {
        approvalsOk = await loadApprovals({
          mode: "refresh",
          silentFailure: true,
        });
      }
      continueTaskAutoRefreshAfterRefresh(taskId, refresh);
      if (
        generation !== workspace.generation ||
        workspace.selectedTaskId !== taskId
      ) {
        return;
      }

      if (!refresh.detailOk) {
        setMessage(
          elements.taskCancelMessage,
          "取消请求已提交，但任务状态刷新失败。",
          "error",
        );
      } else if (!approvalsOk) {
        setMessage(
          elements.taskCancelMessage,
          "任务已取消，但待审批列表刷新失败。",
          "error",
        );
      } else {
        setMessage(
          elements.taskCancelMessage,
          cancelStatusMessage(workspace.taskDetail),
          workspace.taskDetail.status === "cancelled" ? "success" : "info",
        );
      }
    } catch (error) {
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (error instanceof ApiError && error.status === 401) {
        return;
      }
      if (error instanceof ApiError && error.status === 409) {
        if (workspace.selectedTaskId === taskId) {
          setMessage(
            elements.taskCancelMessage,
            "任务状态已发生变化，正在刷新详情与事件。",
            "error",
          );
          const refresh = await runSharedTaskDetailRefresh(taskId, {
            initial: false,
            maxEventPages: 5,
            terminalMaxEventPages: 5,
          });
          continueTaskAutoRefreshAfterRefresh(taskId, refresh);
        }
      } else if (
        !(error instanceof ApiError) ||
        error.status === 0 ||
        error.status >= 500
      ) {
        workspace.cancelUncertainByTaskId.add(taskId);
        if (workspace.selectedTaskId === taskId) {
          setMessage(
            elements.taskCancelMessage,
            "取消结果未确认，请刷新详情和事件核对，不要立即重复提交。",
            "error",
          );
        }
      } else if (workspace.selectedTaskId === taskId) {
        setMessage(
          elements.taskCancelMessage,
          `取消失败：${resourceError(error, "cancel")}`,
          "error",
        );
      }
    } finally {
      if (
        generation === workspace.generation &&
        auth.status === "authenticated"
      ) {
        workspace.cancelPendingByTaskId.delete(taskId);
        if (workspace.selectedTaskId === taskId) {
          renderTaskDetailState();
          resumeTaskAutoRefreshAfterBlockingOperation(taskId);
        }
      }
    }
  }

  async function manualRefreshTaskDetail() {
    const taskId = workspace.selectedTaskId;
    if (!taskId) {
      return;
    }
    if (
      isTaskAutoRefreshActiveFor(taskId) &&
      taskAutoRefresh.inFlight
    ) {
      await taskAutoRefresh.inFlight;
      return;
    }
    clearTaskAutoRefreshTimer();
    const result = await runSharedTaskDetailRefresh(taskId, {
      initial: false,
      maxEventPages: 5,
      terminalMaxEventPages: 5,
    });
    if (
      auth.status !== "authenticated" ||
      workspace.selectedTaskId !== taskId
    ) {
      return;
    }
    const cancelUncertain = isCancelUncertain(taskId);
    if (
      result.detailOk &&
      result.eventsOk &&
      result.eventsComplete &&
      cancelUncertain
    ) {
      workspace.cancelUncertainByTaskId.delete(taskId);
      if (
        workspace.taskDetail &&
        cancellableTaskStatus(workspace.taskDetail.status) &&
        !workspace.cancelRequestedObserved
      ) {
        setMessage(
          elements.taskCancelMessage,
          "已刷新核对，未发现已加载事件中的取消请求，可重新明确确认取消。",
          "info",
        );
      } else {
        setMessage(
          elements.taskCancelMessage,
          cancelStatusMessage(workspace.taskDetail),
          workspace.taskDetail && workspace.taskDetail.status === "cancelled"
            ? "success"
            : "info",
        );
      }
      renderTaskDetailState();
    } else if (cancelUncertain) {
      setMessage(
        elements.taskCancelMessage,
        "取消结果仍未确认，请继续刷新核对，不要立即重复提交。",
        "error",
      );
    } else if (
      result.detailOk &&
      result.eventsOk &&
      (workspace.taskDetail.status === "cancelled" ||
        workspace.cancelRequestedObserved ||
        workspace.processStopConfirmedObserved)
    ) {
      setMessage(
        elements.taskCancelMessage,
        cancelStatusMessage(workspace.taskDetail),
        workspace.taskDetail.status === "cancelled" ? "success" : "info",
      );
      renderTaskDetailState();
    }
    continueTaskAutoRefreshAfterRefresh(taskId, result);
  }

  function renderApprovalState() {
    elements.approvalLoadStatus.dataset.state = workspace.approvalLoadState;
    elements.approvalRefreshButton.hidden =
      auth.status !== "authenticated" ||
      workspace.approvalLoadState === "loading";
    elements.approvalRefreshButton.disabled = workspace.approvalLoadingMore;
    elements.approvalRefreshButton.textContent = workspace.approvalLoadingMore
      ? "正在刷新…"
      : "刷新待审批列表";
    elements.approvalLoadMoreButton.hidden =
      workspace.approvalLoadState !== "ready" ||
      !workspace.approvalHasMore;
    elements.approvalLoadMoreButton.disabled =
      workspace.approvalLoadingMore;
    elements.approvalLoadMoreButton.textContent = workspace.approvalLoadingMore
      ? "正在加载…"
      : "加载更多审批";

    if (workspace.approvalLoadState === "loading") {
      setMessage(elements.approvalLoadStatus, "正在加载待审批列表…");
      elements.approvalList.textContent = "";
    } else if (workspace.approvalLoadState === "empty") {
      setMessage(elements.approvalLoadStatus, "当前没有待审批任务。");
      elements.approvalList.textContent = "";
    } else if (workspace.approvalLoadState === "error") {
      setMessage(
        elements.approvalLoadStatus,
        workspace.approvalError || "待审批列表加载失败。",
        "error",
      );
      elements.approvalList.textContent = "";
    } else if (workspace.approvalLoadState === "ready") {
      const suffix = workspace.approvalHasMore ? "，可继续加载。" : "。";
      setMessage(
        elements.approvalLoadStatus,
        `已加载 ${workspace.approvals.length} 个待审批任务${suffix}`,
      );
      renderApprovalList();
    } else {
      setMessage(elements.approvalLoadStatus, "尚未加载待审批列表。");
      elements.approvalList.textContent = "";
    }
  }

  async function copyApprovalValue(text, label) {
    const clipboard =
      typeof navigator !== "undefined" && navigator
        ? navigator.clipboard
        : null;
    if (!clipboard || typeof clipboard.writeText !== "function") {
      setMessage(
        elements.approvalMessage,
        "当前浏览器不支持自动复制，请手动选择文本复制。",
        "error",
      );
      return;
    }
    try {
      await clipboard.writeText(text);
      setMessage(elements.approvalMessage, `已复制${label}。`, "success");
    } catch (_error) {
      setMessage(
        elements.approvalMessage,
        "复制失败，请手动选择文本复制。",
        "error",
      );
    }
  }

  function createApprovalCopyButton(text, label) {
    const button = createTextElement(
      "button",
      "copy-button secondary-button compact-button",
      "复制",
    );
    button.type = "button";
    button.setAttribute("aria-label", `复制${label}`);
    button.addEventListener("click", () => {
      copyApprovalValue(text, label);
    });
    return button;
  }

  function hpcApprovalRawValue(record, key) {
    if (!isRecord(record) || !hasOwn(record, key)) {
      return undefined;
    }
    return record[key];
  }

  function formatHpcApprovalValue(record, key, { allowNull = false } = {}) {
    const value = hpcApprovalRawValue(record, key);
    if (value === undefined) {
      return "缺失";
    }
    if (value === null) {
      return allowNull ? "null" : "缺失";
    }
    if (typeof value === "string") {
      return value.trim() ? value : "缺失";
    }
    if (typeof value === "number") {
      return Number.isFinite(value) ? String(value) : "缺失";
    }
    if (typeof value === "boolean") {
      return String(value);
    }
    try {
      const serialized = JSON.stringify(value);
      return serialized === undefined ? "缺失" : serialized;
    } catch (_error) {
      return "缺失";
    }
  }

  function appendHpcApprovalRow(
    list,
    label,
    record,
    key,
    { allowNull = false, copy = false } = {},
  ) {
    const entry = document.createElement("div");
    entry.appendChild(createTextElement("dt", "", `${label}：`));
    entry.appendChild(
      createTextElement(
        "dd",
        "",
        formatHpcApprovalValue(record, key, { allowNull }),
      ),
    );
    const rawValue = hpcApprovalRawValue(record, key);
    if (copy && isNonEmptyString(rawValue)) {
      entry.appendChild(createApprovalCopyButton(rawValue, label));
    }
    list.appendChild(entry);
  }

  function appendHpcApprovalGroup(panel, title, rows) {
    panel.appendChild(
      createTextElement("h4", "detail-content-title", title),
    );
    const list = createTextElement("dl", "resource-meta");
    for (const [label, record, key, options = {}] of rows) {
      appendHpcApprovalRow(list, label, record, key, options);
    }
    panel.appendChild(list);
  }

  function createHpcApprovalReview(details) {
    const hpcSource = details.hpc;
    const hpc = isRecord(hpcSource) ? hpcSource : {};
    const runSpec = isRecord(hpc.run_spec) ? hpc.run_spec : {};
    const resources = isRecord(hpc.resources) ? hpc.resources : {};
    const binary = isRecord(hpc.binary) ? hpc.binary : {};
    const paths = isRecord(hpc.paths) ? hpc.paths : {};
    const artifacts = isRecord(hpc.artifact_sha256)
      ? hpc.artifact_sha256
      : {};

    const panel = createTextElement("section", "approval-policy");
    panel.appendChild(
      createTextElement("h4", "detail-content-title", "HPC DMRG 执行审查"),
    );
    panel.appendChild(
      createTextElement(
        "p",
        "resource-meta",
        `task_type：${formatHpcApprovalValue(details, "task_type")}`,
      ),
    );
    if (!isRecord(hpcSource)) {
      panel.appendChild(
        createTextElement("p", "resource-error", "HPC 执行元数据缺失"),
      );
    }

    appendHpcApprovalGroup(panel, "DMRG 参数", [
      ["geometry", runSpec, "geometry"],
      ["schema_version", runSpec, "schema_version"],
      ["lx", runSpec, "lx"],
      ["ly", runSpec, "ly"],
      ["t", runSpec, "t"],
      ["t2", runSpec, "t2"],
      ["j", runSpec, "j"],
      ["j2", runSpec, "j2"],
      ["phi", runSpec, "phi"],
      ["mu", runSpec, "mu"],
      ["num_hole", runSpec, "num_hole"],
      ["sweeps", runSpec, "sweeps"],
      ["dmin", runSpec, "dmin"],
      ["dmax", runSpec, "dmax"],
      ["cutoff", runSpec, "cutoff"],
      ["lanczos_error", runSpec, "lanczos_error"],
      ["max_lanczos_iter", runSpec, "max_lanczos_iter"],
      ["threads", runSpec, "threads"],
      ["noise", runSpec, "noise"],
      ["perturbation", runSpec, "perturbation"],
      [
        "bond_singlet_pair_perturbation",
        runSpec,
        "bond_singlet_pair_perturbation",
      ],
      ["wavelength", runSpec, "wavelength"],
      ["complex_init_eps", runSpec, "complex_init_eps"],
      ["complex_init_seed", runSpec, "complex_init_seed"],
      ["bond_dimensions", runSpec, "bond_dimensions", { allowNull: true }],
    ]);

    appendHpcApprovalGroup(panel, "资源参数", [
      ["partition", resources, "partition"],
      ["nodes", resources, "nodes"],
      ["ntasks", resources, "ntasks"],
      ["cpus_per_task", resources, "cpus_per_task"],
      ["memory_gb", resources, "memory_gb"],
      ["time_minutes", resources, "time_minutes"],
    ]);

    appendHpcApprovalGroup(panel, "执行环境", [
      ["binary 路径", binary, "path"],
      ["binary SHA256", binary, "sha256", { copy: true }],
    ]);

    appendHpcApprovalGroup(panel, "Artifact SHA256", [
      ["params.json SHA256", artifacts, "params.json", { copy: true }],
      ["spec.json SHA256", artifacts, "spec.json", { copy: true }],
      ["run.sbatch SHA256", artifacts, "run.sbatch", { copy: true }],
    ]);

    appendHpcApprovalGroup(panel, "远端执行位置", [
      ["Slurm job_name", hpc, "job_name"],
      ["workdir", paths, "workdir"],
      ["script", paths, "script"],
      ["stdout", paths, "stdout"],
      ["stderr", paths, "stderr"],
    ]);

    return panel;
  }

  function createFileOperationReview(details) {
    if (
      !Array.isArray(details.file_operations) ||
      details.file_operations.length === 0
    ) {
      return null;
    }
    const panel = createTextElement("section", "approval-policy");
    panel.appendChild(
      createTextElement(
        "p",
        "",
        `文件操作集：${details.file_operation_set_id || "未知"}`,
      ),
    );
    panel.appendChild(
      createTextElement(
        "p",
        "",
        `操作集 SHA256：${details.file_operation_set_sha256 || "未知"}`,
      ),
    );
    for (const operation of details.file_operations) {
      if (!operation || typeof operation !== "object") {
        continue;
      }
      const lines = [
        `${operation.ordinal}. ${operation.operation}`,
        `路径：${operation.relative_path}`,
        `编码：${operation.encoding || "不适用"}`,
        `大小：${operation.content_size}`,
        `SHA256：${operation.content_sha256 || "不适用"}`,
        `overwrite：${operation.overwrite === true ? "true" : "false"}`,
      ];
      if (typeof operation.content_preview === "string" && operation.content_preview) {
        lines.push(`内容预览：${operation.content_preview}`);
      }
      panel.appendChild(
        createTextElement("pre", "task-description", lines.join("\n")),
      );
    }
    return panel;
  }

  function renderApprovalList() {
    elements.approvalList.textContent = "";
    for (const approval of workspace.approvals) {
      const details =
        approval.request_details &&
        typeof approval.request_details === "object"
          ? approval.request_details
          : {};
      const policy =
        details.policy && typeof details.policy === "object"
          ? details.policy
          : null;
      const item = document.createElement("article");
      item.className = "resource-item approval-item";
      item.dataset.approvalId = approval.id;

      const main = createTextElement("div", "resource-main");
      const header = createTextElement("div", "resource-header");
      header.appendChild(
        createTextElement(
          "h4",
          "resource-title",
          "任务执行审批",
        ),
      );
      header.appendChild(createStatusBadge(approval.status));
      main.appendChild(header);
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `审批 ID：${approval.id}`,
        ),
      );
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `任务 ID：${approval.task_id}`,
        ),
      );
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `审批类型：${approval.approval_type || "审批信息不可用"}`,
        ),
      );
      main.appendChild(
        createTextElement(
          "p",
          "resource-meta",
          `创建时间：${formatTimestamp(approval.created_at) || "未知"}`,
        ),
      );
      if (typeof details.description === "string" && details.description) {
        main.appendChild(
          createTextElement(
            "p",
            "task-description",
            details.description,
          ),
        );
      }

      if (details.task_type === "hpc_dmrg") {
        main.appendChild(createHpcApprovalReview(details));
      }
      const fileOperationReview = createFileOperationReview(details);
      if (fileOperationReview) {
        main.appendChild(fileOperationReview);
      }

      if (policy && typeof policy.risk === "string") {
        const policyBox = createTextElement("div", "approval-policy");
        policyBox.appendChild(
          createTextElement(
            "p",
            "",
            `风险等级：${policyRiskLabel(policy.risk)}`,
          ),
        );
        if (typeof policy.approval_scope === "string") {
          policyBox.appendChild(
            createTextElement(
              "p",
              "",
              `审批范围：${policy.approval_scope}`,
            ),
          );
        }
        if (typeof policy.rule_id === "string") {
          const version =
            typeof policy.rule_version === "string"
              ? ` (${policy.rule_version})`
              : "";
          policyBox.appendChild(
            createTextElement(
              "p",
              "",
              `规则：${policy.rule_id}${version}`,
            ),
          );
        }
        main.appendChild(policyBox);
      } else {
        main.appendChild(
          createTextElement("p", "resource-error", "审批信息不可用"),
        );
      }

      const actions = createTextElement("div", "approval-actions");
      const reasonLabel = createTextElement(
        "label",
        "",
        "审批理由（可选，最多 2000 字符）",
      );
      const reasonInput = document.createElement("textarea");
      reasonInput.maxLength = 2000;
      reasonInput.value = workspace.approvalReasons.get(approval.id) || "";
      reasonInput.setAttribute("aria-label", "审批理由");
      reasonInput.addEventListener("input", () => {
        workspace.approvalReasons.set(approval.id, reasonInput.value);
      });
      actions.appendChild(reasonLabel);
      actions.appendChild(reasonInput);

      const row = createTextElement("div", "approval-button-row");
      const isPending = workspace.approvalPendingIds.has(approval.id);
    const isUncertain = workspace.approvalUncertainById.has(approval.id);
      const locked = isPending || isUncertain;
      const approveButton = createTextElement(
        "button",
        "approve-button",
        isUncertain ? "结果未确认" : isPending ? "处理中…" : "批准",
      );
      approveButton.type = "button";
      approveButton.disabled = locked;
      approveButton.addEventListener("click", () => {
        decideApproval(approval.id, true);
      });
      const rejectButton = createTextElement(
        "button",
        "reject-button",
        isUncertain ? "结果未确认" : isPending ? "处理中…" : "拒绝",
      );
      rejectButton.type = "button";
      rejectButton.disabled = locked;
      rejectButton.addEventListener("click", () => {
        decideApproval(approval.id, false);
      });
      row.appendChild(approveButton);
      row.appendChild(rejectButton);
      actions.appendChild(row);
      const isRecovering = workspace.approvalRecoveryPendingIds.has(
        approval.id,
      );
      if (isUncertain || isRecovering) {
        const recoveryButton = createTextElement(
          "button",
          "secondary-button",
          isRecovering ? "正在核对…" : "刷新核对",
        );
        recoveryButton.type = "button";
        recoveryButton.disabled = isRecovering;
        recoveryButton.addEventListener("click", () => {
          recoverUncertainApproval(approval.id);
        });
        actions.appendChild(recoveryButton);
      }
      const taskDetailButton = createTextElement(
        "button",
        "secondary-button compact-button",
        "查看关联任务",
      );
      taskDetailButton.type = "button";
      taskDetailButton.addEventListener("click", () => {
        openTaskDetail(approval.task_id, { origin: "approval" });
      });
      actions.appendChild(taskDetailButton);

      item.appendChild(main);
      item.appendChild(actions);
      elements.approvalList.appendChild(item);
    }
  }

  async function loadApprovals(
    { mode = "initial", silentFailure = false } = {},
  ) {
    if (auth.status !== "authenticated") {
      return false;
    }
    if (
      mode === "more" &&
      (workspace.approvalLoadingMore || !workspace.approvalHasMore)
    ) {
      return false;
    }

    const generation = workspace.generation;
    const version = ++workspace.approvalRequestVersion;
    if (mode === "more") {
      workspace.approvalLoadingMore = true;
    } else if (mode === "initial") {
      workspace.approvalLoadingMore = false;
      workspace.approvals = [];
      workspace.approvalOffset = 0;
      workspace.approvalHasMore = false;
      workspace.approvalLoadState = "loading";
      workspace.approvalError = "";
      workspace.approvalPendingIds.clear();
      workspace.approvalUncertainById.clear();
      workspace.approvalReasons.clear();
    }
    renderApprovalState();

    const offset = mode === "more" ? workspace.approvalOffset : 0;
    try {
      const data = await apiRequest(
        `/api/approvals?status=pending&offset=${offset}&limit=${PAGE_SIZE}`,
        { method: "GET" },
      );
      if (
        generation !== workspace.generation ||
        version !== workspace.approvalRequestVersion ||
        auth.status !== "authenticated"
      ) {
        return false;
      }
      if (
        !Array.isArray(data) ||
        !data.every(
          (item) => isValidApproval(item) && item.status === "pending",
        )
      ) {
        throw new ApiError({
          status: 502,
          code: "invalid_approval_list",
          message: "服务返回的审批列表格式无效。",
        });
      }

      if (mode === "more") {
        workspace.approvals = mergeById(workspace.approvals, data);
      } else {
        const pendingIds = new Set(data.map((item) => item.id));
        const unresolved = workspace.approvals.filter(
          (item) =>
            workspace.approvalUncertainById.has(item.id) &&
            !pendingIds.has(item.id),
        );
        workspace.approvals = mergeById(unresolved, data);
      }
      workspace.approvalOffset = workspace.approvals.length;
      workspace.approvalHasMore = data.length === PAGE_SIZE;
      workspace.approvalLoadState =
        workspace.approvals.length > 0 ? "ready" : "empty";
      if (mode === "initial") {
        workspace.approvalPendingIds.clear();
      }
      const activeIds = new Set(workspace.approvals.map((item) => item.id));
      for (const id of [...workspace.approvalReasons.keys()]) {
        if (!activeIds.has(id)) {
          workspace.approvalReasons.delete(id);
        }
      }
      return true;
    } catch (error) {
      if (
        generation !== workspace.generation ||
        version !== workspace.approvalRequestVersion
      ) {
        return false;
      }
      if (error instanceof ApiError && error.status === 401) {
        return false;
      }
      if (silentFailure) {
        return false;
      }
      if (mode === "more") {
        setMessage(
          elements.approvalMessage,
          "加载更多审批失败，已保留现有列表。",
          "error",
        );
        return false;
      }
      if (mode === "refresh" && workspace.approvals.length > 0) {
        setMessage(
          elements.approvalMessage,
          "待审批列表刷新失败，已保留现有列表。",
          "error",
        );
        return false;
      }
      workspace.approvalLoadState = "error";
      workspace.approvalError = resourceError(error, "approval-list");
      return false;
    } finally {
      if (
        generation === workspace.generation &&
        version === workspace.approvalRequestVersion
      ) {
        workspace.approvalLoadingMore = false;
        renderApprovalState();
      }
    }
  }

  async function recoverUncertainApproval(approvalId) {
    const uncertain = workspace.approvalUncertainById.get(approvalId);
    if (!uncertain || workspace.approvalRecoveryPendingIds.has(approvalId)) {
      return;
    }
    const generation = workspace.generation;
    const version = ++workspace.approvalRequestVersion;
    workspace.approvalLoadingMore = false;
    workspace.approvalRecoveryPendingIds.add(approvalId);
    setMessage(elements.approvalMessage, "正在核对审批最新状态…", "info");
    renderApprovalState();

    try {
      const approval = await apiRequest(
        `/api/approvals/${encodeURIComponent(approvalId)}`,
        { method: "GET" },
      );
      if (
        generation !== workspace.generation ||
        version !== workspace.approvalRequestVersion ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (!isValidApproval(approval)) {
        throw new ApiError({
          status: 502,
          code: "invalid_approval_detail",
          message: "服务返回的审批详情格式无效。",
        });
      }

      workspace.approvalUncertainById.delete(approvalId);
      if (approval.status === "pending") {
        workspace.approvals = workspace.approvals.map((item) =>
          item.id === approvalId ? approval : item,
        );
        setMessage(
          elements.approvalMessage,
          "已重新核对，审批仍待处理，请重新确认操作。",
          "info",
        );
        return;
      }

      workspace.approvals = workspace.approvals.filter(
        (item) => item.id !== approvalId,
      );
      workspace.approvalReasons.delete(approvalId);
      workspace.approvalOffset = workspace.approvals.length;
      workspace.approvalLoadState =
        workspace.approvals.length > 0 ? "ready" : "empty";

      const taskId = approval.task_id || uncertain.taskId;
      try {
        const task = await apiRequest(
          `/api/tasks/${encodeURIComponent(taskId)}`,
          { method: "GET" },
        );
        if (
          generation !== workspace.generation ||
          auth.status !== "authenticated"
        ) {
          return;
        }
        if (!isValidTask(task)) {
          throw new ApiError({
            status: 502,
            code: "invalid_task_response",
            message: "服务返回的任务数据不完整。",
          });
        }
        updateExistingTaskInWorkspace(task);
        if (approval.status === "approved" && task.status === "queued") {
          setMessage(
            elements.approvalMessage,
            "已重新核对：审批已通过，任务已进入队列。",
            "success",
          );
        } else if (
          approval.status === "rejected" &&
          task.status === "cancelled"
        ) {
          setMessage(
            elements.approvalMessage,
            "已重新核对：审批已拒绝，任务已取消。",
            "success",
          );
        } else {
          setMessage(
            elements.approvalMessage,
            `已重新核对：审批状态为 ${approval.status}，当前任务状态：${taskStatusLabel(task.status)}。`,
            "success",
          );
        }
      } catch (error) {
        if (
          generation !== workspace.generation ||
          auth.status !== "authenticated" ||
          (error instanceof ApiError && error.status === 401)
        ) {
          return;
        }
        setMessage(
          elements.approvalMessage,
          "审批状态已核对，但关联任务状态刷新失败。",
          "error",
        );
      }
    } catch (error) {
      if (
        generation !== workspace.generation ||
        version !== workspace.approvalRequestVersion ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (error instanceof ApiError && error.status === 401) {
        return;
      }
      setMessage(
        elements.approvalMessage,
        "无法确认审批最新状态，请稍后重试核对，不要立即重复提交审批。",
        "error",
      );
    } finally {
      if (generation === workspace.generation) {
        workspace.approvalRecoveryPendingIds.delete(approvalId);
        renderApprovalState();
      }
    }
  }

  async function decideApproval(approvalId, approve) {
    if (
      workspace.approvalPendingIds.has(approvalId) ||
      workspace.approvalUncertainById.has(approvalId)
    ) {
      return;
    }
    const approval = workspace.approvals.find(
      (item) => item.id === approvalId,
    );
    if (!approval) {
      return;
    }

    const generation = workspace.generation;
    const taskId = approval.task_id;
    const reason = (workspace.approvalReasons.get(approvalId) || "").trim();
    workspace.approvalPendingIds.add(approvalId);
    setMessage(
      elements.approvalMessage,
      approve ? "正在提交批准请求…" : "正在提交拒绝请求…",
      "info",
    );
    renderApprovalList();

    try {
      await apiRequest(
        `/api/approvals/${encodeURIComponent(approvalId)}/${approve ? "approve" : "reject"}`,
        {
          method: "POST",
          json: reason ? { reason } : {},
        },
      );
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }

      workspace.approvals = workspace.approvals.filter(
        (item) => item.id !== approvalId,
      );
      workspace.approvalReasons.delete(approvalId);
      workspace.approvalOffset = workspace.approvals.length;
      workspace.approvalLoadState =
        workspace.approvals.length > 0 ? "ready" : "empty";
      renderApprovalState();

      let taskFetchOk = false;
      let refreshedTask = null;
      try {
        refreshedTask = await apiRequest(
          `/api/tasks/${encodeURIComponent(taskId)}`,
          { method: "GET" },
        );
        if (
          generation !== workspace.generation ||
          auth.status !== "authenticated"
        ) {
          return;
        }
        if (!isValidTask(refreshedTask)) {
          throw new ApiError({
            status: 502,
            code: "invalid_task_response",
            message: "服务返回的任务数据不完整。",
          });
        }
        taskFetchOk = true;
        updateExistingTaskInWorkspace(refreshedTask);
      } catch (error) {
        if (
          generation !== workspace.generation ||
          auth.status !== "authenticated" ||
          (error instanceof ApiError && error.status === 401)
        ) {
          return;
        }
      }

      const approvalsRefreshOk = await loadApprovals({
        mode: "refresh",
        silentFailure: true,
      });
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }

      if (!taskFetchOk) {
        setMessage(
          elements.approvalMessage,
          "审批已提交，但任务状态刷新失败。",
          "error",
        );
      } else if (!approvalsRefreshOk) {
        setMessage(
          elements.approvalMessage,
          "审批已提交，但待审批列表刷新失败。",
          "error",
        );
      } else if (approve && refreshedTask.status === "queued") {
        setMessage(
          elements.approvalMessage,
          "已批准，任务已进入队列，等待 Worker 执行。",
          "success",
        );
      } else if (!approve && refreshedTask.status === "cancelled") {
        setMessage(
          elements.approvalMessage,
          "已拒绝，任务已取消。",
          "success",
        );
      } else {
        setMessage(
          elements.approvalMessage,
          `审批已提交，当前任务状态：${taskStatusLabel(refreshedTask.status)}。`,
          "success",
        );
      }
    } catch (error) {
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (error instanceof ApiError && error.status === 401) {
        return;
      }
      if (error instanceof ApiError && error.status === 409) {
        setMessage(
          elements.approvalMessage,
          "审批已处理或任务状态已变化，正在刷新。",
          "error",
        );
        try {
          const task = await apiRequest(
            `/api/tasks/${encodeURIComponent(taskId)}`,
            { method: "GET" },
          );
          if (
            generation === workspace.generation &&
            auth.status === "authenticated"
          ) {
            updateExistingTaskInWorkspace(task);
          }
        } catch (taskError) {
          if (
            generation !== workspace.generation ||
            (taskError instanceof ApiError && taskError.status === 401)
          ) {
            return;
          }
        }
        await loadApprovals({ mode: "refresh", silentFailure: true });
      } else if (
        !(error instanceof ApiError) ||
        error.status === 0 ||
        error.status >= 500
      ) {
        workspace.approvalUncertainById.set(approvalId, {
          approvalId,
          taskId,
        });
        setMessage(
          elements.approvalMessage,
          "审批请求结果未确认，请刷新审批和任务状态核对，不要立即重复提交。",
          "error",
        );
      } else if (error.status === 404) {
        setMessage(
          elements.approvalMessage,
          "审批不存在或当前账户无权访问。",
          "error",
        );
      } else {
        setMessage(
          elements.approvalMessage,
          resourceError(error, "approval"),
          "error",
        );
      }
    } finally {
      if (generation === workspace.generation) {
        workspace.approvalPendingIds.delete(approvalId);
        renderApprovalState();
      }
    }
  }

  function selectProject(projectId, { force = false } = {}) {
    const project = workspace.projects.find((item) => item.id === projectId);
    if (
      !project ||
      workspace.sessionCreatePending ||
      workspace.taskCreatePending
    ) {
      return;
    }
    if (!force && workspace.selectedProjectId === projectId) {
      return;
    }

    workspace.selectedProjectId = projectId;
    if (!force) {
      setMessage(elements.projectMessage, "", "info");
    }
    setMessage(elements.sessionMessage, "", "info");
    setMessage(elements.sessionCreateMessage, "", "info");
    resetSessionState();
    renderProjectState();
    renderSelectionSummary();
    void loadSessions(projectId, { mode: "initial" });
  }

  function selectSession(sessionId) {
    const session = workspace.sessions.find((item) => item.id === sessionId);
    if (
      !session ||
      session.status !== "active" ||
      workspace.taskCreatePending ||
      workspace.sessionCreatePending
    ) {
      return;
    }
    if (workspace.selectedSessionId === sessionId) {
      return;
    }
    workspace.selectedSessionId = sessionId;
    setMessage(elements.sessionMessage, "", "info");
    setMessage(elements.taskMessage, "", "info");
    renderSessionList();
    renderSelectionSummary();
    resetTaskState();
    resetTaskDetailState();
    void loadTasks(sessionId, { mode: "initial" });
  }

  async function createProject({
    projectType,
    nameInput,
    descriptionInput,
    pathInput,
    messageElement,
  }) {
    if (workspace.projectCreatePending) {
      return;
    }
    const name = nameInput.value.trim();
    const description = descriptionInput.value.trim();
    const rootPath = pathInput ? pathInput.value.trim() : "";
    if (!name || (projectType === "existing" && !rootPath)) {
      setMessage(
        elements.projectMessage,
        projectType === "existing"
          ? "请输入项目名称和本机目录路径。"
          : "请输入项目名称。",
        "error",
      );
      return;
    }

    const payload = { name, project_type: projectType };
    if (description) {
      payload.description = description;
    }
    if (projectType === "existing") {
      payload.root_path = rootPath;
    }

    const generation = workspace.generation;
    setProjectFormPending(true);
    setMessage(messageElement, "正在提交创建请求…", "info");
    setMessage(elements.projectMessage, "", "info");
    renderProjectState();

    try {
      const created = await apiRequest("/api/projects", {
        method: "POST",
        json: payload,
      });
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (!isValidProject(created)) {
        throw new ApiError({
          status: 502,
          code: "invalid_project_response",
          message: "服务返回的项目数据不完整。",
        });
      }

      workspace.projects = mergeById([created], workspace.projects);
      workspace.projectLoadState = "ready";
      workspace.projectOffset = workspace.projects.length;
      nameInput.value = "";
      descriptionInput.value = "";
      if (pathInput) {
        pathInput.value = "";
      }
      setMessage(messageElement, "项目已创建并选择。", "success");
      setMessage(elements.projectMessage, "项目已创建。", "success");
      selectProject(created.id, { force: true });
      await loadProjects({
        mode: "refresh",
        ensureProject: created,
      });
    } catch (error) {
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (error instanceof ApiError && error.status === 401) {
        return;
      }
      setMessage(
        messageElement,
        `创建失败：${resourceError(error, "project-create")}`,
        "error",
      );
    } finally {
      if (generation === workspace.generation) {
        setProjectFormPending(false);
        renderProjectState();
      }
    }
  }

  async function createSession() {
    if (workspace.sessionCreatePending) {
      return;
    }
    const project = selectedProject();
    if (!project || project.status !== "active") {
      setMessage(
        elements.sessionCreateMessage,
        "只能为可用项目创建会话。",
        "error",
      );
      return;
    }

    const title = elements.sessionTitleInput.value.trim();
    const payload = { project_id: project.id };
    if (title) {
      payload.title = title;
    }
    const generation = workspace.generation;
    const projectId = project.id;
    workspace.sessionCreatePending = true;
    setMessage(elements.sessionCreateMessage, "正在创建会话…", "info");
    setMessage(elements.sessionMessage, "", "info");
    renderProjectList();
    renderSessionState();

    try {
      const created = await apiRequest("/api/sessions", {
        method: "POST",
        json: payload,
      });
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (!isValidSession(created) || created.project_id !== projectId) {
        throw new ApiError({
          status: 502,
          code: "invalid_session_response",
          message: "服务返回的会话数据不完整。",
        });
      }
      if (workspace.selectedProjectId !== projectId) {
        setMessage(
          elements.sessionMessage,
          "会话已在之前选择的项目中创建，当前选择未改变。",
          "info",
        );
        return;
      }

      workspace.sessions = mergeById([created], workspace.sessions);
      workspace.sessionLoadState = "ready";
      workspace.sessionOffset = workspace.sessions.length;
      workspace.selectedSessionId =
        created.status === "active" ? created.id : null;
      resetTaskState();
      if (created.status === "active") {
        void loadTasks(created.id, { mode: "initial" });
      }
      elements.sessionTitleInput.value = "";
      setMessage(elements.sessionCreateMessage, "会话已创建并选择。", "success");
      setMessage(elements.sessionMessage, "会话已创建。", "success");
      renderSessionState();
      await loadSessions(projectId, {
        mode: "refresh",
        ensureSession: created,
      });
    } catch (error) {
      if (
        generation !== workspace.generation ||
        auth.status !== "authenticated"
      ) {
        return;
      }
      if (error instanceof ApiError && error.status === 401) {
        return;
      }
      setMessage(
        elements.sessionCreateMessage,
        `创建失败：${resourceError(error, "session-create")}`,
        "error",
      );
    } finally {
      if (generation === workspace.generation) {
        workspace.sessionCreatePending = false;
        renderProjectList();
        renderSessionState();
      }
    }
  }

  function applyAuthenticatedPayload(payload) {
    if (
      !payload ||
      typeof payload !== "object" ||
      !payload.user ||
      typeof payload.user.username !== "string" ||
      typeof payload.csrf_token !== "string" ||
      !payload.csrf_token
    ) {
      throw new ApiError({
        status: 502,
        code: "invalid_auth_response",
        message: "服务返回的登录信息不完整。",
      });
    }
    showAuthenticated(payload.user, payload.csrf_token);
  }

  async function enterAuthenticatedWorkspace(payload) {
    applyAuthenticatedPayload(payload);
    await loadProjects({ mode: "initial" });
    await loadApprovals({ mode: "initial" });
    await loadHistory({ mode: "initial" });
  }

  async function initializeAuth() {
    if (auth.initializationPending) {
      return;
    }
    const version = ++auth.initializationVersion;
    auth.initializationPending = true;
    elements.authRetryButton.disabled = true;
    setAuthState("initializing");
    elements.loginForm.hidden = false;
    elements.authErrorPanel.hidden = true;
    setMessage(elements.authErrorMessage, "", "error");
    setMessage(elements.loginMessage, "", "info");
    showView("initializing");

    try {
      const payload = await performRequest(
        "/api/auth/me",
        { method: "GET" },
        { csrf: false, handleUnauthorized: false },
      );
      if (version !== auth.initializationVersion) {
        return;
      }
      await enterAuthenticatedWorkspace(payload);
    } catch (error) {
      if (version !== auth.initializationVersion) {
        return;
      }
      if (error instanceof ApiError && error.status === 401) {
        showUnauthenticated();
      } else {
        const message =
          error instanceof Error
            ? error.message
            : "无法确认登录状态，请稍后重试。";
        showInitializationError(message);
      }
    } finally {
      if (version === auth.initializationVersion) {
        auth.initializationPending = false;
        elements.authRetryButton.disabled = false;
      }
    }
  }

  async function login(username, password) {
    if (auth.status === "login_pending") {
      return;
    }
    invalidateAuthenticationRequest();

    const normalizedUsername = username.trim();
    elements.loginPassword.value = "";
    if (!normalizedUsername || !password) {
      setMessage(elements.loginMessage, "请输入用户名和密码。", "error");
      setAuthState("unauthenticated");
      return;
    }

    setAuthState("login_pending");
    elements.loginSubmit.disabled = true;
    elements.loginSubmit.textContent = "登录中…";
    setMessage(elements.loginMessage, "正在验证账户…", "info");

    try {
      const payload = await performRequest(
        "/api/auth/login",
        {
          method: "POST",
          json: {
            username: normalizedUsername,
            password,
          },
        },
        { csrf: false, handleUnauthorized: false },
      );
      await enterAuthenticatedWorkspace(payload);
    } catch (error) {
      setAuthState("unauthenticated");
      let message = "登录失败，请稍后重试。";
      if (error instanceof ApiError) {
        if (error.status === 401) {
          message = "用户名或密码错误。";
        } else if (error.status === 429) {
          message = "登录尝试次数过多，请稍后再试。";
        } else {
          message = error.message;
        }
      }
      setMessage(elements.loginMessage, message, "error");
    } finally {
      elements.loginSubmit.disabled = false;
      elements.loginSubmit.textContent = "登录";
      elements.loginPassword.value = "";
    }
  }

  async function logout() {
    if (auth.status !== "authenticated" || elements.logoutButton.disabled) {
      return;
    }
    invalidateAuthenticationRequest();

    elements.logoutButton.disabled = true;
    elements.logoutButton.textContent = "退出中…";
    setMessage(elements.mainMessage, "正在请求安全退出…", "info");

    try {
      await performRequest(
        "/api/auth/logout",
        { method: "POST" },
        { csrf: true, handleUnauthorized: false },
      );
      showUnauthenticated("已安全退出当前会话。", "success");
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) {
        showUnauthenticated("会话已失效，请重新登录。", "error");
        return;
      }
      const message =
        error instanceof Error ? error.message : "退出请求失败。";
      setMessage(elements.mainMessage, `退出未确认：${message}`, "error");
    } finally {
      elements.logoutButton.disabled = false;
      elements.logoutButton.textContent = "退出";
    }
  }

  function navigateToSection(sectionId) {
    const section = document.getElementById(sectionId);
    if (!section || auth.status !== "authenticated") {
      return;
    }

    for (const button of sectionTargets) {
      if (button.dataset.sectionTarget === sectionId) {
        button.setAttribute("aria-current", "location");
      } else {
        button.removeAttribute("aria-current");
      }
    }
    section.scrollIntoView({ block: "start" });
  }

  function bindEvents() {
    elements.loginForm.addEventListener("submit", (event) => {
      event.preventDefault();
      login(elements.loginUsername.value, elements.loginPassword.value);
    });
    elements.authRetryButton.addEventListener("click", initializeAuth);
    elements.logoutButton.addEventListener("click", logout);
    elements.projectRetryButton.addEventListener("click", () => {
      loadProjects({ mode: "initial" });
    });
    elements.projectLoadMoreButton.addEventListener("click", () => {
      loadProjects({ mode: "more" });
    });
    elements.sessionRetryButton.addEventListener("click", () => {
      if (workspace.selectedProjectId) {
        loadSessions(workspace.selectedProjectId, { mode: "initial" });
      }
    });
    elements.sessionLoadMoreButton.addEventListener("click", () => {
      if (workspace.selectedProjectId) {
        loadSessions(workspace.selectedProjectId, { mode: "more" });
      }
    });
    elements.managedProjectForm.addEventListener("submit", (event) => {
      event.preventDefault();
      createProject({
        projectType: "managed",
        nameInput: elements.managedProjectName,
        descriptionInput: elements.managedProjectDescription,
        pathInput: null,
        messageElement: elements.managedProjectMessage,
      });
    });
    elements.existingProjectForm.addEventListener("submit", (event) => {
      event.preventDefault();
      createProject({
        projectType: "existing",
        nameInput: elements.existingProjectName,
        descriptionInput: elements.existingProjectDescription,
        pathInput: elements.existingProjectPath,
        messageElement: elements.existingProjectMessage,
      });
    });
    elements.sessionForm.addEventListener("submit", (event) => {
      event.preventDefault();
      createSession();
    });
    elements.taskForm.addEventListener("submit", (event) => {
      event.preventDefault();
      createTask();
    });
    elements.taskRefreshButton.addEventListener("click", () => {
      if (workspace.selectedSessionId) {
        setMessage(elements.taskMessage, "", "info");
        loadTasks(workspace.selectedSessionId, { mode: "initial" });
      }
    });
    elements.taskLoadMoreButton.addEventListener("click", () => {
      if (workspace.selectedSessionId) {
        loadTasks(workspace.selectedSessionId, { mode: "more" });
      }
    });
    elements.approvalRefreshButton.addEventListener("click", () => {
      setMessage(elements.approvalMessage, "", "info");
      loadApprovals({ mode: "refresh" });
    });
    elements.approvalLoadMoreButton.addEventListener("click", () => {
      loadApprovals({ mode: "more" });
    });
    elements.taskDetailCloseButton.addEventListener("click", closeTaskDetail);
    elements.taskDetailRefreshButton.addEventListener(
      "click",
      manualRefreshTaskDetail,
    );
    elements.taskCancelButton.addEventListener("click", () => {
      if (
        workspace.taskDetail &&
        !isCancelPending(workspace.taskDetail.id) &&
        !isCancelUncertain(workspace.taskDetail.id)
      ) {
        elements.taskCancelConfirmation.hidden = false;
        renderTaskDetailState();
        elements.taskCancelConfirmation.hidden = false;
      }
    });
    elements.taskCancelBackButton.addEventListener("click", () => {
      elements.taskCancelConfirmation.hidden = true;
    });
    elements.taskCancelConfirmButton.addEventListener(
      "click",
      cancelSelectedTask,
    );
    elements.taskEventsLoadMoreButton.addEventListener("click", () => {
      const taskId = workspace.selectedTaskId;
      if (
        taskId &&
        !workspace.eventsLoadingMore &&
        !hasTaskDetailRefreshInFlight(taskId) &&
        !isTaskAutoRefreshActiveFor(taskId) &&
        !isCancelPending(taskId)
      ) {
        loadTaskEvents(taskId, {
          initial: false,
          maxPages: 1,
        });
      }
    });
    elements.historyStatusFilter.addEventListener("change", () => {
      changeHistoryFilter(elements.historyStatusFilter.value);
    });
    elements.historyRefreshButton.addEventListener("click", () => {
      loadHistory({ mode: "refresh" });
    });
    elements.historyLoadMoreButton.addEventListener("click", () => {
      loadHistory({ mode: "more" });
    });

    for (const button of sectionTargets) {
      button.addEventListener("click", () => {
        navigateToSection(button.dataset.sectionTarget);
      });
    }
    document.addEventListener("visibilitychange", handleTaskVisibilityChange);
  }

  async function initialize() {
    bindEvents();
    await initializeAuth();
    resolveReady();
  }

  window.RemoteAgentUI = Object.freeze({
    showView,
    getCurrentView,
    api: Object.freeze({
      request: apiRequest,
    }),
    ready,
  });

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initialize, { once: true });
  } else {
    initialize();
  }
})();
