"use strict";

(() => {
  const STORAGE_KEYS = Object.freeze({
    theme: "remoteagent.theme",
    locale: "remoteagent.locale",
  });
  const THEMES = Object.freeze(["system", "light", "dark"]);
  const LOCALES = Object.freeze(["zh-CN", "en-US"]);
  const DEFAULT_THEME = "system";
  const DEFAULT_LOCALE = "zh-CN";
  const DARK_MEDIA_QUERY = "(prefers-color-scheme: dark)";

  if (window.RemoteAgentPreferences) {
    window.RemoteAgentPreferences.applyTheme();
    return;
  }

  const root = document.documentElement;
  let themePreference = DEFAULT_THEME;
  let locale = DEFAULT_LOCALE;
  let mediaQuery = null;
  let mediaListenerAttached = false;
  let themeSelectBound = false;
  let domReadyListenerAttached = false;

  function getStorage() {
    try {
      return window.localStorage || null;
    } catch (_error) {
      return null;
    }
  }

  function readStoredValue(key) {
    const storage = getStorage();
    if (!storage) {
      return null;
    }
    try {
      return storage.getItem(key);
    } catch (_error) {
      return null;
    }
  }

  function writeStoredValue(key, value) {
    const storage = getStorage();
    if (!storage) {
      return false;
    }
    try {
      storage.setItem(key, value);
      return true;
    } catch (_error) {
      return false;
    }
  }

  function normalizeTheme(value) {
    return THEMES.includes(value) ? value : DEFAULT_THEME;
  }

  function normalizeLocale(value) {
    return LOCALES.includes(value) ? value : DEFAULT_LOCALE;
  }

  function getMediaQuery() {
    if (mediaQuery || typeof window.matchMedia !== "function") {
      return mediaQuery;
    }
    try {
      mediaQuery = window.matchMedia(DARK_MEDIA_QUERY);
    } catch (_error) {
      mediaQuery = null;
    }
    return mediaQuery;
  }

  function systemPrefersDark() {
    const query = getMediaQuery();
    return Boolean(query && query.matches);
  }

  function resolveTheme(preference) {
    return preference === "system"
      ? systemPrefersDark()
        ? "dark"
        : "light"
      : preference;
  }

  function dispatchPreferenceEvent(name, detail) {
    if (typeof window.dispatchEvent !== "function") {
      return;
    }
    const event =
      typeof CustomEvent === "function"
        ? new CustomEvent(name, { detail })
        : { type: name, detail };
    try {
      window.dispatchEvent(event);
    } catch (_error) {
      // Preference changes must never affect application startup.
    }
  }

  function applyDocumentAttributes() {
    const resolvedTheme = resolveTheme(themePreference);
    root.setAttribute("data-theme-preference", themePreference);
    root.setAttribute("data-theme", resolvedTheme);
    root.lang = locale;
    root.setAttribute("lang", locale);
    root.dataset.locale = locale;

    const select = document.getElementById("theme-select");
    if (select && select.value !== themePreference) {
      select.value = themePreference;
    }
    return resolvedTheme;
  }

  function handleSystemThemeChange() {
    if (themePreference !== "system") {
      return;
    }
    const resolvedTheme = applyDocumentAttributes();
    dispatchPreferenceEvent("remoteagent:themechange", {
      preference: themePreference,
      resolvedTheme,
      source: "system",
    });
  }

  function attachSystemThemeListener() {
    if (mediaListenerAttached) {
      return;
    }
    const query = getMediaQuery();
    if (!query) {
      return;
    }
    if (typeof query.addEventListener === "function") {
      query.addEventListener("change", handleSystemThemeChange);
      mediaListenerAttached = true;
    } else if (typeof query.addListener === "function") {
      query.addListener(handleSystemThemeChange);
      mediaListenerAttached = true;
    }
  }

  function handleThemeSelectChange(event) {
    setThemePreference(event && event.target ? event.target.value : "");
  }

  function bindThemeSelect() {
    if (themeSelectBound) {
      return true;
    }
    const select = document.getElementById("theme-select");
    if (!select) {
      return false;
    }
    select.value = themePreference;
    select.addEventListener("change", handleThemeSelectChange);
    themeSelectBound = true;
    return true;
  }

  function scheduleThemeSelectBinding() {
    if (themeSelectBound) {
      return;
    }
    if (document.readyState !== "loading") {
      bindThemeSelect();
      return;
    }
    if (domReadyListenerAttached) {
      return;
    }
    domReadyListenerAttached = true;
    document.addEventListener(
      "DOMContentLoaded",
      () => {
        bindThemeSelect();
        applyDocumentAttributes();
      },
      { once: true },
    );
  }

  function getThemePreference() {
    return themePreference;
  }

  function getResolvedTheme() {
    return resolveTheme(themePreference);
  }

  function applyTheme() {
    return applyDocumentAttributes();
  }

  function setThemePreference(theme) {
    const nextTheme = normalizeTheme(theme);
    themePreference = nextTheme;
    writeStoredValue(STORAGE_KEYS.theme, nextTheme);
    const resolvedTheme = applyDocumentAttributes();
    dispatchPreferenceEvent("remoteagent:themechange", {
      preference: nextTheme,
      resolvedTheme,
      source: "user",
    });
    return resolvedTheme;
  }

  function getLocale() {
    return locale;
  }

  function setLocale(nextLocale) {
    const normalized = normalizeLocale(nextLocale);
    locale = normalized;
    writeStoredValue(STORAGE_KEYS.locale, normalized);
    root.lang = normalized;
    root.setAttribute("lang", normalized);
    root.dataset.locale = normalized;
    dispatchPreferenceEvent("remoteagent:localechange", { locale: normalized });
    return normalized;
  }

  themePreference = normalizeTheme(readStoredValue(STORAGE_KEYS.theme));
  locale = normalizeLocale(readStoredValue(STORAGE_KEYS.locale));

  window.RemoteAgentPreferences = Object.freeze({
    STORAGE_KEYS,
    THEMES,
    LOCALES,
    getThemePreference,
    getResolvedTheme,
    setThemePreference,
    getLocale,
    setLocale,
    applyTheme,
  });

  applyDocumentAttributes();
  attachSystemThemeListener();
  scheduleThemeSelectBinding();
})();
