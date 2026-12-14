/**
 * Entry point for the aegis-gate Admin Control Plane UI.
 * Manages tab navigation, admin token session state, auto-refresh, and modal/toast UX.
 */

import { ApiError, ConsoleApi } from "./api.js";
import type { CreateKeyResponse } from "./api.js";
import {
  clearEl,
  el,
  renderAuditAndUsage,
  renderOverview,
  renderPlayground,
  renderTenantsAndKeys,
  renderUpstreams,
} from "./components.js";

type TabId = "overview" | "upstreams" | "tenants" | "audit" | "playground";

const api = new ConsoleApi();

let activeTab: TabId = "overview";
let autoRefreshHandle: number | null = null;
let knownModels: string[] = ["gpt-4o", "gpt-4o-mini", "claude-sonnet-4"];
let playgroundInitialized = false;

function requireEl<T extends HTMLElement>(id: string): T {
  const node = document.getElementById(id);
  if (!node) {
    throw new Error(`Missing required DOM element #${id}`);
  }
  return node as T;
}

const healthPill = requireEl<HTMLSpanElement>("health-pill");
const authForm = requireEl<HTMLFormElement>("auth-form");
const tokenInput = requireEl<HTMLInputElement>("admin-token-input");
const disconnectBtn = requireEl<HTMLButtonElement>("disconnect-btn");
const autoRefreshToggle = requireEl<HTMLInputElement>("auto-refresh-toggle");
const refreshBtn = requireEl<HTMLButtonElement>("refresh-btn");
const statusBanner = requireEl<HTMLDivElement>("status-banner");
const toastContainer = requireEl<HTMLDivElement>("toast-container");

const secretModal = requireEl<HTMLDivElement>("secret-modal");
const modalSecretVal = requireEl<HTMLElement>("modal-secret-value");
const modalKeyMeta = requireEl<HTMLDivElement>("modal-key-meta");
const modalCopyBtn = requireEl<HTMLButtonElement>("modal-copy-btn");
const modalCloseBtn = requireEl<HTMLButtonElement>("modal-close-btn");

const panels: Record<TabId, HTMLElement> = {
  overview: requireEl<HTMLElement>("panel-overview"),
  upstreams: requireEl<HTMLElement>("panel-upstreams"),
  tenants: requireEl<HTMLElement>("panel-tenants"),
  audit: requireEl<HTMLElement>("panel-audit"),
  playground: requireEl<HTMLElement>("panel-playground"),
};

function showToast(message: string, kind: "info" | "success" | "error" = "info"): void {
  const cls =
    kind === "success"
      ? "toast toast-success"
      : kind === "error"
        ? "toast toast-error"
        : "toast";
  const node = el("div", { className: cls, text: message });
  toastContainer.appendChild(node);
  window.setTimeout(() => {
    node.remove();
  }, 4000);
}

function showBanner(message: string | null, isError = false): void {
  if (!message) {
    statusBanner.hidden = true;
    statusBanner.textContent = "";
    statusBanner.className = "banner";
    return;
  }
  statusBanner.hidden = false;
  statusBanner.textContent = message;
  statusBanner.className = isError ? "banner banner-error" : "banner";
}

function openSecretModal(created: CreateKeyResponse): void {
  modalSecretVal.textContent = created.secret;
  modalKeyMeta.textContent = `Key ID: ${created.key.id} · Name: ${created.key.name} · Scopes: ${created.key.scopes.join(", ")}`;
  secretModal.hidden = false;
}

function syncAuthUi(): void {
  const hasToken = api.getToken().length > 0;
  disconnectBtn.hidden = !hasToken;
  tokenInput.placeholder = hasToken ? "Token saved in session (enter to replace)" : "Admin token or admin key...";
}

async function checkHealth(): Promise<void> {
  try {
    const h = await api.health();
    healthPill.className = "pill pill-green";
    healthPill.textContent = `ONLINE v${h.version}`;
  } catch {
    healthPill.className = "pill pill-red";
    healthPill.textContent = "OFFLINE";
  }
}

function ensurePlaygroundMounted(): void {
  if (playgroundInitialized) return;
  playgroundInitialized = true;
  renderPlayground(panels.playground, knownModels, async (params, ui) => {
    try {
      const res = await api.runPlayground({
        ...params,
        onChunk: (delta, headers) => {
          ui.appendOutput(delta);
          ui.setMeta(null, null, headers);
        },
      });
      if (!params.stream || res.status >= 400) {
        ui.setOutput(res.content);
      }
      ui.setMeta(res.status, res.elapsedMs, res.headers);
      if (res.status >= 400) {
        showToast(`Gateway returned HTTP ${res.status}`, "error");
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      ui.setOutput(`Error: ${msg}`);
      showToast(msg, "error");
    }
  });
}

async function loadActiveTab(): Promise<void> {
  await checkHealth();

  if (activeTab === "playground") {
    showBanner(null);
    ensurePlaygroundMounted();
    return;
  }

  if (!api.getToken()) {
    showBanner("Enter your aegis-gate Admin Token above to inspect metrics, circuit breakers, tenants, and audit logs.");
    clearEl(panels[activeTab]);
    panels[activeTab].appendChild(
      el("div", {
        className: "card empty-state",
        text: "Admin authentication required. Sign in using the token bar in the top-right corner.",
      }),
    );
    return;
  }

  try {
    showBanner(null);
    if (activeTab === "overview") {
      const overview = await api.overview();
      const models = new Set<string>();
      for (const u of overview.upstreams) {
        for (const m of u.models) {
          if (m !== "*") models.add(m);
        }
      }
      if (models.size > 0) knownModels = Array.from(models).sort();

      renderOverview(panels.overview, overview, async () => {
        try {
          await api.clearCache();
          showToast("Response cache cleared.", "success");
          await loadActiveTab();
        } catch (err) {
          showToast(err instanceof Error ? err.message : String(err), "error");
        }
      });
    } else if (activeTab === "upstreams") {
      const upstreams = await api.listUpstreams();
      renderUpstreams(panels.upstreams, upstreams, {
        onTrip: async (name: string) => {
          try {
            await api.tripUpstream(name);
            showToast(`Circuit breaker tripped (OPEN) for '${name}'.`, "success");
            await loadActiveTab();
          } catch (err) {
            showToast(err instanceof Error ? err.message : String(err), "error");
          }
        },
        onReset: async (name: string) => {
          try {
            await api.resetUpstream(name);
            showToast(`Circuit breaker reset (CLOSED) for '${name}'.`, "success");
            await loadActiveTab();
          } catch (err) {
            showToast(err instanceof Error ? err.message : String(err), "error");
          }
        },
      });
    } else if (activeTab === "tenants") {
      const [tenants, keys] = await Promise.all([api.listTenants(), api.listKeys()]);
      renderTenantsAndKeys(panels.tenants, tenants, keys, {
        onCreateTenant: async (payload) => {
          try {
            const t = await api.createTenant(payload);
            showToast(`Tenant '${t.name}' created.`, "success");
            await loadActiveTab();
          } catch (err) {
            showToast(err instanceof Error ? err.message : String(err), "error");
          }
        },
        onCreateKey: async (payload) => {
          try {
            const created = await api.createKey(payload);
            openSecretModal(created);
            showToast(`Virtual key '${created.key.name}' issued.`, "success");
            await loadActiveTab();
          } catch (err) {
            showToast(err instanceof Error ? err.message : String(err), "error");
          }
        },
        onRevokeKey: async (keyId) => {
          try {
            await api.revokeKey(keyId);
            showToast(`Key '${keyId}' revoked.`, "success");
            await loadActiveTab();
          } catch (err) {
            showToast(err instanceof Error ? err.message : String(err), "error");
          }
        },
      });
    } else if (activeTab === "audit") {
      const [audit, usage] = await Promise.all([api.listAudit(100), api.listUsage(100)]);
      renderAuditAndUsage(panels.audit, audit, usage);
    }
  } catch (err) {
    if (err instanceof ApiError && (err.status === 401 || err.status === 403)) {
      showBanner(`Authentication failed (${err.status}): ${err.message}. Check your admin token.`, true);
    } else {
      const msg = err instanceof Error ? err.message : String(err);
      showBanner(`Failed to load ${activeTab}: ${msg}`, true);
    }
  }
}

function setActiveTab(tab: TabId): void {
  activeTab = tab;
  const tabButtons = document.querySelectorAll<HTMLButtonElement>(".tab-btn");
  tabButtons.forEach((btn) => {
    const isMatch = btn.dataset["tab"] === tab;
    btn.classList.toggle("active", isMatch);
  });
  (Object.keys(panels) as TabId[]).forEach((key) => {
    const isMatch = key === tab;
    panels[key].hidden = !isMatch;
    panels[key].classList.toggle("active", isMatch);
  });
  void loadActiveTab();
}

function setupEvents(): void {
  document.querySelectorAll<HTMLButtonElement>(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const tab = btn.dataset["tab"] as TabId | undefined;
      if (tab && tab in panels) {
        setActiveTab(tab);
      }
    });
  });

  authForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    const val = tokenInput.value.trim();
    if (!val) return;
    api.setToken(val);
    tokenInput.value = "";
    syncAuthUi();
    showToast("Admin token saved for this browser session.", "success");
    void loadActiveTab();
  });

  disconnectBtn.addEventListener("click", () => {
    api.clearToken();
    syncAuthUi();
    showToast("Signed out of admin session.", "info");
    void loadActiveTab();
  });

  refreshBtn.addEventListener("click", () => {
    void loadActiveTab();
  });

  autoRefreshToggle.addEventListener("change", () => {
    if (autoRefreshHandle !== null) {
      window.clearInterval(autoRefreshHandle);
      autoRefreshHandle = null;
    }
    if (autoRefreshToggle.checked) {
      autoRefreshHandle = window.setInterval(() => {
        if (activeTab !== "playground") {
          void loadActiveTab();
        }
      }, 5000);
    }
  });

  modalCloseBtn.addEventListener("click", () => {
    secretModal.hidden = true;
    modalSecretVal.textContent = "";
  });

  secretModal.addEventListener("click", (ev) => {
    if (ev.target === secretModal) {
      secretModal.hidden = true;
      modalSecretVal.textContent = "";
    }
  });

  modalCopyBtn.addEventListener("click", async () => {
    const secret = modalSecretVal.textContent ?? "";
    if (!secret) return;
    try {
      await navigator.clipboard.writeText(secret);
      showToast("Secret copied to clipboard.", "success");
    } catch {
      showToast("Copy failed — please select and copy manually.", "error");
    }
  });
}

syncAuthUi();
setupEvents();
void loadActiveTab();
