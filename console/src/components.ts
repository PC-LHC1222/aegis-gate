/**
 * Pure, XSS-safe DOM rendering components for the aegis-gate Admin Control Plane.
 * All dynamic strings are mounted via `textContent` / DOM properties — never raw innerHTML.
 */

import type {
  AdminOverview,
  AuditEvent,
  CircuitState,
  CreateKeyPayload,
  CreateTenantPayload,
  KeyScope,
  TenantWithSpend,
  UpstreamStatus,
  UsageRecord,
  VirtualKey,
} from "./api.js";

export function clearEl(node: HTMLElement): void {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

export function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  opts?: {
    className?: string;
    text?: string;
    title?: string;
    attrs?: Record<string, string>;
  },
  children?: Array<Node | string | null | undefined>,
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  if (opts?.className) node.className = opts.className;
  if (opts?.text !== undefined) node.textContent = opts.text;
  if (opts?.title) node.title = opts.title;
  if (opts?.attrs) {
    for (const [k, v] of Object.entries(opts.attrs)) {
      node.setAttribute(k, v);
    }
  }
  if (children) {
    for (const child of children) {
      if (child === null || child === undefined) continue;
      if (typeof child === "string") {
        node.appendChild(document.createTextNode(child));
      } else {
        node.appendChild(child);
      }
    }
  }
  return node;
}

function fmtPct(ratio: number): string {
  return `${(ratio * 100).toFixed(1)}%`;
}

function fmtUsd(amount: number): string {
  if (amount > 0 && amount < 0.01) {
    return `$${amount.toFixed(6)}`;
  }
  return `$${amount.toFixed(2)}`;
}

function fmtInt(n: number): string {
  return n.toLocaleString("en-US");
}

function fmtTime(epochSeconds: number | null): string {
  if (!epochSeconds) return "—";
  return new Date(epochSeconds * 1000).toLocaleString();
}

function fmtUptime(seconds: number): string {
  const s = Math.floor(seconds);
  const hrs = Math.floor(s / 3600);
  const mins = Math.floor((s % 3600) / 60);
  const rem = s % 60;
  if (hrs > 0) return `${hrs}h ${mins}m ${rem}s`;
  if (mins > 0) return `${mins}m ${rem}s`;
  return `${rem}s`;
}

export function circuitPill(state: CircuitState, manualOverride = false): HTMLElement {
  const label = state.toUpperCase();
  let cls = "pill pill-green";
  if (state === "open") cls = "pill pill-red";
  else if (state === "half_open") cls = "pill pill-amber";
  return el("span", {
    className: cls,
    text: manualOverride ? `${label} (MANUAL)` : label,
  });
}

function severityPill(severity: string): HTMLElement {
  const sev = severity.toLowerCase();
  let cls = "pill pill-muted";
  if (sev === "high" || sev === "critical") cls = "pill pill-red";
  else if (sev === "medium" || sev === "warning") cls = "pill pill-amber";
  else if (sev === "low" || sev === "info") cls = "pill pill-green";
  return el("span", { className: cls, text: sev.toUpperCase() });
}

function buildBurnBar(spent: number, limit: number): HTMLElement {
  const ratio = limit > 0 ? Math.min(1, spent / limit) : 0;
  const pct = Math.round(ratio * 100);
  let fillClass = "burn-fill";
  if (ratio >= 0.9) fillClass += " danger";
  else if (ratio >= 0.7) fillClass += " warn";

  const fill = el("div", { className: fillClass });
  fill.style.width = `${pct}%`;

  return el("div", { className: "burn-wrap" }, [
    el("div", { className: "burn-meta" }, [
      el("span", { text: `${fmtUsd(spent)} / ${limit > 0 ? fmtUsd(limit) : "∞"}` }),
      el("span", { className: "muted", text: limit > 0 ? `${pct}%` : "—" }),
    ]),
    el("div", { className: "burn-track" }, [fill]),
  ]);
}

/* -------------------------------------------------------------------------- */
/* 1. Overview KPI View                                                       */
/* -------------------------------------------------------------------------- */

export function renderOverview(
  container: HTMLElement,
  data: AdminOverview,
  onClearCache: () => void,
): void {
  clearEl(container);
  const { metrics, cache, upstreams } = data;

  const kpis: Array<{ label: string; value: string; sub: string }> = [
    {
      label: "Total Requests",
      value: fmtInt(metrics.total_requests),
      sub: `Uptime ${fmtUptime(metrics.uptime_seconds)}`,
    },
    {
      label: "Error Rate",
      value: fmtPct(metrics.error_rate),
      sub: `${fmtInt(metrics.error_requests)} failed (>=400)`,
    },
    {
      label: "Avg Latency",
      value: `${metrics.avg_latency_ms.toFixed(1)} ms`,
      sub: `${fmtInt(metrics.active_requests)} active in-flight`,
    },
    {
      label: "Total Tokens",
      value: fmtInt(metrics.total_tokens),
      sub: `${fmtInt(metrics.guardrail_matches)} guardrail matches`,
    },
    {
      label: "Cumulative Cost",
      value: fmtUsd(metrics.total_cost_usd),
      sub: `${data.tenants_count} tenant(s) · ${data.keys_count} key(s)`,
    },
    {
      label: "Cache Hit Rate",
      value: fmtPct(cache.hit_rate),
      sub: `${fmtInt(cache.hits)} hits / ${fmtInt(cache.misses)} misses (${cache.size}/${cache.max_entries})`,
    },
  ];

  const kpiGrid = el(
    "div",
    { className: "kpi-grid" },
    kpis.map((k) =>
      el("div", { className: "kpi-card" }, [
        el("div", { className: "kpi-label", text: k.label }),
        el("div", { className: "kpi-value", text: k.value }),
        el("div", { className: "kpi-sub", text: k.sub }),
      ]),
    ),
  );

  const clearBtn = el("button", {
    className: "btn btn-secondary btn-sm",
    text: "Clear Response Cache",
    attrs: { type: "button" },
  });
  clearBtn.addEventListener("click", onClearCache);

  const summaryRows = upstreams.map((u) =>
    el("tr", undefined, [
      el("td", { className: "mono", text: u.name }),
      el("td", undefined, [el("span", { className: "pill pill-purple", text: u.provider })]),
      el("td", undefined, [circuitPill(u.health.state, u.health.manual_override)]),
      el("td", { className: "mono", text: `${u.health.ewma_latency_ms.toFixed(1)} ms` }),
      el("td", { className: "mono", text: fmtPct(u.health.error_rate) }),
      el("td", { className: "mono muted", text: u.models.join(", ") }),
    ]),
  );

  const upstreamCard = el("div", { className: "card" }, [
    el("div", { className: "card-header" }, [
      el("h2", { className: "card-title", text: "Upstream Fleet Snapshot" }),
      clearBtn,
    ]),
    upstreams.length === 0
      ? el("div", { className: "empty-state", text: "No upstreams configured." })
      : el("div", { className: "table-wrap" }, [
          el("table", { className: "data-table" }, [
            el("thead", undefined, [
              el("tr", undefined, [
                el("th", { text: "Upstream" }),
                el("th", { text: "Provider" }),
                el("th", { text: "Circuit State" }),
                el("th", { text: "EWMA Latency" }),
                el("th", { text: "Error Rate" }),
                el("th", { text: "Models" }),
              ]),
            ]),
            el("tbody", undefined, summaryRows),
          ]),
        ]),
  ]);

  container.appendChild(kpiGrid);
  container.appendChild(upstreamCard);
}

/* -------------------------------------------------------------------------- */
/* 2. Upstreams & Circuit Breakers View                                       */
/* -------------------------------------------------------------------------- */

export function renderUpstreams(
  container: HTMLElement,
  upstreams: UpstreamStatus[],
  handlers: {
    onTrip: (name: string) => void;
    onReset: (name: string) => void;
  },
): void {
  clearEl(container);

  const rows = upstreams.map((u) => {
    const tripBtn = el("button", {
      className: "btn btn-danger btn-sm",
      text: "Trip (Open)",
      attrs: { type: "button" },
    });
    tripBtn.disabled = u.health.state === "open" && u.health.manual_override;
    tripBtn.addEventListener("click", () => handlers.onTrip(u.name));

    const resetBtn = el("button", {
      className: "btn btn-success btn-sm",
      text: "Reset (Close)",
      attrs: { type: "button" },
    });
    resetBtn.disabled = u.health.state === "closed" && !u.health.manual_override;
    resetBtn.addEventListener("click", () => handlers.onReset(u.name));

    return el("tr", undefined, [
      el("td", undefined, [
        el("div", { className: "mono", text: u.name }),
        el("div", { className: "muted mono", text: u.base_url }),
      ]),
      el("td", undefined, [el("span", { className: "pill pill-purple", text: u.provider })]),
      el("td", { className: "mono", text: `P${u.priority} / W${u.weight}` }),
      el("td", undefined, [circuitPill(u.health.state, u.health.manual_override)]),
      el("td", { className: "mono", text: `${u.health.ewma_latency_ms.toFixed(2)} ms` }),
      el("td", {
        className: "mono",
        text: `${fmtPct(u.health.error_rate)} (${u.health.window_failures}/${u.health.window_requests})`,
      }),
      el("td", { className: "mono muted", text: u.models.join(", ") }),
      el("td", undefined, [el("div", { className: "actions-row" }, [tripBtn, resetBtn])]),
    ]);
  });

  const card = el("div", { className: "card" }, [
    el("div", { className: "card-header" }, [
      el("h2", { className: "card-title", text: "Upstreams & Three-State Circuit Breakers" }),
      el("span", {
        className: "muted",
        text: `${upstreams.length} configured provider endpoint(s)`,
      }),
    ]),
    upstreams.length === 0
      ? el("div", { className: "empty-state", text: "No upstreams configured in aegis.toml." })
      : el("div", { className: "table-wrap" }, [
          el("table", { className: "data-table" }, [
            el("thead", undefined, [
              el("tr", undefined, [
                el("th", { text: "Name & Endpoint" }),
                el("th", { text: "Provider" }),
                el("th", { text: "Priority / Weight" }),
                el("th", { text: "Circuit Breaker" }),
                el("th", { text: "EWMA Latency" }),
                el("th", { text: "Window Errors" }),
                el("th", { text: "Models" }),
                el("th", { text: "Actions" }),
              ]),
            ]),
            el("tbody", undefined, rows),
          ]),
        ]),
  ]);

  container.appendChild(card);
}

/* -------------------------------------------------------------------------- */
/* 3. Tenants & Virtual Keys View                                             */
/* -------------------------------------------------------------------------- */

export function renderTenantsAndKeys(
  container: HTMLElement,
  tenants: TenantWithSpend[],
  keys: VirtualKey[],
  handlers: {
    onCreateTenant: (payload: CreateTenantPayload) => Promise<void>;
    onCreateKey: (payload: CreateKeyPayload) => Promise<void>;
    onRevokeKey: (keyId: string) => Promise<void>;
  },
): void {
  clearEl(container);

  const tenantMap = new Map<string, string>();
  for (const t of tenants) {
    tenantMap.set(t.id, t.name);
  }

  // Tenants Table
  const tenantRows = tenants.map((t) =>
    el("tr", undefined, [
      el("td", undefined, [
        el("div", { text: t.name }),
        el("div", { className: "mono muted", text: t.id }),
      ]),
      el("td", { className: "mono", text: `${fmtInt(t.rpm_limit)} RPM / ${fmtInt(t.tpm_limit)} TPM` }),
      el("td", undefined, [buildBurnBar(t.daily_spend_usd, t.daily_budget_usd)]),
      el("td", undefined, [buildBurnBar(t.monthly_spend_usd, t.monthly_budget_usd)]),
      el("td", { className: "mono muted", text: t.allowed_models.join(", ") }),
      el("td", undefined, [
        el("span", {
          className: t.enabled ? "pill pill-green" : "pill pill-red",
          text: t.enabled ? "ACTIVE" : "DISABLED",
        }),
      ]),
    ]),
  );

  const tenantsCard = el("div", { className: "card" }, [
    el("div", { className: "card-header" }, [
      el("h2", { className: "card-title", text: "Multi-Tenant Governance & Budget Burn-Down" }),
      el("span", { className: "muted", text: `${tenants.length} tenant(s)` }),
    ]),
    tenants.length === 0
      ? el("div", { className: "empty-state", text: "No tenants yet. Create one below." })
      : el("div", { className: "table-wrap" }, [
          el("table", { className: "data-table" }, [
            el("thead", undefined, [
              el("tr", undefined, [
                el("th", { text: "Tenant" }),
                el("th", { text: "Rate Limits" }),
                el("th", { text: "Daily Budget" }),
                el("th", { text: "Monthly Budget" }),
                el("th", { text: "Allowed Models" }),
                el("th", { text: "Status" }),
              ]),
            ]),
            el("tbody", undefined, tenantRows),
          ]),
        ]),
  ]);

  // Create Tenant Form
  const tName = el("input", { className: "input", attrs: { type: "text", required: "true", placeholder: "e.g. platform-team" } });
  const tRpm = el("input", { className: "input", attrs: { type: "number", value: "60", min: "0" } });
  const tTpm = el("input", { className: "input", attrs: { type: "number", value: "120000", min: "0" } });
  const tDaily = el("input", { className: "input", attrs: { type: "number", value: "50", min: "0", step: "0.01" } });
  const tMonthly = el("input", { className: "input", attrs: { type: "number", value: "1000", min: "0", step: "0.01" } });
  const tModels = el("input", { className: "input", attrs: { type: "text", value: "*", placeholder: "*, gpt-4o, claude-sonnet-4" } });

  const createTenantBtn = el("button", {
    className: "btn btn-primary",
    text: "Create Tenant",
    attrs: { type: "submit" },
  });

  const createTenantForm = el("form", undefined, [
    el("div", { className: "form-grid" }, [
      el("div", { className: "field" }, [el("label", { text: "Tenant Name" }), tName]),
      el("div", { className: "field" }, [el("label", { text: "RPM Limit" }), tRpm]),
      el("div", { className: "field" }, [el("label", { text: "TPM Limit" }), tTpm]),
      el("div", { className: "field" }, [el("label", { text: "Daily Budget (USD)" }), tDaily]),
      el("div", { className: "field" }, [el("label", { text: "Monthly Budget (USD)" }), tMonthly]),
      el("div", { className: "field" }, [el("label", { text: "Allowed Models (CSV)" }), tModels]),
    ]),
    createTenantBtn,
  ]);

  createTenantForm.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const name = tName.value.trim();
    if (!name) return;
    const allowed = tModels.value
      .split(",")
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
    createTenantBtn.disabled = true;
    try {
      await handlers.onCreateTenant({
        name,
        rpm_limit: Number(tRpm.value) || 60,
        tpm_limit: Number(tTpm.value) || 120000,
        daily_budget_usd: Number(tDaily.value) || 50,
        monthly_budget_usd: Number(tMonthly.value) || 1000,
        allowed_models: allowed.length > 0 ? allowed : ["*"],
      });
    } finally {
      createTenantBtn.disabled = false;
    }
  });

  // Issue Virtual Key Form
  const kTenant = el("select", { className: "select" });
  if (tenants.length === 0) {
    kTenant.appendChild(el("option", { text: "Create a tenant first", attrs: { value: "" } }));
  } else {
    for (const t of tenants) {
      kTenant.appendChild(el("option", { text: `${t.name} (${t.id})`, attrs: { value: t.id } }));
    }
  }
  const kName = el("input", { className: "input", attrs: { type: "text", required: "true", placeholder: "e.g. prod-service" } });

  const scopeInference = el("input", { attrs: { type: "checkbox", checked: "true" } });
  const scopeReadonly = el("input", { attrs: { type: "checkbox" } });
  const scopeAdmin = el("input", { attrs: { type: "checkbox" } });

  const issueKeyBtn = el("button", {
    className: "btn btn-primary",
    text: "Issue Virtual Key",
    attrs: { type: "submit" },
  });
  issueKeyBtn.disabled = tenants.length === 0;

  const issueKeyForm = el("form", undefined, [
    el("div", { className: "form-grid" }, [
      el("div", { className: "field" }, [el("label", { text: "Tenant" }), kTenant]),
      el("div", { className: "field" }, [el("label", { text: "Key Name" }), kName]),
    ]),
    el("div", { className: "field" }, [
      el("label", { text: "RBAC Scopes" }),
      el("div", { className: "checkbox-row" }, [
        el("label", undefined, [scopeInference, "inference"]),
        el("label", undefined, [scopeReadonly, "readonly"]),
        el("label", undefined, [scopeAdmin, "admin"]),
      ]),
    ]),
    issueKeyBtn,
  ]);

  issueKeyForm.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    if (!kTenant.value || !kName.value.trim()) return;
    const scopes: KeyScope[] = [];
    if (scopeInference.checked) scopes.push("inference");
    if (scopeReadonly.checked) scopes.push("readonly");
    if (scopeAdmin.checked) scopes.push("admin");
    if (scopes.length === 0) scopes.push("inference");

    issueKeyBtn.disabled = true;
    try {
      await handlers.onCreateKey({
        tenant_id: kTenant.value,
        name: kName.value.trim(),
        scopes,
      });
    } finally {
      issueKeyBtn.disabled = false;
    }
  });

  const formsGrid = el("div", { className: "grid-2" }, [
    el("div", { className: "card" }, [
      el("div", { className: "card-header" }, [el("h2", { className: "card-title", text: "Create Tenant" })]),
      createTenantForm,
    ]),
    el("div", { className: "card" }, [
      el("div", { className: "card-header" }, [el("h2", { className: "card-title", text: "Issue Virtual API Key" })]),
      issueKeyForm,
    ]),
  ]);

  // Virtual Keys Table
  const keyRows = keys.map((k) => {
    const revokeBtn = el("button", {
      className: "btn btn-danger btn-sm",
      text: k.revoked ? "Revoked" : "Revoke",
      attrs: { type: "button" },
    });
    revokeBtn.disabled = k.revoked;
    revokeBtn.addEventListener("click", () => {
      void handlers.onRevokeKey(k.id);
    });

    return el("tr", undefined, [
      el("td", undefined, [
        el("div", { text: k.name }),
        el("div", { className: "mono muted", text: k.id }),
      ]),
      el("td", { text: tenantMap.get(k.tenant_id) ?? k.tenant_id }),
      el("td", { className: "mono", text: `${k.key_prefix}…` }),
      el(
        "td",
        undefined,
        k.scopes.map((s) => el("span", { className: "pill pill-purple", text: s })),
      ),
      el("td", undefined, [
        el("span", {
          className: k.revoked ? "pill pill-red" : "pill pill-green",
          text: k.revoked ? "REVOKED" : "ACTIVE",
        }),
      ]),
      el("td", { className: "mono muted", text: fmtTime(k.last_used_at) }),
      el("td", undefined, [revokeBtn]),
    ]);
  });

  const keysCard = el("div", { className: "card" }, [
    el("div", { className: "card-header" }, [
      el("h2", { className: "card-title", text: "Issued Virtual API Keys" }),
      el("span", { className: "muted", text: `${keys.length} key(s)` }),
    ]),
    keys.length === 0
      ? el("div", { className: "empty-state", text: "No virtual API keys issued yet." })
      : el("div", { className: "table-wrap" }, [
          el("table", { className: "data-table" }, [
            el("thead", undefined, [
              el("tr", undefined, [
                el("th", { text: "Key" }),
                el("th", { text: "Tenant" }),
                el("th", { text: "Prefix" }),
                el("th", { text: "Scopes" }),
                el("th", { text: "Status" }),
                el("th", { text: "Last Used" }),
                el("th", { text: "Actions" }),
              ]),
            ]),
            el("tbody", undefined, keyRows),
          ]),
        ]),
  ]);

  container.appendChild(tenantsCard);
  container.appendChild(formsGrid);
  container.appendChild(keysCard);
}

/* -------------------------------------------------------------------------- */
/* 4. Audit Log & Usage Ledger View                                           */
/* -------------------------------------------------------------------------- */

export function renderAuditAndUsage(
  container: HTMLElement,
  auditEvents: AuditEvent[],
  usageRecords: UsageRecord[],
): void {
  clearEl(container);

  const auditRows = auditEvents.map((ev) =>
    el("tr", undefined, [
      el("td", { className: "mono muted", text: fmtTime(ev.timestamp) }),
      el("td", undefined, [severityPill(ev.severity)]),
      el("td", { className: "mono", text: ev.event_type }),
      el("td", { className: "mono", text: ev.tenant_id }),
      el("td", { className: "mono muted", text: ev.trace_id.slice(0, 12) }),
      el("td", { className: "mono muted", text: JSON.stringify(ev.details) }),
    ]),
  );

  const auditCard = el("div", { className: "card" }, [
    el("div", { className: "card-header" }, [
      el("h2", { className: "card-title", text: "Guardrail & Security Audit Log" }),
      el("span", { className: "muted", text: `Showing latest ${auditEvents.length} event(s)` }),
    ]),
    auditEvents.length === 0
      ? el("div", { className: "empty-state", text: "No guardrail or governance audit events recorded." })
      : el("div", { className: "table-wrap" }, [
          el("table", { className: "data-table" }, [
            el("thead", undefined, [
              el("tr", undefined, [
                el("th", { text: "Timestamp" }),
                el("th", { text: "Severity" }),
                el("th", { text: "Event Type" }),
                el("th", { text: "Tenant" }),
                el("th", { text: "Trace" }),
                el("th", { text: "Details" }),
              ]),
            ]),
            el("tbody", undefined, auditRows),
          ]),
        ]),
  ]);

  const usageRows = usageRecords.map((r) => {
    const flags: HTMLElement[] = [];
    if (r.cached) flags.push(el("span", { className: "pill pill-green", text: "CACHE" }));
    if (r.streamed) flags.push(el("span", { className: "pill pill-purple", text: "SSE" }));
    if (!r.cached && !r.streamed) {
      flags.push(el("span", { className: "pill pill-muted", text: "SYNC" }));
    }

    const statusCls =
      r.status_code >= 500
        ? "pill pill-red"
        : r.status_code >= 400
          ? "pill pill-amber"
          : "pill pill-green";

    return el("tr", undefined, [
      el("td", { className: "mono muted", text: fmtTime(r.timestamp) }),
      el("td", { className: "mono", text: r.model }),
      el("td", { className: "mono", text: r.upstream }),
      el("td", undefined, [el("span", { className: statusCls, text: String(r.status_code) })]),
      el("td", undefined, flags),
      el("td", {
        className: "mono",
        text: `${fmtInt(r.prompt_tokens)} / ${fmtInt(r.completion_tokens)} (${fmtInt(r.total_tokens)})`,
      }),
      el("td", { className: "mono", text: fmtUsd(r.cost_usd) }),
      el("td", { className: "mono", text: `${r.latency_ms.toFixed(1)} ms` }),
    ]);
  });

  const usageCard = el("div", { className: "card" }, [
    el("div", { className: "card-header" }, [
      el("h2", { className: "card-title", text: "Recent Inference Usage Ledger" }),
      el("span", { className: "muted", text: `Showing latest ${usageRecords.length} record(s)` }),
    ]),
    usageRecords.length === 0
      ? el("div", { className: "empty-state", text: "No inference usage records logged yet." })
      : el("div", { className: "table-wrap" }, [
          el("table", { className: "data-table" }, [
            el("thead", undefined, [
              el("tr", undefined, [
                el("th", { text: "Timestamp" }),
                el("th", { text: "Model" }),
                el("th", { text: "Upstream" }),
                el("th", { text: "HTTP" }),
                el("th", { text: "Mode" }),
                el("th", { text: "Tokens (In/Out/Tot)" }),
                el("th", { text: "Cost" }),
                el("th", { text: "Latency" }),
              ]),
            ]),
            el("tbody", undefined, usageRows),
          ]),
        ]),
  ]);

  container.appendChild(auditCard);
  container.appendChild(usageCard);
}

/* -------------------------------------------------------------------------- */
/* 5. Live Inference Playground View                                          */
/* -------------------------------------------------------------------------- */

export function renderPlayground(
  container: HTMLElement,
  defaultModels: string[],
  onExecute: (
    params: {
      apiKey: string;
      model: string;
      systemPrompt: string;
      userMessage: string;
      temperature: number;
      stream: boolean;
    },
    ui: {
      setOutput: (text: string) => void;
      appendOutput: (delta: string) => void;
      setMeta: (status: number | null, elapsedMs: number | null, headers: Array<[string, string]>) => void;
    },
  ) => Promise<void>,
): void {
  clearEl(container);

  const apiKeyInput = el("input", {
    className: "input",
    attrs: {
      type: "password",
      placeholder: "Virtual API key (ag_...) — leave blank if require_auth=false",
      autocomplete: "off",
    },
  });

  const modelInput = el("input", {
    className: "input",
    attrs: {
      type: "text",
      list: "aegis-model-list",
      value: defaultModels[0] ?? "gpt-4o-mini",
      placeholder: "gpt-4o-mini",
    },
  });
  const modelList = el(
    "datalist",
    { attrs: { id: "aegis-model-list" } },
    defaultModels.map((m) => el("option", { attrs: { value: m } })),
  );

  const tempInput = el("input", {
    className: "input",
    attrs: { type: "number", value: "0.2", min: "0", max: "2", step: "0.1" },
  });

  const streamToggle = el("input", { attrs: { type: "checkbox", checked: "true" } });

  const systemInput = el("textarea", {
    className: "textarea",
    attrs: { rows: "2", placeholder: "Optional system prompt..." },
  });
  systemInput.value = "You are a concise enterprise assistant.";

  const userInput = el("textarea", {
    className: "textarea",
    attrs: { rows: "4", placeholder: "Enter prompt (try including an email or SSN to test guardrails)..." },
  });
  userInput.value = "Explain what an AI gateway circuit breaker does in two sentences.";

  const sendBtn = el("button", {
    className: "btn btn-primary",
    text: "Send Chat Completion",
    attrs: { type: "submit" },
  });

  const outputPre = el("pre", {
    className: "playground-output",
    text: "Response output will appear here...",
  });

  const statusBadge = el("span", { className: "pill pill-muted", text: "IDLE" });
  const headersWrap = el("div", { className: "headers-grid" }, [
    el("span", { className: "muted", text: "Send a request to inspect X-Aegis-* and X-RateLimit-* headers." }),
  ]);

  const setMeta = (
    status: number | null,
    elapsedMs: number | null,
    headers: Array<[string, string]>,
  ): void => {
    if (status === null) {
      statusBadge.className = "pill pill-amber";
      statusBadge.textContent = "STREAMING...";
    } else {
      statusBadge.className =
        status >= 500
          ? "pill pill-red"
          : status >= 400
            ? "pill pill-amber"
            : "pill pill-green";
      statusBadge.textContent =
        elapsedMs !== null ? `HTTP ${status} · ${elapsedMs.toFixed(0)} ms` : `HTTP ${status}`;
    }

    clearEl(headersWrap);
    if (headers.length === 0) {
      headersWrap.appendChild(el("span", { className: "muted", text: "No telemetry headers exposed." }));
      return;
    }
    for (const [k, v] of headers) {
      headersWrap.appendChild(el("div", { className: "headers-key", text: k }));
      headersWrap.appendChild(el("div", { className: "headers-val", text: v }));
    }
  };

  const form = el("form", undefined, [
    el("div", { className: "form-grid" }, [
      el("div", { className: "field" }, [el("label", { text: "Virtual API Key (Bearer)" }), apiKeyInput]),
      el("div", { className: "field" }, [el("label", { text: "Model" }), modelInput, modelList]),
      el("div", { className: "field" }, [el("label", { text: "Temperature" }), tempInput]),
      el("div", { className: "field" }, [
        el("label", { text: "Transport" }),
        el("div", { className: "checkbox-row" }, [el("label", undefined, [streamToggle, "Stream SSE"])]),
      ]),
    ]),
    el("div", { className: "field" }, [el("label", { text: "System Message" }), systemInput]),
    el("div", { className: "field", attrs: { style: "margin-top: 10px; margin-bottom: 14px;" } }, [
      el("label", { text: "User Prompt" }),
      userInput,
    ]),
    sendBtn,
  ]);

  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    if (!modelInput.value.trim() || !userInput.value.trim()) return;
    sendBtn.disabled = true;
    outputPre.textContent = "";
    setMeta(null, null, []);

    try {
      await onExecute(
        {
          apiKey: apiKeyInput.value,
          model: modelInput.value.trim(),
          systemPrompt: systemInput.value,
          userMessage: userInput.value,
          temperature: Number(tempInput.value) || 0,
          stream: streamToggle.checked,
        },
        {
          setOutput: (text: string) => {
            outputPre.textContent = text;
          },
          appendOutput: (delta: string) => {
            outputPre.textContent = (outputPre.textContent ?? "") + delta;
          },
          setMeta,
        },
      );
    } finally {
      sendBtn.disabled = false;
    }
  });

  const reqCard = el("div", { className: "card" }, [
    el("div", { className: "card-header" }, [
      el("h2", { className: "card-title", text: "Live Inference Playground (/v1/chat/completions)" }),
      statusBadge,
    ]),
    form,
  ]);

  const respGrid = el("div", { className: "grid-2" }, [
    el("div", { className: "card" }, [
      el("div", { className: "card-header" }, [el("h2", { className: "card-title", text: "Assistant Output" })]),
      outputPre,
    ]),
    el("div", { className: "card" }, [
      el("div", { className: "card-header" }, [
        el("h2", { className: "card-title", text: "Gateway Telemetry Headers" }),
      ]),
      headersWrap,
    ]),
  ]);

  container.appendChild(reqCard);
  container.appendChild(respGrid);
}
