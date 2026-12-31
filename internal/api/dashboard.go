// Self-contained HTML/JS live dashboard at GET / with queue stats, job attempt inspector, DAG workflow viewer, and Prometheus link.
package api

import "net/http"

const dashboardHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Durable Job Queue Dashboard</title>
<style>
body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 24px; background: #f8fafc; color: #0f172a; }
h1 { margin: 0 0 6px 0; font-size: 22px; }
h2 { margin: 22px 0 8px 0; font-size: 16px; }
.meta { color: #475569; font-size: 13px; margin-bottom: 16px; display: flex; gap: 14px; flex-wrap: wrap; align-items: center; }
.meta a { color: #2563eb; text-decoration: none; font-weight: 500; }
.grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(110px, 1fr)); gap: 10px; margin-bottom: 18px; }
.card { background: #ffffff; border: 1px solid #e2e8f0; border-radius: 8px; padding: 12px; }
.card .label { font-size: 11px; color: #64748b; text-transform: uppercase; }
.card .val { font-size: 22px; font-weight: 600; margin-top: 4px; }
.controls { display: flex; gap: 10px; align-items: center; margin-bottom: 10px; flex-wrap: wrap; }
select, button { padding: 5px 10px; border-radius: 6px; border: 1px solid #cbd5e1; background: #ffffff; cursor: pointer; font-size: 12px; }
button.replay { background: #2563eb; color: #ffffff; border-color: #2563eb; }
button.cancel { background: #dc2626; color: #ffffff; border-color: #dc2626; }
table { width: 100%; border-collapse: collapse; background: #ffffff; border: 1px solid #e2e8f0; font-size: 13px; margin-bottom: 14px; }
th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid #e2e8f0; }
th { background: #f1f5f9; font-weight: 600; }
.badge { padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; display: inline-block; }
.st-queued { background: #e0f2fe; color: #0369a1; }
.st-running, .st-leased { background: #fef3c7; color: #92400e; }
.st-succeeded { background: #dcfce7; color: #166534; }
.st-retrying { background: #ffedd5; color: #9a3412; }
.st-dlq, .st-failed, .st-expired { background: #fee2e2; color: #991b1b; }
.st-pending, .st-canceled { background: #e2e8f0; color: #334155; }
.mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }
.drawer { background: #ffffff; border: 1px solid #cbd5e1; border-radius: 8px; padding: 12px 14px; margin-bottom: 16px; display: none; }
.drawer-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; font-weight: 600; font-size: 13px; }
.edge-chip { display: inline-block; background: #f1f5f9; border: 1px solid #cbd5e1; border-radius: 6px; padding: 2px 8px; margin: 2px 4px 2px 0; font-size: 12px; }
</style>
</head>
<body>
<h1>Durable Job Queue and DAG Workflow Engine</h1>
<div class="meta">
  <span id="meta">Loading metrics...</span>
  <a href="/metrics" target="_blank">JSON Metrics</a>
  <a href="/metrics/prometheus" target="_blank">Prometheus Metrics</a>
</div>
<div class="grid" id="stats"></div>

<div class="controls">
  <label for="statusFilter">Filter jobs:</label>
  <select id="statusFilter">
    <option value="">All</option>
    <option value="queued">Queued</option>
    <option value="leased">Leased</option>
    <option value="running">Running</option>
    <option value="retrying">Retrying</option>
    <option value="succeeded">Succeeded</option>
    <option value="dlq">DLQ</option>
    <option value="pending">Pending</option>
    <option value="canceled">Canceled</option>
  </select>
  <button id="refreshBtn" type="button">Refresh Now</button>
  <label><input id="autoRefresh" type="checkbox" checked> Auto refresh (1.5s)</label>
</div>

<div class="drawer" id="inspector">
  <div class="drawer-head">
    <span id="inspectorTitle">Details</span>
    <button type="button" onclick="closeInspector()">Close</button>
  </div>
  <div id="inspectorBody"></div>
</div>

<h2>Recent Jobs</h2>
<table>
  <thead>
    <tr>
      <th>Job ID</th>
      <th>Type</th>
      <th>Step</th>
      <th>Status</th>
      <th>Priority</th>
      <th>Attempts</th>
      <th>Timeout</th>
      <th>Lease Owner</th>
      <th>Last Error</th>
      <th>Actions</th>
    </tr>
  </thead>
  <tbody id="jobsBody"></tbody>
</table>

<h2>DAG Workflows</h2>
<table>
  <thead>
    <tr>
      <th>Workflow ID</th>
      <th>Name</th>
      <th>Status</th>
      <th>Failure Policy</th>
      <th>Created</th>
      <th>Actions</th>
    </tr>
  </thead>
  <tbody id="workflowsBody"></tbody>
</table>

<script>
function esc(v) {
  return String(v || "").replace(/[&<>"']/g, function(ch) {
    return {"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"}[ch];
  });
}

function closeInspector() {
  document.getElementById("inspector").style.display = "none";
}

async function replayJob(id) {
  await fetch("/jobs/" + encodeURIComponent(id) + "/replay", { method: "POST" });
  await refreshAll();
}

async function cancelWorkflow(id) {
  await fetch("/workflows/" + encodeURIComponent(id) + "/cancel", { method: "POST" });
  await refreshAll();
}

async function inspectAttempts(jobID) {
  const res = await fetch("/jobs/" + encodeURIComponent(jobID) + "/attempts");
  const drawer = document.getElementById("inspector");
  document.getElementById("inspectorTitle").textContent = "Attempt History for Job " + jobID;
  drawer.style.display = "block";
  if (!res.ok) {
    document.getElementById("inspectorBody").textContent = "Failed to load attempts.";
    return;
  }
  const attempts = await res.json();
  if (!attempts || attempts.length == 0) {
    document.getElementById("inspectorBody").textContent = "No attempts recorded yet.";
    return;
  }
  const rows = attempts.map(function(a) {
    return "<tr>" +
      "<td>" + esc(a.attempt) + "</td>" +
      '<td class="mono">' + esc(a.worker_id) + "</td>" +
      '<td><span class="badge st-' + esc(a.status) + '">' + esc(a.status) + "</span></td>" +
      '<td class="mono">' + esc(a.claimed_at || "") + "</td>" +
      '<td class="mono">' + esc(a.finished_at || "") + "</td>" +
      "<td>" + esc(a.error || "") + "</td>" +
      "</tr>";
  }).join("");
  document.getElementById("inspectorBody").innerHTML =
    "<table><thead><tr><th>#</th><th>Worker</th><th>Status</th><th>Claimed</th><th>Finished</th><th>Error</th></tr></thead><tbody>" + rows + "</tbody></table>";
}

async function inspectWorkflow(wfID) {
  const res = await fetch("/workflows/" + encodeURIComponent(wfID));
  const drawer = document.getElementById("inspector");
  document.getElementById("inspectorTitle").textContent = "Workflow DAG " + wfID;
  drawer.style.display = "block";
  if (!res.ok) {
    document.getElementById("inspectorBody").textContent = "Failed to load workflow.";
    return;
  }
  const d = await res.json();
  const edgesHTML = (d.edges && d.edges.length > 0)
    ? d.edges.map(function(e) { return '<span class="edge-chip mono">' + esc(e.parent_key) + " -&gt; " + esc(e.child_key) + "</span>"; }).join("")
    : "<span>No edges (independent steps)</span>";
  const rows = (d.jobs || []).map(function(j) {
    return "<tr>" +
      '<td class="mono">' + esc(j.step_key) + "</td>" +
      "<td>" + esc(j.type) + "</td>" +
      '<td><span class="badge st-' + esc(j.status) + '">' + esc(j.status) + "</span></td>" +
      "<td>" + esc(j.attempt) + "/" + esc(j.max_attempts) + "</td>" +
      "<td>" + esc(j.last_error || "") + "</td>" +
      "</tr>";
  }).join("");
  document.getElementById("inspectorBody").innerHTML =
    '<div style="margin-bottom:8px;"><strong>Dependencies:</strong> ' + edgesHTML + "</div>" +
    "<table><thead><tr><th>Step</th><th>Type</th><th>Status</th><th>Attempts</th><th>Last Error</th></tr></thead><tbody>" + rows + "</tbody></table>";
}

async function refreshAll() {
  try {
    const mRes = await fetch("/metrics");
    if (mRes.ok) {
      const m = await mRes.json();
      const s = m.stats || {};
      document.getElementById("meta").textContent =
        "Claims: " + (m.claims_total || 0) +
        " | Reclaimed leases: " + (m.reclaimed_leases || 0) +
        " | Uptime: " + Number(m.uptime_seconds || 0).toFixed(1) + "s";
      const items = [
        ["Queued", s.queued || 0],
        ["Leased", s.leased || 0],
        ["Running", s.running || 0],
        ["Retrying", s.retrying || 0],
        ["Succeeded", s.succeeded || 0],
        ["DLQ", s.dlq || 0],
        ["Pending", s.pending || 0],
        ["Canceled", s.canceled || 0],
        ["Total", s.total || 0]
      ];
      document.getElementById("stats").innerHTML = items.map(function(pair) {
        return '<div class="card"><div class="label">' + esc(pair[0]) + '</div><div class="val">' + esc(pair[1]) + '</div></div>';
      }).join("");
    }

    const st = document.getElementById("statusFilter").value;
    const url = st ? ("/jobs?limit=50&status=" + encodeURIComponent(st)) : "/jobs?limit=50";
    const jRes = await fetch(url);
    if (jRes.ok) {
      const jobs = await jRes.json();
      const body = document.getElementById("jobsBody");
      if (!jobs || jobs.length == 0) {
        body.innerHTML = '<tr><td colspan="10">No jobs found.</td></tr>';
      } else {
        body.innerHTML = jobs.map(function(j) {
          const replayBtn = j.status == "dlq"
            ? ' <button class="replay" type="button" onclick="replayJob(\'' + esc(j.id) + '\')">Replay</button>'
            : "";
          const attemptsBtn = '<button type="button" onclick="inspectAttempts(\'' + esc(j.id) + '\')">Attempts</button>';
          const timeoutTxt = j.timeout_seconds ? (esc(j.timeout_seconds) + "s") : "-";
          return "<tr>" +
            '<td class="mono" title="' + esc(j.id) + '">' + esc(String(j.id).slice(0, 10)) + "</td>" +
            "<td>" + esc(j.type) + "</td>" +
            "<td>" + esc(j.step_key || "") + "</td>" +
            '<td><span class="badge st-' + esc(j.status) + '">' + esc(j.status) + "</span></td>" +
            "<td>" + esc(j.priority) + "</td>" +
            "<td>" + esc(j.attempt) + "/" + esc(j.max_attempts) + "</td>" +
            "<td>" + timeoutTxt + "</td>" +
            '<td class="mono">' + esc(j.lease_owner || "") + "</td>" +
            "<td>" + esc(j.last_error || "") + "</td>" +
            "<td>" + attemptsBtn + replayBtn + "</td>" +
            "</tr>";
        }).join("");
      }
    }

    const wRes = await fetch("/workflows?limit=30");
    if (wRes.ok) {
      const wfs = await wRes.json();
      const wBody = document.getElementById("workflowsBody");
      if (!wfs || wfs.length == 0) {
        wBody.innerHTML = '<tr><td colspan="6">No workflows submitted yet.</td></tr>';
      } else {
        wBody.innerHTML = wfs.map(function(wf) {
          const inspectBtn = '<button type="button" onclick="inspectWorkflow(\'' + esc(wf.id) + '\')">Inspect DAG</button>';
          const cancelBtn = wf.status == "running"
            ? ' <button class="cancel" type="button" onclick="cancelWorkflow(\'' + esc(wf.id) + '\')">Cancel</button>'
            : "";
          return "<tr>" +
            '<td class="mono" title="' + esc(wf.id) + '">' + esc(String(wf.id).slice(0, 10)) + "</td>" +
            "<td>" + esc(wf.name) + "</td>" +
            '<td><span class="badge st-' + esc(wf.status) + '">' + esc(wf.status) + "</span></td>" +
            '<td class="mono">' + esc(wf.failure_policy) + "</td>" +
            '<td class="mono">' + esc(wf.created_at || "") + "</td>" +
            "<td>" + inspectBtn + cancelBtn + "</td>" +
            "</tr>";
        }).join("");
      }
    }
  } catch (err) {
    document.getElementById("meta").textContent = "Error loading status: " + err;
  }
}

document.getElementById("refreshBtn").addEventListener("click", refreshAll);
document.getElementById("statusFilter").addEventListener("change", refreshAll);
setInterval(function() {
  if (document.getElementById("autoRefresh").checked) {
    refreshAll();
  }
}, 1500);
refreshAll();
</script>
</body>
</html>`

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(dashboardHTML))
}
