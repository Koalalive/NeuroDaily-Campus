"""Markup for the profile-scoped search optimization workbench."""

from .ui_theme import workspace_css


def render_agent(*, campus: bool = False, assistant: bool = False) -> str:
    body = '<body data-campus="true">' if campus else '<body>'
    workbench = OPTIMIZATION_WORKBENCH
    if assistant:
        workbench = workbench.replace("/agent/builder", "/assistant")
    elif campus:
        workbench = workbench.replace('<a href="/agent/builder">新建配置</a>', '')
    return f"""<!doctype html>
<html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NeuroDaily · 检索配置优化工作台</title>
{workspace_css()}{OPTIMIZATION_HEAD}</head>{body}
<main class="wrap optimization-page">
{workbench}
</main></body></html>"""


OPTIMIZATION_HEAD = """<link rel="stylesheet" href="/static/optimization/workbench.css?v=7">
<script type="module" src="/static/optimization/workbench.js?v=19"></script>"""

OPTIMIZATION_WORKBENCH = """
<div id="optimization-workbench" data-workbench-version="5" data-no-i18n aria-labelledby="optimization-title">
  <header class="optimization-heading">
    <div>
      <h1 id="optimization-title" data-opt-text="title">检索配置优化工作台</h1>
      <p class="optimization-muted" id="optimization-profile"></p>
    </div>
    <a href="/settings">返回设置</a>
  </header>
  <div class="optimization-columns">
    <div class="optimization-work-column">
      <section class="optimization-card" aria-labelledby="optimization-versions-title">
        <h4 id="optimization-versions-title" data-opt-text="versions"></h4>
        <label for="optimization-version" data-opt-text="chooseVersion"></label>
        <div class="optimization-actions">
          <select id="optimization-version" disabled></select>
          <button id="optimization-version-restore" type="button" data-opt-text="restoreVersion" disabled></button>
          <button id="optimization-version-more" type="button" data-opt-text="moreVersions" hidden></button>
          <button id="optimization-version-retry" type="button" data-opt-text="retry" hidden></button>
        </div>
        <p id="optimization-version-status" class="optimization-muted" role="status"></p>
        <details id="optimization-version-preview" hidden>
          <summary data-opt-text="diff"></summary>
          <pre id="optimization-version-diff"></pre>
        </details>
      </section>
      <div class="optimization-chat-column">
        <div class="optimization-actions">
          <select id="optimization-conversations" hidden></select>
          <button id="optimization-new" type="button" data-opt-text="newChat" disabled></button>
          <a href="/agent/builder">新建配置</a>
        </div>
        <div id="optimization-chat" aria-labelledby="optimization-title"></div>
        <form id="optimization-form">
          <label for="optimization-text" data-opt-text="message"></label>
          <textarea id="optimization-text" rows="3" maxlength="4000" required disabled></textarea>
          <div class="optimization-actions">
            <button type="submit" id="optimization-send" data-opt-text="send" disabled></button>
            <details id="optimization-budget">
              <summary data-opt-text="trialOptions"></summary>
              <label><span data-opt-text="rounds"></span>
                <input id="optimization-rounds" type="number" min="1" max="6" value="4" required>
              </label>
              <label><span data-opt-text="maxSources"></span>
                <input id="optimization-max-sources" type="number" min="1" max="14" value="10" required>
              </label>
              <label><span data-opt-text="onlineRequestLimit"></span>
                <input id="optimization-online-requests" type="number" min="1" max="600" value="120" required>
              </label>
              <label><span data-opt-text="onlineTimeLimit"></span>
                <input id="optimization-online-seconds" type="number" min="1" max="900" value="120" required>
              </label>
              <label><span data-opt-text="modelOutputLimit"></span>
                <input id="optimization-model-max-tokens" type="number" min="1" step="1"
                       max="9007199254740991" aria-describedby="optimization-model-limit-hint">
              </label>
              <small id="optimization-model-limit-hint" data-opt-text="modelOutputLimitHint"></small>
            <label><input id="optimization-use-report-feedback" type="checkbox" checked>
              <span data-opt-text="useReportFeedback"></span>
            </label>
              <label><input id="optimization-tradeoffs" type="checkbox">
                <span data-opt-text="tradeoffs"></span>
              </label>
            </details>
          </div>
        </form>
        <section id="optimization-plan" class="optimization-card" aria-labelledby="optimization-plan-title" hidden>
          <h4 id="optimization-plan-title" data-opt-text="planTitle"></h4>
          <div id="optimization-plan-details"></div>
          <div class="optimization-actions">
            <button id="optimization-confirm-plan" type="button" data-opt-text="confirmPlan" disabled></button>
            <button id="optimization-edit-plan" type="button" data-opt-text="editPlan"></button>
          </div>
        </section>
      </div>
      <div class="optimization-progress">
        <p id="optimization-status" role="status" aria-live="polite" data-opt-text="loading"></p>
        <p id="optimization-budget-usage" class="optimization-muted" hidden></p>
        <p id="optimization-conclusion" class="optimization-muted" hidden></p>
        <p id="optimization-error" role="alert" hidden></p>
        <div id="optimization-controls" class="optimization-actions">
          <button id="optimization-retry" type="button" data-opt-text="retry" hidden></button>
          <button id="optimization-cancel" type="button" data-opt-text="cancel" hidden></button>
          <button id="optimization-resume" type="button" data-opt-text="resume" hidden></button>
          <button id="optimization-review-reassess" type="button" data-opt-text="reassess" hidden></button>
          <button id="optimization-reject" type="button" data-opt-text="reject" hidden></button>
          <button id="optimization-rollback" type="button" data-opt-text="rollback" hidden></button>
        </div>
      </div>
      <div id="optimization-review"></div>
    </div>
    <div class="optimization-evidence-column" aria-labelledby="optimization-evidence-title">
      <h4 id="optimization-evidence-title" data-opt-text="evidence"></h4>
      <div id="optimization-handoff" class="optimization-actions" hidden>
        <p id="optimization-handoff-text"></p>
        <button id="optimization-clear-handoff" type="button" data-opt-text="clearContext"></button>
      </div>
      <select id="optimization-history-runs" hidden></select>
      <p id="optimization-evidence-window" class="optimization-muted"></p>
      <div class="optimization-actions" id="optimization-categories" role="group"></div>
      <div id="optimization-label-gate" class="optimization-card" aria-labelledby="optimization-label-title" hidden>
        <h5 id="optimization-label-title" data-opt-text="awaiting_labels"></h5>
        <p id="optimization-label-count" role="status"></p>
        <p id="optimization-label-pending" class="optimization-muted" data-opt-text="labelPending" hidden></p>
        <div class="optimization-actions">
          <button id="optimization-view-needed" type="button" data-opt-text="viewNeeded"></button>
          <button id="optimization-reassess" type="button" data-opt-text="reassess" disabled></button>
        </div>
      </div>
      <div id="optimization-findings"></div>
    </div>
  </div>
</div>
"""
