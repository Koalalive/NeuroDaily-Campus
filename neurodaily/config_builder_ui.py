"""Markup for the conversational new-config builder page."""
from __future__ import annotations

from .ui_theme import workspace_css


def render_builder() -> str:
    return f"""<!doctype html>
<html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NeuroDaily · 新建检索配置</title>
{workspace_css()}
<style>
.builder-page .builder-chat{{display:flex;flex-direction:column;gap:8px;margin:12px 0;max-height:420px;overflow:auto}}
.builder-msg{{padding:8px 12px;border-radius:10px;max-width:80%;white-space:pre-wrap;word-break:break-word}}
.builder-msg.user{{align-self:flex-end;background:#243149}}
.builder-msg.assistant{{align-self:flex-start;background:#1c2029}}
#builder-text{{width:100%;padding:8px 10px;border-radius:8px}}
.builder-actions{{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-top:10px}}
.builder-actions button{{padding:8px 14px;border-radius:8px;cursor:pointer}}
#builder-name{{padding:7px 10px;border-radius:8px;max-width:240px}}
#builder-draft{{background:#0b0d12;border:1px solid #2a2f3a;border-radius:10px;padding:12px;max-height:420px;overflow:auto;white-space:pre-wrap;font:12px/1.5 ui-monospace,Menlo,monospace}}
.muted{{color:#9aa3b2;font-size:13px}}
</style>
</head>
<body><main class="wrap builder-page">
<p><a href="/agent">返回检索配置优化工作台</a></p>
<h3>新建检索配置</h3>
<p class="muted">用对话描述你关注的学者和领域，我会一步步帮你生成并校验配置。默认只新建一个 profile 文件，不改变当前生效配置。</p>
<div id="builder" data-builder-version="1">
  <div id="builder-chat" class="builder-chat"></div>
  <form id="builder-form">
    <textarea id="builder-text" rows="3" maxlength="4000"
      placeholder="例如：学者 Jane Doe（可选 ORCID/机构），领域 脑机接口；嫌多可说“删掉 X”，想加可说“加上 Y”"></textarea>
    <div class="builder-actions">
      <button type="submit" id="builder-send">发送</button>
      <button type="button" id="builder-build" disabled>生成配置</button>
    </div>
  </form>
  <p id="builder-spec" class="muted"></p>
  <p id="builder-status" role="status" class="muted"></p>
  <pre id="builder-draft" hidden></pre>
  <div class="builder-actions">
    <input id="builder-name" maxlength="60" placeholder="新配置名称">
    <label class="muted"><input type="checkbox" id="builder-activate"> 设为当前配置</label>
    <button type="button" id="builder-save" disabled>保存为新配置</button>
  </div>
</div>
</main>
<script type="module" src="/static/optimization/builder.js?v=7"></script>
</body></html>"""
