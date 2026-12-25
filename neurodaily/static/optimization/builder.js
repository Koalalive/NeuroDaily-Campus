const api = '/api/optimization/builder';
const root = document.getElementById('builder');
if (root) setup();

function setup() {
  const chat = document.getElementById('builder-chat');
  const form = document.getElementById('builder-form');
  const text = document.getElementById('builder-text');
  const send = document.getElementById('builder-send');
  const build = document.getElementById('builder-build');
  const specEl = document.getElementById('builder-spec');
  const statusEl = document.getElementById('builder-status');
  const draftEl = document.getElementById('builder-draft');
  const nameEl = document.getElementById('builder-name');
  const activateEl = document.getElementById('builder-activate');
  const saveEl = document.getElementById('builder-save');
  let conversationId = '';
  let pendingDisambiguation = false;
  let ready = false;
  let busy = false;
  let previousSuggestion = '';

  function setBusy(value) {
    busy = value;
    send.disabled = busy;
    build.disabled = busy || !ready;
    saveEl.disabled = busy || draftEl.hidden;
  }

  const post = async (path, body) => {
    const r = await fetch(api + path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body || {}),
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || data.error || ('HTTP ' + r.status));
    return data;
  };

  function bubble(role, content) {
    const div = document.createElement('div');
    div.className = 'builder-msg ' + role;
    div.textContent = content;
    chat.appendChild(div);
    chat.scrollTop = chat.scrollHeight;
    return div;
  }

  function renderMessages(messages) {
    chat.replaceChildren(...messages.map(m => {
      const div = document.createElement('div');
      div.className = 'builder-msg ' + (m.role === 'user' ? 'user' : 'assistant');
      div.textContent = m.content;
      return div;
    }));
    chat.scrollTop = chat.scrollHeight;
  }

  function renderSpec(spec) {
    const parts = [];
    if (spec.scholars?.length) parts.push('学者：' + spec.scholars.join('、'));
    if (spec.fields?.length) parts.push('领域：' + spec.fields.join('、'));
    if (spec.exclude?.length) parts.push('排除：' + spec.exclude.join('、'));
    if (spec.orcids?.length) parts.push('ORCID：' + spec.orcids.join('、'));
    if (spec.affiliations?.length) parts.push('机构：' + spec.affiliations.join('、'));
    if (spec.journals?.length) parts.push('期刊：' + spec.journals.join('、'));
    if (spec.exclude_journals?.length) parts.push('排除期刊：' + spec.exclude_journals.join('、'));
    specEl.textContent = parts.join(' · ') || '尚未记录任何信息';
  }

  function renderState(state) {
    conversationId = state.conversation_id || conversationId;
    renderMessages(state.messages || []);
    renderSpec(state.spec || {});
    ready = Boolean(state.ready);
  }

  async function streamReply(value) {
    const res = await fetch(api + '/messages/stream', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ conversation_id: conversationId, text: value }),
    });
    if (!res.ok || !res.body) throw new Error('回复未完成，请稍后重试');
    bubble('user', value);
    const assistant = bubble('assistant', '');
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    while (true) {
      const { value: chunk, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(chunk, { stream: true });
      let idx;
      while ((idx = buffer.indexOf('\n\n')) >= 0) {
        const frame = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 2);
        let event = 'message';
        let data = '';
        for (const line of frame.split('\n')) {
          if (line.startsWith('event:')) event = line.slice(6).trim();
          else if (line.startsWith('data:')) data += line.slice(5).trim();
        }
        if (!data) continue;
        let payload;
        try { payload = JSON.parse(data); } catch { continue; }
        if (event === 'delta') {
          assistant.textContent += payload.text || '';
          chat.scrollTop = chat.scrollHeight;
        } else if (event === 'done') {
          return payload;
        } else if (event === 'error') {
          throw new Error(payload.detail || '未能完成回复，请重试');
        }
      }
    }
    throw new Error('回复中断，请确认后重试');
  }

  form.addEventListener('submit', async (e) => {
    e.preventDefault();
    const value = text.value.trim();
    if (busy || !value) return;
    statusEl.textContent = '回复中…';
    draftEl.hidden = true;
    ready = false;
    setBusy(true);
    let retryBuild = false;
    try {
      if (!conversationId) {
        const started = await post('/conversations');
        conversationId = started.conversation_id;
      }
      // A lost response does not prove the server rejected the message. Never
      // repeat a model call automatically through the non-streaming endpoint.
      const state = await streamReply(value);
      renderState(state);
      if (text.value.trim() === value) text.value = '';
      statusEl.textContent = '';
      retryBuild = pendingDisambiguation && (state.spec?.orcids?.length || state.spec?.affiliations?.length);
    } catch (err) {
      statusEl.textContent = '失败：' + err.message;
    } finally {
      setBusy(false);
    }
    if (retryBuild) {
      pendingDisambiguation = false;
      build.click();
    }
  });

  build.addEventListener('click', async () => {
    if (busy || !ready) return;
    draftEl.hidden = true;
    setBusy(true);
    statusEl.textContent = '生成并校验配置中…';
    try {
      const result = await post('/build', { conversation_id: conversationId });
      if (result.needs_disambiguation) {
        const d = result.needs_disambiguation;
        const picks = (d.candidates || []).map(c => {
          const bits = [c.name || '?'];
          if (c.affiliation) bits.push('机构 ' + c.affiliation);
          if (c.orcid) bits.push('ORCID ' + c.orcid);
          if (c.works) bits.push(c.works + ' 篇');
          return bits.join('，');
        });
        bubble('assistant', d.message + (picks.length ? '\n候选：' + picks.join('；') : ''));
        pendingDisambiguation = true;
        statusEl.textContent = '需要确认学者身份（补充 ORCID/机构后会自动重试）';
        return;
      }
      const profile = result.profile;
      if (!profile?.config) throw new Error('没有收到有效配置，请重新生成');
      pendingDisambiguation = false;
      draftEl.hidden = false;
      draftEl.textContent = JSON.stringify(profile, null, 2);
      const suggested = (profile.config && profile.config.profile) || '';
      if (!nameEl.value || nameEl.value === previousSuggestion) nameEl.value = suggested;
      previousSuggestion = suggested;
      statusEl.textContent = '已生成并通过校验';
    } catch (err) {
      statusEl.textContent = '生成失败：' + err.message;
    } finally {
      setBusy(false);
    }
  });

  saveEl.addEventListener('click', async () => {
    if (busy || draftEl.hidden) return;
    const name = nameEl.value.trim();
    if (!name) { statusEl.textContent = '请填写新配置名'; return; }
    statusEl.textContent = '保存中…';
    setBusy(true);
    try {
      const result = await post('/save', {
        conversation_id: conversationId,
        name,
        activate: activateEl.checked,
      });
      statusEl.textContent = `已保存：${result.path}` + (result.activated ? '（已设为当前配置）' : '');
    } catch (err) {
      statusEl.textContent = '保存失败：' + err.message;
    } finally {
      setBusy(false);
    }
  });
}
