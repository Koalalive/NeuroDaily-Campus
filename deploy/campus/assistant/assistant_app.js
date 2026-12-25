let sid = null;
let draft = null;
let review = null;
let turn = null;
let generation = null;
let retryUntil = 0;
const $ = id => document.getElementById(id);

const META_LINE = /(文件路径|已落盘|落盘|已写入|保存到|写入到|\/var\/lib\/|大小\s*[:：]|还是你直接复制|需要我据此|你：落盘|文件名)/;
function cleanText(text) {
  return text.split('\n').filter(line => !META_LINE.test(line)).join('\n');
}

function bubble(role, text) {
  const row = document.createElement('div');
  row.className = 'msg ' + role;
  const content = document.createElement('div');
  content.className = 'txt';
  content.textContent = text || '';
  row.append(content);
  $('log').append(row);
  $('log').scrollTop = $('log').scrollHeight;
  return content;
}

function progress(text, busy = false) {
  $('st').textContent = text || '';
  $('st').classList.toggle('done', !busy);
  $('bar').hidden = !busy;
}

async function requireSuccess(response) {
  if (response.ok) return response;
  const data = await response.json().catch(() => ({}));
  const detail = data.error || data.detail;
  const error = new Error(typeof detail === 'string' ? detail : 'HTTP ' + response.status);
  error.status = response.status;
  error.retryAfter = Number(response.headers.get('Retry-After')) || 0;
  throw error;
}

async function json(url, options) {
  const response = await requireSuccess(await fetch(url, options));
  return response.json();
}

function request(body, headers = {}) {
  return {
    method: 'POST',
    headers: {'Content-Type': 'application/json', ...headers},
    body: JSON.stringify(body),
  };
}

async function refresh() {
  draft = null;
  try {
    const result = await json('/assistant/api/draft');
    draft = result.draft;
    $('draft').textContent = draft?.name || '暂无可用草案';
    showReview(generation ? null : result.proposal, 'proposal');
  } catch (error) {
    $('draft').textContent = '草案加载失败';
    progress('草案加载失败：' + error.message);
  }
  for (const id of ['imp', 'exp', 'check-topic', 'check-scholar']) $(id).disabled = !draft;
}

function showSession(session) {
  sid = session?.id || null;
  $('mode').textContent = session?.slug ? '会话 ' + session.slug : sid ? '检索会话' : '新会话';
}

function chatControls(loading = false) {
  const busy = loading || Boolean(turn || generation);
  $('t').disabled = busy;
  $('generate-json').disabled = busy;
  $('s').disabled = busy || Date.now() < retryUntil;
  $('end').disabled = busy;
  $('cancel-turn').hidden = !turn && !generation;
  $('cancel-turn').disabled = Boolean(generation && !generation.started);
}

async function restoreSession() {
  $('mode').textContent = '正在读取会话…';
  chatControls(true);
  try {
    const {session, messages, generation: active} = await json('/assistant/api/session/current');
    showSession(session);
    for (const message of messages) {
      if (message.role === 'user') bubble('u', '你：' + message.text);
      if (message.role === 'assistant') {
        const text = cleanText(message.text);
        if (text.trim()) bubble('a', text);
      }
    }
    if (active?.state === 'running') followGeneration(active, true);
    else if (active) showGenerationEnd(active);
  } catch (error) {
    $('mode').textContent = '会话状态未知';
    progress('读取会话失败：' + error.message);
  } finally {
    chatControls();
  }
}

async function ensureSid() {
  if (sid) return sid;
  progress('正在创建会话…', true);
  showSession(await json('/assistant/api/session', {method: 'POST'}));
  return sid;
}

async function readReply(response, update) {
  await requireSuccess(response);
  if (!response.body) throw new Error('助手未返回消息流。');
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let text = '';
  try {
    while (true) {
      const {value, done} = await reader.read();
      if (done) throw new Error('连接在回复完成前中断，请重试。');
      buffer += decoder.decode(value, {stream: true});
      let end;
      while ((end = buffer.indexOf('\n\n')) >= 0) {
        const event = buffer.slice(0, end).split('\n').find(line => line.startsWith('data:'));
        buffer = buffer.slice(end + 2);
        if (!event) continue;
        const payload = JSON.parse(event.slice(5).trim());
        if (payload.error) {
          const error = new Error(payload.error);
          error.retryAfter = Number(payload.retry_after) || 0;
          throw error;
        }
        if (payload.sid && payload.sid !== sid) showSession({id: payload.sid});
        if (typeof payload.reply === 'string') {
          text = payload.reply;
          update(text);
        } else if (payload.delta) {
          text += payload.delta;
          update(text);
        } else if (payload.status === 'waiting') {
          progress('正在等待模型回复…', true);
        } else if (payload.status === 'queued') {
          progress('模型排队中 · 当前第 ' + payload.position + ' 位', true);
        } else if (payload.status === 'repairing') {
          const queue = payload.position ? ' · 模型排队第 ' + payload.position + ' 位' : '';
          progress('正在修正并复查配置 · 第 ' + payload.round + ' 轮' + queue, true);
        }
        if (payload.done) {
          if (!text.trim()) throw new Error('助手返回了空回复，请重试。');
          return payload.proposal_pending;
        }
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
}

$('t').addEventListener('keydown', event => {
  if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    $('generate-json').click();
  }
});

$('s').onclick = async () => {
  if (turn || generation || Date.now() < retryUntil) return;
  const text = $('t').value.trim();
  if (!text) return;
  $('t').value = '';
  bubble('u', '你：' + text);
  const output = bubble('a', '');
  const update = reply => {
    output.textContent = cleanText(reply);
    $('log').scrollTop = $('log').scrollHeight;
  };
  turn = new AbortController();
  chatControls();
  progress('正在准备检索会话…', true);
  try {
    await ensureSid();
    const response = await fetch('/assistant/api/session/' + encodeURIComponent(sid) + '/stream',
      {...request({text}), signal: turn.signal});
    if (response.status === 404) showSession(null);
    const pending = await readReply(response, update);
    progress(pending ? '建议已准备好，请审阅差异' : '完成');
    await refresh();
  } catch (error) {
    const cancelled = turn.signal.aborted;
    const delay = cancelled ? 0 : Math.min(3600, error.retryAfter || 0);
    if (delay) {
      retryUntil = Date.now() + delay * 1000;
      setTimeout(() => chatControls(), delay * 1000);
    }
    const message = cancelled ? '已取消本轮请求' : '回复失败：' + error.message + (delay ? ' · ' + delay + ' 秒后可重试' : '');
    output.textContent += (output.textContent ? '\n' : '') + message;
    $('t').value = text;
    progress(message);
  } finally {
    turn = null;
    chatControls();
  }
};

async function followGeneration(job, started = false) {
  generation = {...job, started};
  const id = job.id;
  bubble('u', '你：' + job.text);
  chatControls();
  showReview(null);
  progress(started ? '正在恢复 JSON 生成进度…' : '正在准备生成 JSON…', true);
  while (generation?.id === id) {
    let delay = 2;
    try {
      const state = generation.started
        ? await json('/assistant/api/generation', {cache: 'no-store'})
        : await json('/assistant/api/generation', request({id, text: job.text}));
      if (state?.id !== id) {
        progress('生成会话已结束，请刷新页面查看当前状态。');
        break;
      }
      generation.started = true;
      chatControls();
      if (state.state === 'ready') {
        generation = null;
        bubble('a', state.reply);
        progress('JSON 已通过核查，可以下载。');
        await refresh();
        break;
      }
      if (state.state === 'cancelled' || state.state === 'failed') {
        generation = null;
        await refresh();
        showGenerationEnd(state);
        break;
      }
      const round = state.round ? ' · 自动修正第 ' + state.round + ' 轮' : '';
      const wait = state.retry_after ? ' · ' + state.retry_after + ' 秒后继续' : '';
      progress('正在生成并核查 JSON' + round + wait, true);
    } catch (error) {
      if (error.status && error.status < 500 && error.status !== 429) {
        progress('无法继续生成：' + error.message);
        $('t').value = job.text;
        break;
      }
      delay = error.retryAfter || delay;
      progress(error.status === 429 ? '助手正在排队，等待开始生成…' : '连接暂时中断，正在恢复任务…', true);
    }
    await new Promise(resolve => setTimeout(resolve, delay * 1000));
  }
  generation = null;
  chatControls();
}

function showGenerationEnd(state) {
  progress(state.state === 'cancelled' ? '已取消 JSON 生成。' : state.error || '本轮生成未完成。');
  if (!$('t').value) $('t').value = state.text;
}

$('generate-json').onclick = () => {
  if (turn || generation) return;
  const text = $('t').value.trim();
  if (!text) return;
  $('t').value = '';
  followGeneration({id: crypto.randomUUID(), text});
};

$('cancel-turn').onclick = async () => {
  if (turn) return turn.abort();
  if (!generation?.started) return;
  $('cancel-turn').disabled = true;
  try {
    await json('/assistant/api/generation/cancel', {method: 'POST', headers: {'If-Match': '"' + generation.id + '"'}});
  } catch (error) {
    progress('取消失败：' + error.message);
    chatControls();
  }
};

async function downloadProfile(path, revision) {
  try {
    const response = await requireSuccess(await fetch(path, {headers: {'If-Match': '"' + revision + '"'}}));
    const name = response.headers.get('Content-Disposition')?.match(/filename\*=UTF-8''([^;]+)/i);
    const url = URL.createObjectURL(await response.blob());
    const link = document.createElement('a');
    link.href = url;
    link.download = name ? decodeURIComponent(name[1]) : 'neurodaily.config.json';
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 30000);
    progress('已开始下载配置');
  } catch (error) {
    progress('导出失败：' + error.message);
  }
}

$('exp').onclick = () => draft && downloadProfile('/assistant/api/export', draft.revision);
$('review-download').onclick = () => {
  if (review?.mode === 'proposal') downloadProfile('/assistant/api/draft/proposal/export', review.data.id);
};

$('imp').onclick = async () => {
  if (!draft) return;
  if (window.parent !== window && window.parent.ndCanApplyAssistantPreset?.() === false) {
    progress('设置页有未保存的修改，请先保存或放弃这些修改。');
    return;
  }
  $('imp').disabled = true;
  progress('正在计算正式配置差异并准备对照试跑…', true);
  try {
    const proposal = await json('/assistant/api/apply-review', request({revision: draft.revision}));
    showReview(proposal, 'apply');
    progress('请核对正式配置的改动');
  } catch (error) {
    progress('审阅失败：' + error.message);
  } finally {
    $('imp').disabled = !draft;
  }
};

function addText(root, tag, text) {
  const node = document.createElement(tag);
  node.textContent = text;
  root.append(node);
  return node;
}

function showReview(data, mode) {
  review = data ? {data, mode} : null;
  const panel = $('review'), content = $('review-content');
  panel.hidden = !data;
  $('review-download').hidden = !data || mode !== 'proposal';
  content.replaceChildren();
  if (!data) return;
  $('review-title').textContent = mode === 'proposal' ? '审阅草案建议' : '审阅正式配置';
  $('review-confirm').textContent = mode === 'proposal' ? '确认保存草案' : '确认应用为预设';
  $('review-dismiss').textContent = mode === 'proposal' ? '丢弃建议' : '返回草案';
  for (const [key, title] of [['journals', '期刊'], ['news', '新闻来源']]) {
    const entries = data.coverage?.[key];
    if (!entries?.length) continue;
    const section = addText(content, 'details', '');
    addText(section, 'summary', title + ' · ' + entries.length + ' 项');
    section.open = true;
    addText(section, 'p', entries.join(' · '));
  }
  const ack = new Set(data.required);
  function checkbox(id, caption) {
    const label = addText(content, 'label', caption);
    const control = document.createElement('input');
    control.type = 'checkbox';
    control.value = id;
    label.prepend(control);
  }
  for (const change of data.changes) {
    const row = addText(content, 'details', '');
    addText(row, 'summary', change.label + (change.warning ? ' · ' + change.warning : ''));
    addText(row, 'p', '当前');
    addText(row, 'pre', JSON.stringify(change.before, null, 2) ?? '无');
    addText(row, 'p', '建议');
    addText(row, 'pre', JSON.stringify(change.after, null, 2) ?? '无');
    if (ack.has(change.id)) checkbox(change.id, '已核对' + change.label);
  }
  if (!data.changes.length) addText(content, 'p', '检索条件无变化。');
  if (data.trial) {
    const trial = data.trial;
    addText(content, 'h3', '对照试跑');
    addText(content, 'p', '样本时间 · ' + trial.window.join(' 至 '));
    function showSample(label, result) {
      addText(content, 'p', label + ' · 命中 ' + result.before + ' → ' + result.after +
        ' · 新增 ' + result.added + ' · 丢失 ' + result.removed);
      for (const title of result.added_examples) addText(content, 'p', '新增 · ' + title);
      for (const title of result.removed_examples) addText(content, 'p', '丢失 · ' + title);
    }
    showSample('手动检索', trial);
    if (trial.daily) showSample('定时检索', trial.daily);
    if (trial.limited_window) addText(content, 'p', '部分改动超出七天试跑样本。');
    const statuses = Object.entries(trial.sources).map(([name, source]) => name + ' ' + source.baseline + ' → ' + source.candidate);
    if (statuses.length) addText(content, 'p', statuses.join('，'));
    if (trial.unsampled.length) addText(content, 'p', '未覆盖来源 · ' + trial.unsampled.join('、'));
    if (ack.has('trial_coverage')) checkbox('trial_coverage', '已了解对照样本覆盖有限');
  }
  $('review-confirm').disabled = ack.size > 0;
  content.onchange = () => {
    $('review-confirm').disabled = content.querySelectorAll('input:checked').length !== ack.size;
  };
}

$('review-confirm').onclick = async () => {
  if (!review) return;
  const {data, mode} = review;
  const confirmed = Array.from($('review-content').querySelectorAll('input:checked'), input => input.value);
  $('review-confirm').disabled = true;
  try {
    if (mode === 'proposal') {
      await json('/assistant/api/draft/proposal/approve',
        request({proposal_id: data.id, revision: data.revision, confirmed}));
      await refresh();
      progress('已保存草案');
      return;
    }
    if (window.parent !== window && window.parent.ndCanApplyAssistantPreset?.() === false) {
      throw new Error('设置页有未保存的修改，请先保存或放弃这些修改。');
    }
    const result = await json('/assistant/api/apply',
      request({review: data.review, revision: data.revision, confirmed}, {'If-Match': data.version}));
    showReview(null);
    progress('已应用：' + result.summary.profile);
    if (window.parent !== window) window.parent.postMessage({type: 'nd-assistant-preset-applied'}, location.origin);
    else location.assign('/desktop?tab=settings');
  } catch (error) {
    progress('确认失败：' + error.message);
    $('review-confirm').disabled = false;
  }
};

$('review-dismiss').onclick = async () => {
  if (!review) return;
  const {data, mode} = review;
  try {
    if (mode === 'proposal') await json('/assistant/api/draft/proposal/discard',
      request({proposal_id: data.id, revision: data.revision, confirmed: []}));
    await refresh();
    progress(mode === 'proposal' ? '已丢弃建议' : '已返回草案');
  } catch (error) {
    progress('操作失败：' + error.message);
  }
};

for (const kind of ['topic', 'scholar']) {
  $('check-' + kind).onclick = async () => {
    const controls = ['check-topic', 'check-scholar'].map($);
    controls.forEach(button => button.disabled = true);
    progress('正在核查草案…', true);
    try {
      const result = await json('/assistant/api/draft/check/' + kind, {method: 'POST'});
      const notes = result.errors.length ? result.errors : result.warnings;
      progress((result.errors.length ? '核查未通过' : '核查通过') + (notes.length ? ' · ' + notes.join('。 ') : ''));
    } catch (error) {
      progress('核查失败：' + error.message);
    } finally {
      controls.forEach(button => button.disabled = !draft);
    }
  };
}

$('end').onclick = async () => {
  if (!confirm('结束当前会话？生成的配置草案会保留。')) return;
  try {
    await json('/assistant/api/end', {method: 'POST', headers: {'X-NeuroDaily-Assistant': '1'}});
    showSession(null);
    $('log').replaceChildren();
    bubble('sys', '会话已结束，配置草案已保留。');
    progress('会话已结束');
    await refresh();
  } catch (error) {
    progress('结束会话失败：' + error.message);
  }
};

restoreSession().then(refresh);
