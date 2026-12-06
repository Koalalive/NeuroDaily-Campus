window.ndCampusScheduleText = function (schedule) {
  const labels = {
    unsaved: '保存设置后开启定时检索', disabled: '定时检索未启用',
    paused: '定时检索已暂停', running: '定时检索运行中', waiting: '定时检索正在排队',
    retrying: '定时检索等待重试'
  };
  const reasons = {
    timeout: '超过运行时限', worker_error: '检索进程失败', expired: '超出补跑时限',
    schedule_disabled: '排程已关闭或暂停'
  };
  const time = value => new Date(value).toLocaleString(document.documentElement.lang, {timeZone: 'Asia/Shanghai'});
  const parts = [labels[schedule.state] || '每天 ' + schedule.schedule + '（北京时间）'];
  if (schedule.next_run && !['running', 'waiting'].includes(schedule.state)) {
    parts.push('下次 ' + time(schedule.next_run));
  }
  const last = schedule.last_run;
  if (last?.finished_at) {
    const outcome = last.reason ? reasons[last.reason] : ({completed: '完成', partial: '部分完成', failed: '失败'})[last.status];
    if (outcome) parts.push('上次 ' + time(last.finished_at) + ' · ' + outcome);
  }
  return parts.join(' · ');
};
