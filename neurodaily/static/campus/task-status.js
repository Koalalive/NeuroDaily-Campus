window.ndCampusScheduleText = function (schedule) {
  const lang = document.documentElement.lang.split('-')[0];
  const text = {
    zh: ['保存设置后开启定时检索', '定时检索未启用', '定时检索已暂停', '定时检索运行中',
      '定时检索正在排队', '定时检索等待重试', '每天 {time}（北京时间）', '下次', '上次', '完成',
      '部分完成', '失败', '超过运行时限', '检索进程失败', '超出补跑时限', '排程已关闭或暂停',
      '历史证据待恢复', '没有启用检索来源'],
    en: ['Save settings to activate the schedule', 'Scheduled searches are off', 'Schedule paused',
      'Scheduled search is running', 'Scheduled search is queued', 'Waiting to retry',
      'Daily at {time} (Beijing time)', 'Next', 'Last', 'Completed', 'Partially completed', 'Failed',
      'Timed out', 'Search process failed', 'Catch-up window expired', 'Schedule disabled or paused',
      'History evidence pending recovery', 'No discovery source is enabled'],
    ru: ['Сохраните настройки для запуска расписания', 'Поиск по расписанию выключен',
      'Расписание приостановлено', 'Поиск по расписанию выполняется', 'Поиск ожидает в очереди',
      'Ожидание повторной попытки', 'Каждый день в {time} (время Пекина)', 'Следующий', 'Последний',
      'Завершено', 'Частично завершено', 'Ошибка', 'Время ожидания истекло',
      'Ошибка процесса поиска', 'Срок повторного запуска истёк', 'Расписание отключено или приостановлено',
      'Ожидается восстановление данных', 'Источники поиска отключены']
  }[lang] || [];
  const labels = {unsaved:0, disabled:1, paused:2, running:3, waiting:4, retrying:5};
  const outcomes = {completed:9, partial:10, failed:11};
  const reasons = {timeout:12, worker_error:13, expired:14, schedule_disabled:15, evidence_missing:16,
    no_discovery_source:17};
  const time = value => new Date(value).toLocaleString(lang, {timeZone:'Asia/Shanghai', hourCycle:'h23'});
  const parts = [text[labels[schedule.state]] || text[6].replace('{time}', schedule.schedule)];
  if (schedule.next_run && !['running', 'waiting'].includes(schedule.state)) {
    parts.push(text[7] + ' ' + time(schedule.next_run));
  }
  const last = schedule.last_run;
  if (last?.finished_at) {
    const outcome = text[reasons[last.reason] ?? outcomes[last.status]];
    if (outcome) parts.push(text[8] + ' ' + time(last.finished_at) + ' · ' + outcome);
  }
  return parts.join(' · ');
};
