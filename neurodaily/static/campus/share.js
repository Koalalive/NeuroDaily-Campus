(() => {
  const code = new URLSearchParams(window.location.hash.slice(1)).get('invite');
  if (!code || !/^[A-Za-z0-9_-]{24}$/.test(code)) return;
  const form = document.getElementById('share-form');
  const showHistory = new URLSearchParams(window.location.search).get('view') === 'history';
  window.history.replaceState(null, '', window.location.pathname);
  document.getElementById('code').value = code;
  document.getElementById('share-latest').disabled = showHistory;
  form.requestSubmit();
})();
