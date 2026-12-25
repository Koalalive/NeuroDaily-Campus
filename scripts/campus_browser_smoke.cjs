// Started by campus_browser_smoke.py. Requires playwright-core and a local Chrome.
const assert = require('node:assert/strict');
const {randomUUID} = require('node:crypto');
const {chromium} = require('playwright-core');

const origin = process.argv[2];
assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/);

async function exercise(browser) {
  const owner = await browser.newContext({viewport: {width: 1350, height: 860}, locale: 'zh-CN'});
  const page = await owner.newPage();
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  page.setDefaultTimeout(10000);
  const enabled = selector => page.waitForFunction(s => document.querySelector(s)?.disabled === false, selector);
  const click = async (selector, endpoint, method = 'POST') => {
    const reply = page.waitForResponse(r => r.url() === origin + endpoint && r.request().method() === method);
    await page.locator(selector).click();
    const result = await reply;
    assert.ok(result.ok(), endpoint + ' returned ' + result.status());
  };
  const config = async () => (await owner.request.get(origin + '/api/config')).json();
  const save = async () => {
    await click('#saveOnly', '/api/config');
    await page.waitForSelector('#msg.ok', {state: 'attached'});
  };

  await page.goto(origin + '/auth/register');
  await page.locator('#username').fill('sampleowner');
  await page.locator('#password').fill(randomUUID());
  await Promise.all([page.waitForURL(origin + '/'), page.getByRole('button', {name: '创建并登录'}).click()]);
  await page.goto(origin + '/settings');
  await enabled('#saveRun');
  assert.ok(await page.locator('#sch_enabled').isChecked());
  await page.locator('#sch_enabled').uncheck();
  await save();
  const firstConfig = await config();
  assert.equal(firstConfig.scheduled.enabled, false);
  await click('#create_share', '/api/report-sharing');
  await page.waitForFunction(() => document.querySelector('#share_code').value.length === 24);
  const code = await page.locator('#share_code').inputValue();
  const guest = await browser.newContext();
  const reader = await guest.newPage();
  reader.on('pageerror', error => errors.push(error.message));
  await reader.goto(origin + '/share#invite=' + code);
  await reader.waitForURL(origin + '/share/reports');
  assert.equal((await guest.request.get(origin + '/api/config')).status(), 401);
  await click('#revoke_share', '/api/report-sharing', 'DELETE');
  assert.equal((await guest.request.get(origin + '/share/reports', {maxRedirects: 0})).status(), 303);
  await guest.close();
  console.log('PASS registration, schedule, read-only sharing and revocation');

  await page.locator('#profile').fill('example-revision');
  await save();
  assert.equal((await config()).profile, 'example-revision');
  const retry = page.locator('#optimization-version-retry');
  const failOnce = pattern => page.route(pattern,
    route => route.fulfill({status: 503, json: {error: 'maintenance'}}), {times: 1});
  await failOnce('**/api/config/revisions');
  await page.goto(origin + '/agent');
  await retry.click();
  await enabled('#optimization-version');
  await enabled('#optimization-text');
  const chat = page.locator('#optimization-conversations');
  const text = page.locator('#optimization-text');
  const first = await chat.inputValue();
  await text.fill('测试 A 的未发送想法');
  await click('#optimization-new', '/api/optimization/conversations');
  await enabled('#optimization-text');
  assert.notEqual(await chat.inputValue(), first);
  assert.equal(await text.inputValue(), '');
  await text.fill('测试 B 的未发送想法');
  await chat.selectOption(first);
  await enabled('#optimization-text');
  assert.equal(await text.inputValue(), '测试 A 的未发送想法');
  await failOnce('**/api/config/revisions/*');
  await page.reload();
  await enabled('#optimization-text');
  assert.equal(await chat.inputValue(), first);
  assert.equal(await text.inputValue(), '');
  await retry.click();
  await page.waitForFunction(() => !document.querySelector('#optimization-version-preview').hidden);
  console.log('PASS separate drafts, restored selection and retries after two transient errors');

  const versions = page.locator('#optimization-version');
  const prior = await versions.evaluate((select, profile) =>
    Array.from(select.options).find(option => option.text.includes(profile))?.value, firstConfig.profile);
  assert.ok(prior);
  await versions.selectOption(prior);
  await enabled('#optimization-version-restore');
  assert.match(await page.locator('#optimization-version-diff').textContent(), /example-revision/);
  page.once('dialog', dialog => dialog.accept());
  await click('#optimization-version-restore', '/api/config/revisions/' + prior + '/restore');
  const restored = await config();
  assert.equal(restored.profile, firstConfig.profile);
  assert.deepEqual(restored.scheduled, firstConfig.scheduled);
  await page.waitForFunction(profile =>
    document.querySelector('#optimization-version')?.selectedOptions[0]?.text.includes(profile), firstConfig.profile);
  assert.deepEqual(errors, []);
  console.log('PASS version preview, restoration and preserved schedule');
}

(async () => {
  const browser = await chromium.launch({channel: 'chrome', headless: true});
  try {
    await exercise(browser);
  } finally {
    await browser.close();
  }
})().catch(error => {
  console.error(error.message.replace(/invite=[\w-]+/g, 'invite=[redacted]'));
  process.exitCode = 1;
});
