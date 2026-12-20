// Browser end-to-end test: 3 users, roles, permissions, DMs, kick, leave.
//
//   cargo run --release &          # fresh DATA_DIR recommended
//   node tests/browser/e2e.js      # needs the `playwright` npm package
//
// Optional: RESTART_CMD="..." to also verify persistence across a restart.
const { chromium } = require('playwright');
const { execSync } = require('child_process');
const URL = process.env.BASE_URL || 'http://127.0.0.1:8080/';
let step = '';
const ok = m => console.log('  ✓ ' + m);
(async () => {
  const b = await chromium.launch();
  const errors = [];
  const mk = async (tag) => {
    const c = await b.newContext({ viewport: { width: 1280, height: 760 }, deviceScaleFactor: 1 });
    const p = await c.newPage();
    p.on('pageerror', e => errors.push(`[${tag}] ${e.message}`));
    p.on('console', m => m.type() === 'error' && !m.text().includes('ERR_CONNECTION_REFUSED') && errors.push(`[${tag}] ${m.text()}`));
    p.setDefaultTimeout(8000);
    return p;
  };
  const O = await mk('owner'), A = await mk('alice'), B = await mk('bob');
  const sfx = Date.now() % 100000;
  const names = { O: 'owner' + sfx, A: 'alice' + sfx, B: 'bob' + sfx };
  async function reg(p, name) {
    await p.goto(URL);
    await p.fill('#l-name', name); await p.fill('#l-pass', 'secret123');
    await p.click('button[data-mode=register]');
    await p.waitForSelector('#app:not(.hidden)');
  }
  const sendMsg = async (p, text) => { await p.fill('#input', text); await p.press('#input', 'Enter'); };
  const memberRow = (p, name) => p.locator('#members .member', { hasText: name });

  step = 'register + guild';
  await reg(O, names.O); await reg(A, names.A); await reg(B, names.B);
  // New users land in the DM view with no conversations.
  await O.waitForSelector('text=No direct messages yet');
  O.once('dialog', d => d.accept('Role Test'));
  await O.click('.guild.add');
  await O.waitForSelector('#invite code');
  const invite = await O.textContent('#invite code');
  for (const p of [A, B]) { p.once('dialog', d => d.accept(invite)); await p.click('.guild.add'); await p.waitForSelector('#invite code'); }
  await O.waitForFunction(() => document.querySelectorAll('#members .member.online').length === 3);
  ok('3 users in one server');

  step = 'default perms';
  await sendMsg(B, 'bob says hi');
  await A.waitForSelector('.msg .text >> text=bob says hi');
  if (await A.locator('.msg', { hasText: 'bob says hi' }).locator('.del').count()) throw new Error('alice should not see delete on bob msg');
  if (await A.locator('text=+ create channel').count()) throw new Error('alice should not see create channel');
  ok('regular members cannot moderate');

  step = 'create + edit role';
  await O.click('#guild-name');
  await O.waitForSelector('#modal:not(.hidden)');
  O.once('dialog', d => d.accept('Mod'));
  await O.click('text=+ Create role');
  const modCard = O.locator('.role-card[data-role="Mod"]');
  await modCard.waitFor();
  await modCard.locator('label', { hasText: "Delete others' messages" }).locator('input').check();
  await modCard.locator('label', { hasText: 'Kick members' }).locator('input').check();
  await modCard.locator('input[type=color]').evaluate(e => { e.value = '#e91e63'; });
  await modCard.locator('button', { hasText: 'Save' }).click();
  await O.waitForFunction(() => [...document.querySelectorAll('.role-card')].some(c => c.querySelector('input[type=color]')?.value === '#e91e63'));
  ok('owner created "Mod" role with perms + color');
  await O.click('.modal-close');

  step = 'assign role via member popup';
  await memberRow(O, names.A).click();
  await O.waitForSelector('#popup:not(.hidden)');
  await O.locator('#popup .role-check', { hasText: 'Mod' }).locator('input').check();
  // Alice's UI gets the Mod group + color, and moderation buttons.
  await B.waitForSelector('#members h4 >> text=Mod — 1');
  const col = await B.locator('.msg .name', { hasText: names.A }).count() ? null : await memberRow(B, names.A).locator('span').nth(1).evaluate(e => getComputedStyle(e).color);
  if (col && col !== 'rgb(233, 30, 99)') throw new Error('alice name color on bob screen: ' + col);
  await O.keyboard.press('Escape');
  ok('role assigned; others see "Mod" group and pink name');

  step = 'mod deletes message';
  await A.locator('.msg', { hasText: 'bob says hi' }).hover();
  await A.locator('.msg', { hasText: 'bob says hi' }).locator('.del').click();
  await B.waitForSelector('.msg .text >> text=bob says hi', { state: 'detached' });
  ok('mod deleted bob\'s message; it disappeared for bob');

  step = 'mute @everyone';
  await O.click('#guild-name');
  const everyone = O.locator('.role-card[data-role="@everyone"]');
  await everyone.locator('label', { hasText: 'Send messages' }).locator('input').uncheck();
  await everyone.locator('button', { hasText: 'Save' }).click();
  await B.waitForFunction(() => document.getElementById('input').disabled);
  if (!(await B.getAttribute('#input', 'placeholder')).includes('permission')) throw new Error('placeholder');
  if (await B.isVisible('#attach')) throw new Error('attach should be hidden');
  ok('@everyone muted: bob\'s composer disabled');
  // Mod role doesn't include SEND → alice muted too? (Mod was created with SEND|ATTACH by default.)
  await A.waitForTimeout(200);
  if (await A.isDisabled('#input')) throw new Error('alice (Mod has Send) should still be able to send');
  await sendMsg(A, 'mods can still talk');
  await B.waitForSelector('.msg .text >> text=mods can still talk');
  ok('Mod (has Send) can still talk');
  await O.click('.modal-close');

  step = 'DM';
  await memberRow(B, names.A).click();
  await B.click('#popup button:has-text("Send message")');
  await B.waitForSelector('#chan-name >> text=@' + names.A);
  if (await B.isDisabled('#input')) throw new Error('DMs must not be affected by server mute');
  await sendMsg(B, 'private hello');
  await A.waitForSelector('.guild.home .badge');
  ok('bob opened DM; alice sees unread badge');
  await A.click('.guild.home');
  await A.click('#channels .channel.dm >> text=' + names.B);
  await A.waitForSelector('.msg .text >> text=private hello');
  await sendMsg(A, 'private reply');
  await B.waitForSelector('.msg .text >> text=private reply');
  if (await O.locator('text=private hello').count()) throw new Error('owner saw DM!');
  ok('DM round-trip; owner cannot see it');
  await B.click('.guild:not(.home):not(.add)');

  step = 'kick';
  await A.click('.guild:not(.home):not(.add)');
  await memberRow(A, names.B).click();
  A.once('dialog', d => d.accept());
  await A.click('#popup button:has-text("Kick")');
  await B.waitForSelector('#toast >> text=You were removed');
  await O.waitForFunction(n => ![...document.querySelectorAll('#members .member')].some(m => m.textContent.includes(n)), names.B);
  ok('mod kicked bob; bob notified; member list updated');
  // Bob keeps DMs after kick.
  await B.waitForSelector('#chan-name >> text=@' + names.A);
  ok('bob still has DM with alice');

  step = 'hierarchy in UI';
  await memberRow(A, names.O).click();
  if (await A.locator('#popup button:has-text("Kick")').count()) throw new Error('alice should not be able to kick owner');
  await A.keyboard.press('Escape');
  ok('cannot kick the owner');

  // Optional: RESTART_CMD restarts the server to check persistence.
  if (process.env.RESTART_CMD) {
    step = 'restart server';
    execSync(process.env.RESTART_CMD);
    await A.reload();
    await A.waitForSelector('#app:not(.hidden)');
    await A.click('.guild:not(.home):not(.add)');
    await A.waitForSelector('#members h4 >> text=Mod');
    await A.click('.guild.home');
    await A.click('#channels .channel.dm >> text=' + names.B);
    await A.waitForSelector('.msg .text >> text=private hello');
    ok('after server restart: roles, DMs and DM history persisted');
  }

  step = 'leave';
  await A.click('.guild:not(.home):not(.add)');
  await A.click('#guild-name');
  A.once('dialog', d => d.accept());
  await A.click('#modal button:has-text("Leave server")');
  await A.waitForFunction(() => !document.querySelector('.guild:not(.home):not(.add)'));
  ok('alice left the server');

  console.log('page errors:', errors.length ? errors : 'none');
  await b.close();
  process.exit(errors.length ? 1 : 0);
})().catch(e => { console.error('FAILED at step', step, '\n', e.message); process.exit(1); });
