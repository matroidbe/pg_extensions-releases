// Drives the app in a browser. Run by ../test.sh.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';

import { chromium } from 'playwright-core';

const { APP, CHROMIUM, SHOTS, PSQL } = process.env;
/** SQL straight to the database, as someone else would. */
const sql = (text) => execFileSync(PSQL, ['-X', '-q', '-v', 'ON_ERROR_STOP=1', '-c', text]);
const browser = await chromium.launch({ executablePath: CHROMIUM });
const context = await browser.newContext({
  viewport: { width: 1280, height: 760 },
  permissions: ['clipboard-read', 'clipboard-write'],
});
const page = await context.newPage();
const problems = [];
page.on('pageerror', (e) => problems.push(String(e)));
page.on('console', (m) => m.type() === 'error' && problems.push(m.text()));
/** Error messages the app showed, to catch failures it reports instead of throwing. */
const shown = [];
await page.exposeFunction('noteShown', (text) => shown.push(text));
await page.addInitScript(() => {
  new MutationObserver(() => {
    const box = document.getElementById('message');
    if (box && !box.hidden && box.className === 'error') window.noteShown(box.textContent);
  }).observe(document, { subtree: true, childList: true, attributes: true, characterData: true });
});
page.on('request', (r) => {
  if (!/^(data|blob):/.test(r.url()) && new URL(r.url()).origin !== APP) problems.push(`request to ${r.url()}`);
});

/** The sheet as Postgres has it: rows as objects by column name. */
const sheet = async (name = 'deals') => {
  const response = await context.request.get(`${APP}/api/sheets/${name}`);
  const { columns, rows } = await response.json();
  return rows.map((r) => Object.fromEntries(columns.map((c, i) => [c.name, r.values[i]])));
};
const until = async (check, what) => {
  let last;
  for (let i = 0; i < 50; i++) {
    try {
      return await check();
    } catch (e) {
      last = e;
      await page.waitForTimeout(100);
    }
  }
  await page.screenshot({ path: `${SHOTS}/failed.png` });
  throw new Error(`${what}: ${last.message}`);
};
// Cells are drawn on a canvas, so clicks go by position
const ROW = 30;
const HEADER = 24;
const click = async (row, column) => {
  const box = await page.locator('#grid').boundingBox();
  const widths = JSON.parse(await page.locator('#grid').getAttribute('data-widths'));
  const x = box.x + 52 + widths.slice(0, column).reduce((a, b) => a + b, 0) + widths[column] / 2;
  await page.mouse.click(x, box.y + HEADER + ROW * (row + 0.5));
  await page.waitForTimeout(150);
};
const where = () => page.locator('#where').textContent();
const bar = page.locator('#formula');
const message = page.locator('#message');
const step = async (name, run) => {
  await run();
  console.log(`  ${name}`);
};

await page.goto(APP);
await step('makes a sheet from a table', async () => {
  await page.screenshot({ path: `${SHOTS}/empty.png` });
  await page.click('#new-sheet');
  await page.selectOption('select[name=table]', 'sales.deals');
  await page.click('dialog .main');
  await page.waitForFunction(() => document.querySelector('#title').textContent === 'deals');
  await page.waitForTimeout(1500);
  assert.match(await page.locator('#source').textContent(), /sales\.deals .* 3 rows/);
});

const addColumn = async (name, { formula = '', type = 'numeric' } = {}) => {
  await page.click('#add-column');
  await page.fill('dialog input[name=name]', name);
  await page.fill('dialog input[name=formula]', formula);
  await page.selectOption('dialog select[name=type]', type);
  await page.click('dialog .main');
};
await step('adds an input and a calculated column', async () => {
  await addColumn('conf');
  await until(async () => assert.ok('conf' in (await sheet())[0]), 'conf');
  await addColumn('note', { type: 'text' });
  await until(async () => assert.ok('note' in (await sheet())[0]), 'note');
  await addColumn('weighted', { formula: '=[@revenue]*[@conf]*[@[unit price]]' });
  await until(async () => assert.ok('weighted' in (await sheet())[0]), 'weighted');
  await page.waitForTimeout(800);
});
// Columns: name revenue due "unit price" conf note weighted

await step('typing in an input cell calculates the row', async () => {
  await click(1, 4);
  assert.match(await where(), /^E2 {2}conf/);
  await page.keyboard.type('0.5');
  await page.keyboard.press('Enter');
  await until(async () => assert.equal((await sheet())[0].weighted, 125), 'weighted');
  await click(1, 6);
  assert.equal(await bar.inputValue(), '=[@revenue] * [@conf] * [@[unit price]]'.replaceAll(' * ', '*'));
});

await step('raw data and results cannot be typed over or deleted', async () => {
  const before = await sheet();
  for (const column of [1, 6]) {
    await click(1, column);
    await page.keyboard.type('999');
    await page.keyboard.press('Enter');
    await until(async () => assert.ok(await message.isVisible()), 'message');
    await click(1, column);
    await page.keyboard.press('Delete');
    await page.waitForTimeout(300);
  }
  assert.deepEqual(await sheet(), before);
  assert.match(await message.textContent(), /is calculated/);
});

await step('text stays as typed', async () => {
  for (const [row, text] of [[1, '007'], [2, '2026-01-05'], [3, '=UPPER([@name])']]) {
    await click(row, 5);
    await page.keyboard.type(text);
    await page.keyboard.press('Enter');
    await page.waitForTimeout(200);
  }
  await until(
    async () => assert.deepEqual((await sheet()).map((r) => r.note), ['007', '2026-01-05', 'GAMMA']),
    'notes',
  );
});

await step('a wrong value is refused with the reason', async () => {
  await click(2, 4);
  await page.keyboard.type('lots');
  await page.keyboard.press('Enter');
  await until(async () => assert.match(await message.textContent(), /'lots' is not a valid numeric/), 'reason');
  assert.equal((await sheet())[1].conf, null);
});

await step('copies several cells, and deletes them', async () => {
  await page.evaluate(() => navigator.clipboard.writeText('0.1\n0.2\n0.3'));
  await click(1, 4);
  await page.keyboard.press('Control+v');
  await until(async () => assert.deepEqual((await sheet()).map((r) => r.conf), [0.1, 0.2, 0.3]), 'paste');
  await click(2, 4);
  await page.keyboard.press('Delete');
  await until(async () => assert.equal((await sheet())[1].conf, null), 'delete');
});

await step('changes a formula for the whole column', async () => {
  await click(3, 6);
  await bar.fill('=B4*E4');
  await bar.press('Enter');
  await until(async () => assert.deepEqual((await sheet()).map((r) => r.weighted), [10, 0, 90]), 'formula');
  await bar.fill('=[@revenue]/SUM([revenue])*SUMIFS(deals[conf],deals[name],[@name])');
  await bar.press('Enter');
  await until(async () => assert.deepEqual((await sheet()).map((r) => r.weighted.toFixed(3)), ['0.017', '0.000', '0.150']), 'totals');
  await until(
    async () => assert.equal(await bar.inputValue(), '=[@revenue]/SUM([revenue])*SUMIFS([conf],[name],[@name])'),
    'shown again',
  );
  await bar.fill('=ROW()');
  await bar.press('Enter');
  await until(async () => assert.match(await message.textContent(), /ROW is not supported/), 'refusal');
});

await step('uses a value by its name', async () => {
  const add = async (name, value) => {
    await page.click('#add-value');
    await page.fill('dialog input[name=name]', name);
    await page.fill('dialog input[name=value]', value);
    await page.click('dialog .main');
  };
  await add('VAT_rate', '21%');
  const input = page.locator('#values input[name=vat_rate]');
  await until(async () => assert.equal(await input.inputValue(), '0.21'), 'value');
  await add('vat_rate', '1');
  await until(async () => assert.match(await message.textContent(), /already a value/), 'twice');
  await bar.fill('=[@revenue]*vat_rate');
  await bar.press('Enter');
  await until(async () => assert.deepEqual((await sheet()).map((r) => r.weighted), [21, 42, 63]), 'use');
  assert.equal(await bar.inputValue(), '=[@revenue]*vat_rate');
  await input.fill('10%');
  await input.press('Enter');
  await until(async () => assert.deepEqual((await sheet()).map((r) => r.weighted), [10, 20, 30]), 'change');
  await page.waitForTimeout(800);
  await page.screenshot({ path: `${SHOTS}/values.png` });
  await input.fill('lots');
  await input.press('Enter');
  await until(async () => assert.match(await message.textContent(), /'lots' is not a valid numeric/), 'wrong');
  await until(async () => assert.equal(await input.inputValue(), '0.1'), 'old value');
  await page.click('#values .value-row button');
  await until(async () => assert.match(await message.textContent(), /is used by a formula of sheet 'deals'/), 'in use');
});

await step('shows figures of the column and of the selected cells', async () => {
  await click(1, 1);
  const panel = page.locator('#panel');
  await until(async () => assert.match(await panel.textContent(), /Total600Average200Median200Lowest100Highest300/), 'panel');
  await page.locator('#panel .bar').first().hover();
  assert.match(await page.locator('#panel .reading').textContent(), /^100 to 108.33: 1 row$/);
  await page.keyboard.press('Shift+ArrowDown');
  await until(async () => assert.match(await page.locator('#status').textContent(), /Sum300Average150Min100Max200Count2/), 'status');
  await click(1, 0);
  await until(async () => assert.match(await panel.textContent(), /Different3/), 'text column');
});

await step('goes to Excel and back', async () => {
  const [download] = await Promise.all([page.waitForEvent('download'), page.click('#download')]);
  assert.equal(download.suggestedFilename(), 'deals.xlsx');
  const path = await download.path();
  const upload = async () => {
    const [chooser] = await Promise.all([page.waitForEvent('filechooser'), page.click('#upload')]);
    await chooser.setFiles({ name: 'deals.xlsx', mimeType: '', buffer: readFileSync(path) });
  };
  await upload();
  await until(async () => assert.match(await page.locator('dialog').textContent(), /0 cell\(s\) changed/), 'report');
  await page.click('dialog .main');
  // Someone changes a cell after the download
  await click(1, 4);
  await page.keyboard.type('0.9');
  await page.keyboard.press('Enter');
  await until(async () => assert.equal((await sheet())[0].conf, 0.9), 'edit');
  await upload();
  await until(async () => assert.match(await page.locator('dialog').textContent(), /Replacing overwrites/), 'question');
  await page.click('dialog .main');
  await until(async () => assert.equal((await sheet())[0].conf, 0.1), 'overwrite');
  await until(async () => assert.match(await page.locator('dialog').textContent(), /1 cell\(s\) changed/), 'report');
  await page.click('dialog .main');
});

await step('imports a dropped Excel file as a new table', async () => {
  const file = readFileSync('e2e.xlsx');
  const drop = (name, base64) => page.evaluate(([name, base64]) => {
    const bytes = Uint8Array.from(atob(base64), (c) => c.charCodeAt(0));
    const dataTransfer = new DataTransfer();
    dataTransfer.items.add(new File([bytes], name));
    document.body.dispatchEvent(new DragEvent('drop', { dataTransfer, bubbles: true, cancelable: true }));
  }, [name, base64]);
  await drop('notes.txt', '');
  await until(async () => assert.match(await message.textContent(), /Only Excel files/), 'other file');
  await drop('pipeline.xlsx', file.toString('base64'));
  await page.selectOption('dialog select[name=schema]', 'sales');
  await page.fill('dialog input[name=name]', 'Imported deals');
  await page.click('dialog .main');
  await until(async () => assert.match(await page.locator('dialog').textContent(), /imported_deals: 420 rows/), 'report');
  await page.click('dialog .main');
  const [first] = await sheet('imported_deals');
  assert.deepEqual([first.Customer, first['Close date'], first.Margin], ['Helios Robotics', '2026-09-03', 0.352]);
  await page.click('#sheets button:text-is("deals")');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'deals'), 'back');
  await page.waitForTimeout(800);
});

await step('makes a pivot', async () => {
  const pivot = async () => (await context.request.get(`${APP}/api/pivots/Revenue`)).json();
  const lines = () => page.locator('#pivot tbody tr').allInnerTexts();
  const tidy = (texts) => texts.map((t) => t.replace(/\s+/g, ' ').trim());
  await page.click('#sheets button:text-is("imported_deals")');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'imported_deals'), 'sheet');
  await page.click('#new-pivot');
  await page.fill('dialog input[name=name]', 'Revenue');
  await page.click('dialog .main');
  await until(async () => assert.match(await page.locator('#pivot').textContent(), /Ask your data/), 'empty');
  await page.click('#fields .chip:has-text("Revenue")');
  await until(async () => assert.deepEqual((await pivot()).definition.values, [{ column: 'Revenue', show: 'sum' }]), 'value');
  await page.click('#fields .chip:has-text("Stage")');
  await until(async () => assert.ok((await lines()).length > 3), 'rows');
  // Dragged, and grouped by a part of the date
  await page.dragAndDrop('#fields .chip:has-text("Close date")', '#fields [data-place=columns]');
  await until(async () => assert.deepEqual((await pivot()).definition.columns, [{ column: 'Close date', by: 'month' }]), 'drag');
  await page.selectOption('#fields [data-place=columns] .item select', 'year');
  await until(async () => assert.match(await page.locator('#pivot thead').innerText(), /2026\s.*Total/s), 'year');
  await page.selectOption('#fields [data-place=rows] .title select', 'Country');
  await until(async () => assert.equal((await pivot()).definition.rows.length, 2), 'second level');
  await page.waitForTimeout(300);
  await page.screenshot({ path: `${SHOTS}/pivot.png` });

  // The table agrees with the sheet
  const rows = await sheet('imported_deals');
  const { table } = await pivot();
  const total = rows.reduce((sum, r) => sum + (r.Revenue ?? 0), 0);
  assert.ok(Math.abs(table.cells.at(-1).at(-1)[0] - total) < 1e-6);
  const [stage] = table.rows[0];
  const ofStage = rows.filter((r) => r.Stage === stage);
  assert.ok(Math.abs(table.cells[0].at(-1)[0] - ofStage.reduce((sum, r) => sum + (r.Revenue ?? 0), 0)) < 1e-6);

  const before = (await lines()).length;
  await page.locator('#pivot .fold').first().click();
  assert.ok((await lines()).length < before, 'folds');
  await page.locator('#pivot tbody tr').first().locator('td button').last().click();
  await until(async () => assert.match(await page.locator('dialog').textContent(), new RegExp(`Sum of Revenue: ${stage}.*${ofStage.length} rows of sheet`)), 'rows behind');
  assert.equal(await page.locator('dialog .look tr').count(), Math.min(ofStage.length, 200) + 1);
  await page.waitForTimeout(200);
  await page.screenshot({ path: `${SHOTS}/behind.png` });
  await page.click('dialog .main');

  await page.check('#fields .order input');
  await until(async () => assert.equal((await pivot()).definition.sort, 'largest'), 'order');
  await page.click('#fields [data-place=rows] .item:has-text("Country") .remove');
  await page.selectOption('#fields [data-place=filters] .title select', 'Stage');
  await page.uncheck('dialog .pick.all input');
  await page.check(`dialog .pick:has-text("${stage}") input`);
  await page.click('dialog .main');
  await until(async () => assert.deepEqual(tidy(await lines()).map((l) => l.split(' ')[0]), [stage.split(' ')[0], 'Total']), 'filter');

  // The address leads back to it
  await page.reload();
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'Revenue'), 'link');
  await page.click('#drop-pivot');
  await page.click('dialog .main');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'imported_deals'), 'deleted');
  await page.click('#sheets button:text-is("deals")');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'deals'), 'back');
  await page.waitForTimeout(1000);
});

await step('makes a chart', async () => {
  const chart = async () => (await context.request.get(`${APP}/api/charts/Deals`)).json();
  await page.click('#sheets button:text-is("imported_deals")');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'imported_deals'), 'sheet');
  await page.click('#new-chart');
  await page.fill('dialog input[name=name]', 'Deals');
  await page.click('dialog .main');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'Deals'), 'made');
  const { definition, data } = await chart();
  assert.equal(definition.kind, 'column');
  assert.ok(definition.series.length === 1 && definition.categories, JSON.stringify(definition));
  const bars = data.series[0].values.filter((v) => v !== null && v !== 0).length;
  // Tiny values may be too thin to draw
  await until(async () => {
    const drawn = await page.locator('#chart .mark').count();
    assert.ok(drawn > 0 && drawn <= bars, `${drawn} of ${bars}`);
  }, 'bars');
  // Hovering a bar tells its number
  await page.locator('#chart .mark').first().hover();
  await until(async () => assert.ok(await page.locator('#chart .tip').isVisible()), 'tooltip');
  // A second series, stacked, and a title
  await page.locator('#chart-fields .pick input').nth(1).check();
  await until(async () => assert.equal((await chart()).definition.series.length, 2), 'second series');
  await page.check('#chart-fields .order input');
  await until(async () => assert.equal((await chart()).definition.stacked, true), 'stacked');
  await page.fill('#chart-fields input[aria-label=Title]', 'Deals by stage');
  await page.press('#chart-fields input[aria-label=Title]', 'Tab');
  await until(async () => assert.equal(await page.locator('#chart h2').textContent(), 'Deals by stage'), 'title');
  await until(async () => assert.equal(await page.locator('#chart .legend li').count(), 2), 'legend');
  await page.waitForTimeout(300);
  await page.screenshot({ path: `${SHOTS}/chart.png` });
  // Lines, with a crosshair over all series
  await page.click('#chart-fields .kind:has-text("Lines")');
  await until(async () => assert.equal((await chart()).definition.kind, 'line'), 'line');
  assert.equal((await chart()).definition.stacked, undefined);
  const box = await page.locator('#chart svg').boundingBox();
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await until(async () => assert.equal(await page.locator('#chart .tip .row').count(), 2), 'crosshair');
  // A pie shows one series
  await page.click('#chart-fields .kind:has-text("Pie")');
  await until(async () => assert.equal((await chart()).definition.series.length, 1), 'pie');
  await page.waitForTimeout(300);
  await page.screenshot({ path: `${SHOTS}/pie.png` });
  // And the numbers as a table
  await page.click('#chart .toggle');
  await until(async () => assert.ok((await page.locator('#chart .numbers tbody tr').count()) > 0), 'table');
  await page.reload();
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'Deals'), 'link');
  await page.click('#drop-chart');
  await page.click('dialog .main');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'imported_deals'), 'deleted');
  await page.click('#sheets button:text-is("deals")');
  await until(async () => assert.equal(await page.locator('#title').textContent(), 'deals'), 'back');
  await page.waitForTimeout(1000);
});

await step('renames and deletes a column', async () => {
  await click(1, 5);
  await page.click('#rename');
  await page.fill('dialog input[name=name]', 'remark');
  await page.press('dialog input[name=name]', 'Enter');
  await until(async () => assert.equal((await sheet())[0].remark, '007'), 'rename');
  await page.waitForTimeout(500);
  await click(1, 5);
  await page.click('#drop');
  await page.click('dialog .main');
  await until(async () => assert.ok(!('remark' in (await sheet())[0])), 'drop');
});

await step('asks why, and keeps the history', async () => {
  sql("SELECT pgsheet.require_reason('deals', true)");
  await page.click('#refresh');
  await until(async () => assert.match(await page.locator('#source').textContent(), /owner postgres .* need a reason/), 'rule');
  await page.waitForTimeout(500);
  await click(1, 4);
  await page.keyboard.type('0.8');
  await page.keyboard.press('Enter');
  await page.fill('dialog input[name=reason]', 'Customer confirmed');
  await page.click('dialog .main');
  await until(async () => assert.equal((await sheet())[0].conf, 0.8), 'saved');
  assert.ok((await message.isHidden()) || !(await message.getAttribute('class'))?.includes('error'), `after saving: ${await message.textContent()}`);
  await click(1, 4); // Enter moved down
  await until(async () => assert.match(await page.locator('#history').textContent(), /0\.8.*Customer confirmed/), 'history');
  // Cancelling leaves the cell as it was
  await click(2, 4);
  await page.keyboard.type('0.3');
  await page.keyboard.press('Enter');
  await page.click('dialog button:text-is("Cancel")');
  await page.waitForTimeout(800);
  assert.equal((await sheet())[1].conf, null);
  assert.ok((await message.isHidden()) || !(await message.getAttribute('class'))?.includes('error'), await message.textContent());
  // A calculated column shows how its formula changed
  await click(1, 5);
  await until(async () => assert.equal(await page.locator('#history h3').textContent(), 'Formula history'), 'formulas');
  assert.match(await page.locator('#history').textContent(), /SUMIFS/);
  await page.screenshot({ path: `${SHOTS}/history.png` });
  // Switching it off is a change that needs a reason too
  sql("SET pg_sheet.reason = 'Test done'; SELECT pgsheet.require_reason('deals', false)");
});

await step('tells the owner when the table changes underneath', async () => {
  sql('SET pg_sheet.allow_source_ddl = on; ALTER TABLE sales.deals RENAME COLUMN due TO due_date');
  await page.click('#refresh');
  await until(async () => assert.match(await page.locator('#notices').textContent(), /Column "due" of sales\.deals/), 'notice');
  await page.screenshot({ path: `${SHOTS}/notice.png` });
  await page.click('#seen');
  await until(async () => assert.ok(await page.locator('#notices').isHidden()), 'seen');
  sql('SET pg_sheet.allow_source_ddl = on; ALTER TABLE sales.deals RENAME COLUMN due_date TO due');
});

await step('shows an uncertain value with its range and chances', async () => {
  await page.click('nav button:text-is("forecast")');
  await until(async () => assert.match(await page.locator('#source').textContent(), /sales\.forecast/), 'sheet');
  const [acme] = await sheet('forecast');
  assert.ok(Math.abs(acme.amount - 110) < 1, `mean ${acme.amount}`);
  await page.waitForTimeout(500);
  await click(1, 5);
  await until(async () => assert.match(await page.locator('#spread').textContent(), /Uncertain value.*Likely/), 'spread');
  await page.fill('#spread input[name=above]', '100');
  await page.press('#spread input[name=above]', 'Enter');
  await until(async () => assert.match(await page.locator('#spread .answer').textContent(), /^\d+(\.\d)?%$/), 'chance');
  const chance = parseFloat(await page.locator('#spread .answer').textContent());
  assert.ok(chance > 55 && chance < 75, `chance ${chance}`);
  await page.screenshot({ path: `${SHOTS}/spread.png` });
});

await step('simulates the total, per group, against a target', async () => {
  await page.click('#new-simulation');
  await page.fill('dialog input[name=name]', 'Outlook');
  await page.click('dialog .main');
  await until(async () => assert.match(await page.locator('#simulation').textContent(), /Expected total.*Likely between/), 'figures');
  // Sheets on top; the open sheet's views in the row under it
  await until(async () => assert.deepEqual((await page.locator('#views button').allTextContents()).map((t) => t.trim()), ['Data', 'Outlook']), 'views');
  const top = (await page.locator('#sheets button').allTextContents()).map((t) => t.trim());
  assert.ok(top.includes('forecast') && !top.includes('Outlook'), top.join(', '));
  assert.equal(await page.locator('#sheets button[aria-current]').textContent(), 'forecast');
  assert.equal((await page.locator('#views button[aria-current]').textContent()).trim(), 'Outlook');
  await page.click('#views button:text-is("Data")');
  await until(async () => assert.ok(await page.locator('#grid').isVisible()), 'data');
  await page.click('#views button:text-is("Outlook")');
  await until(async () => assert.ok(await page.locator('#simulation').isVisible()), 'back');
  await page.selectOption('#simulation-fields select[aria-label="Group by"]', 'stage');
  await until(async () => assert.match(await page.locator('#simulation').textContent(), /Per stage/), 'groups');
  await page.fill('#simulation-fields input[name=target]', '500');
  await page.press('#simulation-fields input[name=target]', 'Tab');
  await until(async () => assert.match(await page.locator('#simulation').textContent(), /Chance to reach 500\s*\d+(\.\d)?%/), 'chance');
  const shown = await page.locator('#simulation').textContent();
  assert.match(shown, /What drives the uncertainty.*Gamma/);
  // Estimates are rounded: no cents on a total in the hundreds, the exact figures on hover
  assert.match(shown, /Likely between\s*\d{3} – \d{3}9 runs/);
  assert.match(await page.locator('#simulation .figure-tile strong >> nth=1').getAttribute('title'), /^[\d,.]+ – [\d,.]+$/);
  await page.hover('#simulation .card:nth-of-type(1) .mark >> nth=20');
  await until(async () => assert.match(await page.locator('#simulation .tip:not([hidden])').textContent(), /of runs/), 'tip');
  await page.screenshot({ path: `${SHOTS}/simulation.png` });
  await page.locator('#simulation .card >> nth=2').scrollIntoViewIfNeeded();
  await page.screenshot({ path: `${SHOTS}/simulation-drivers.png` });
  await page.click('#simulation .toggle');
  await until(async () => assert.ok(await page.locator('#simulation table').count() >= 3), 'numbers');
  await page.click('#simulation .toggle');
});

await step('filters rows from the column panel, and saves the filter', async () => {
  await page.click('#views button:text-is("Data")');
  await until(async () => assert.ok(await page.locator('#grid').isVisible()), 'grid');
  await page.waitForTimeout(300);
  const source = () => page.locator('#source').textContent();
  const chips = () => page.locator('#filter-bar').textContent();
  // Suggestions from the column's data, each with the rows it keeps
  await click(1, 4);
  const offer = page.locator('#filter .suggestion', { hasText: 'Offer' });
  await until(async () => assert.match(await offer.textContent({ timeout: 500 }), /Offer\s*2/), 'suggestions');
  await offer.click();
  await until(async () => assert.match(await source(), /2 of 5 rows/), 'kept');
  assert.match(await chips(), /stage is Offer/);
  // Another value of the same column joins the first
  await page.locator('#filter .suggestion', { hasText: 'Lead' }).click();
  await until(async () => assert.match(await source(), /4 of 5 rows/), 'joined');
  assert.match(await chips(), /stage is Offer or Lead/);
  // A condition on another column
  await click(1, 2);
  await until(async () => assert.ok(await page.locator('#filter select[name=is] option[value=">"]').count()), 'tests');
  await page.selectOption('#filter select[name=is]', '>');
  await page.fill('#filter input[name=value]', '50');
  await page.press('#filter input[name=value]', 'Enter');
  await until(async () => assert.match(await source(), /2 of 5 rows/), 'and');
  assert.match(await chips(), /likely > 50/);
  assert.deepEqual((await sheet('forecast')).length, 5);
  await page.screenshot({ path: `${SHOTS}/filter.png` });
  // Saved, it is a view of the sheet for everyone
  await page.click('#filter-bar .save');
  await page.fill('dialog input[name=name]', 'Big offers');
  await page.click('dialog .main');
  const views = async () => (await page.locator('#views button').allTextContents()).map((t) => t.trim());
  await until(async () => assert.ok((await views()).includes('Big offers')), 'saved');
  const response = await context.request.get(`${APP}/api/sheets/forecast?filter=${encodeURIComponent('Big offers')}`);
  const read = await response.json();
  assert.deepEqual(read.rows.map((r) => r.values[0]).sort(), ['Acme', 'Gamma']);
  assert.equal(read.kept, 2);
  // Cleared, all rows are back; the saved filter brings its rows back
  await page.click('#filter-bar .clear');
  await until(async () => assert.match(await source(), /·\s+5 rows/), 'cleared');
  assert.ok(await page.locator('#filter-bar').isHidden());
  await page.click('#views button:text-is("Big offers")');
  await until(async () => assert.match(await source(), /2 of 5 rows/), 'reopened');
  assert.match(await chips(), /stage is Offer or Lead.*likely > 50/);
});

await step('learns a column from others, and adds its prediction', async () => {
  if (process.env.AUGUR !== '1') return console.log('    (skipped: no pg_augur)');
  /** Training takes seconds, not tenths */
  const slowly = async (check, what) => {
    for (let i = 0; i < 120; i++) {
      try {
        return await check();
      } catch {
        await page.waitForTimeout(500);
      }
    }
    await page.screenshot({ path: `${SHOTS}/failed.png` });
    return check().catch((e) => { throw new Error(`${what}: ${e.message}`); });
  };
  await page.click('nav button:text-is("leads")');
  await until(async () => assert.match(await page.locator('#source').textContent(), /sales\.leads/), 'sheet');
  await page.click('#new-model');
  await page.fill('dialog input[name=name]', 'lead_win');
  await page.click('dialog .main');
  await until(async () => assert.ok(await page.locator('#model-fields select[name=predict]').count()), 'fields');
  await page.selectOption('#model-fields select[name=predict]', 'won');
  await until(async () => assert.match(await page.locator('#model').textContent(), /Not trained yet/), 'untrained');
  // The features: every other column, ticked
  const ticked = await page.locator('#model-fields input[type=checkbox]:checked').evaluateAll((boxes) => boxes.map((b) => b.name));
  assert.deepEqual(ticked.sort(), ['created', 'name', 'region', 'visits']);
  await page.uncheck('#model-fields input[name=name]');
  // Best of all algorithms
  await page.click('#model-fields .train');
  await slowly(async () => assert.match(await page.locator('#model').textContent(), /Accuracy.*Algorithms compared/), 'trained');
  // One algorithm that explains itself
  await page.selectOption('#model-fields select[name=algorithm]', 'dt');
  await until(async () => assert.match(await page.locator('#model').textContent(), /Changed since it was trained/), 'stale');
  await page.click('#model-fields .train');
  await slowly(async () => assert.match(await page.locator('#model').textContent(), /What it learns from.*\(SHAP\)\.visits/), 'importance');
  // Tested on the newest rows, as data that keeps arriving would be
  await page.selectOption('#model-fields select[name=split]', 'created');
  await until(async () => assert.match(await page.locator('#model').textContent(), /Changed since it was trained/), 'stale again');
  await page.click('#model-fields .train');
  await slowly(async () => assert.match(await page.locator('#model').textContent(), /Tested on the newest 20% by created: 12 rows from 2026-02-19/), 'newest');
  // New leads arrive: the model predicts them, and is checked once they close
  sql("INSERT INTO sales.leads (name, region, visits, created) SELECT 'New ' || i, 'north', 9, DATE '2026-04-01' + i FROM generate_series(1, 5) i");
  await page.click('#views button:text-is("lead_win")');
  await slowly(async () => assert.match(await page.locator('#model').textContent(), /Since it was trained.*New rows predicted\s*5.*Outcomes known\s*0/), 'predicted');
  sql("UPDATE sales.leads SET won = 'yes' WHERE won IS NULL");
  await page.click('#views button:text-is("lead_win")');
  await slowly(async () => assert.match(await page.locator('#model').textContent(), /Outcomes known\s*5/), 'known');
  await page.screenshot({ path: `${SHOTS}/model.png`, fullPage: true });
  // Its prediction, as a column of the sheet
  await page.click('#model .add-prediction');
  await page.fill('dialog input[name=name]', 'won predicted');
  await page.click('dialog .main');
  await until(async () => assert.match(await page.locator('#source').textContent(), /sales\.leads/), 'back');
  const rows = await sheet('leads');
  const right = rows.filter((r) => r['won predicted'] === r.won).length;
  assert.ok(right >= 0.9 * rows.length, `${right} of ${rows.length} right`);
});

await step('shows 100,000 rows and says there are more', async () => {
  const start = Date.now();
  await page.click('nav button:text-is("big")');
  await until(
    async () => assert.match(await page.locator('#source').textContent(), /first 100,000 of 100,001 rows/),
    'count',
  );
  console.log(`    in ${Date.now() - start} ms`);
});

assert.deepEqual(problems.filter((p) => !/status of 400/.test(p)), []);
assert.deepEqual(shown.filter((text) => /injector|is not a function|undefined/.test(text)), []);
await browser.close();
