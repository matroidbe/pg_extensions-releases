// The panel about the selected column.

import type { Change, Column, Insight, Named, Notice, Spread } from './api';
import { element } from './dom';
import { exact, figure, headline } from './numbers';

const panel = document.getElementById('column')!;
const list = document.getElementById('values')!;

const KINDS = {
  source: ['Raw data', 'Read live from Postgres. It cannot be changed here.'],
  input: ['Input', 'Type values here. They are kept next to the raw data.'],
  calculated: ['Calculated', 'One formula for every row, always up to date.'],
} as const;

function button(id: string, text: string, action: () => void): HTMLElement {
  const made = element('button', '', text);
  if (id) made.id = id;
  made.onclick = action;
  return made;
}

/** Show the column at once; its figures follow with [`fill`]. */
export function about(column: Column, actions: { rename(): void; drop(): void }): void {
  const [kind, text] = KINDS[column.kind];
  const head = element('div', 'head');
  head.append(
    element('span', `badge ${column.kind}`, kind),
    element('h2', '', column.name),
    element('p', '', text),
  );
  const figures = element('div', 'figures');
  figures.id = 'figures';
  const buttons = element('div', 'buttons');
  if (column.kind !== 'source') {
    buttons.append(button('rename', 'Rename', actions.rename), button('drop', 'Delete', actions.drop));
  }
  const changes = element('div', 'history');
  changes.id = 'history';
  const cell = element('div', 'spread');
  cell.id = 'spread';
  panel.replaceChildren(head, cell, figures, buttons, changes);
}

const when = (time: string) =>
  new Date(time).toLocaleString('en', { dateStyle: 'medium', timeStyle: 'short' });

/** The record of changes: of the selected cell, or of a column's formula. */
export function history(title: string, changes: Change[] | null): void {
  const box = document.getElementById('history');
  if (!box) return;
  if (changes === null) {
    box.replaceChildren();
    return;
  }
  const items = changes.map((change) => {
    const item = element('li', '');
    const what = element('div', 'what');
    const from = change.old ?? 'empty';
    const to = change.new ?? 'empty';
    what.append(element('s', '', from), element('span', 'arrow', ' → '), element('b', '', to));
    if (change.old === null) what.replaceChildren(element('b', '', to));
    const who = element('div', 'who', `${change.who ?? 'someone'} · ${when(change.when)}`);
    if (change.role && change.role !== change.who) who.title = `Database role ${change.role}`;
    item.append(what, who);
    if (change.reason) item.append(element('q', 'why', change.reason));
    return item;
  });
  const list = element('ol', '');
  list.append(...items);
  box.replaceChildren(
    element('h3', '', title),
    changes.length ? list : element('p', 'note', 'Not changed in the sheet yet.'),
  );
}

/** What the owners of sheets should know, such as a renamed source column. */
export function notices(found: Notice[], actions: { seen(): void }): void {
  const bar = document.getElementById('notices')!;
  bar.hidden = found.length === 0;
  if (!found.length) return;
  const list = element('ul', '');
  for (const notice of found.slice(0, 5)) {
    const item = element('li', '', notice.message);
    item.title = when(notice.when);
    list.append(item);
  }
  if (found.length > 5) list.append(element('li', 'note', `and ${found.length - 5} more`));
  const head = element('strong', '', found.length === 1 ? 'For you, as owner' : `${found.length} notices for you, as owner`);
  bar.replaceChildren(element('span', 'mark', '!'), head, list, button('seen', 'Mark as seen', actions.seen));
}

/** Single values that formulas use, such as a VAT rate. */
export function values(
  names: Named[],
  actions: { add(): void; set(name: string, value: string): void; drop(name: string): void },
): void {
  const head = element('div', 'title');
  head.append(element('h3', '', 'Values'), button('add-value', 'Add value', actions.add));
  const rows = names.map(({ name, value }) => {
    const row = element('div', 'value-row');
    const label = element('label', '', name);
    label.title = `Use it in a formula as ${name}`;
    const input = document.createElement('input');
    input.value = value;
    input.name = name;
    input.autocomplete = 'off';
    input.onchange = () => actions.set(name, input.value);
    input.onkeydown = (event) => {
      if (event.key === 'Enter') input.blur();
      if (event.key === 'Escape') input.value = value;
    };
    const remove = button('', '×', () => actions.drop(name));
    remove.title = `Delete ${name}`;
    remove.setAttribute('aria-label', remove.title);
    label.append(input);
    row.append(label, remove);
    return row;
  });
  const hint = 'A rate or a date that formulas use by its name, such as =[@net]*vat_rate.';
  list.replaceChildren(head, ...(rows.length ? rows : [element('p', 'note', hint)]));
}

function tiles(list: [string, string, string?][]): HTMLElement {
  const grid = element('dl', 'tiles');
  for (const [label, value, title] of list) {
    const tile = element('div', '');
    const number = element('dd', '', value);
    if (title) number.title = title;
    tile.append(element('dt', '', label), number);
    grid.append(tile);
  }
  return grid;
}

const tile = (label: string, n: number | null): [string, string, string?] =>
  n === null ? [label, '–'] : [label, figure(n), exact(n)];

export function fill(insight: Insight): void {
  const box = document.getElementById('figures');
  if (!box) return;
  const empty = insight.rows - insight.filled;
  const content: HTMLElement[] = [];
  if (insight.kind === 'number') {
    if (insight.sum !== null) {
      const hero = element('div', 'hero');
      const total = element('strong', '', headline(insight.sum));
      total.title = exact(insight.sum);
      hero.append(element('span', '', 'Total'), total);
      content.push(hero);
    }
    content.push(
      tiles([
        tile('Average', insight.average),
        tile('Median', insight.median),
        tile('Lowest', insight.min),
        tile('Highest', insight.max),
      ]),
    );
    if (insight.bins && insight.min !== null && insight.max !== null) {
      content.push(histogram(insight.bins, insight.min, insight.max));
    }
  } else if (insight.kind === 'date') {
    content.push(
      tiles([
        ['First', insight.min ?? '–'],
        ['Last', insight.max ?? '–'],
        tile('Different', insight.distinct),
      ]),
    );
  } else {
    content.push(tiles([tile('Filled in', insight.filled), tile('Different', insight.distinct)]));
    // Values that occur once each say nothing
    if (insight.top && insight.top[0][1] > 1) content.push(top(insight.top, insight.filled));
  }
  content.push(element('p', 'note', `${figure(insight.rows)} rows, ${empty ? figure(empty) : 'none'} empty`));
  box.replaceChildren(...content);
}

/**
 * The spread of the selected distribution cell: its likely range, a
 * histogram of its draws, and the chance above a number the person types.
 */
export function spread(found: Spread | null, actions: { above(at: number): void }): void {
  const box = document.getElementById('spread');
  if (!box) return;
  if (!found || found.mean === null) {
    box.replaceChildren();
    return;
  }
  const hero = element('div', 'hero');
  const mean = element('strong', '', headline(found.mean));
  mean.title = exact(found.mean);
  hero.append(element('span', '', 'This cell, on average'), mean);
  const content: HTMLElement[] = [
    element('h3', '', 'Uncertain value'),
    hero,
    tiles([tile('Low', found.p5), tile('Likely', found.p50), tile('High', found.p95)]),
    element('p', 'note', 'Low and high: 5% of runs fall below, and 5% above. Likely: half below.'),
  ];
  if (found.min !== null && found.max !== null && found.max > found.min) {
    content.push(histogram(found.histogram, found.min, found.max, 'runs'));
  }
  const ask = element('form', 'chance');
  const input = document.createElement('input');
  input.type = 'number';
  input.step = 'any';
  input.name = 'above';
  input.placeholder = found.p50 === null ? '' : figure(found.p50);
  input.setAttribute('aria-label', 'Chance above this number');
  const answer = element('output', 'answer');
  if (found.above) {
    input.value = String(found.above.at);
    answer.textContent = found.above.chance === null ? '–' : `${Math.round(found.above.chance * 1000) / 10}%`;
  }
  ask.append(element('label', '', 'Chance above'), input, answer);
  ask.onsubmit = (event) => {
    event.preventDefault();
    const at = Number(input.value);
    if (input.value.trim() !== '' && Number.isFinite(at)) actions.above(at);
  };
  content.push(ask, element('p', 'note', `From ${figure(found.runs)} runs of the simulation.`));
  box.replaceChildren(...content);
}

/** One bar per range of values. Hovering or focusing a bar tells which. */
function histogram(bins: number[], min: number, max: number, unit = 'rows'): HTMLElement {
  const chart = element('figure', 'histogram');
  const most = Math.max(...bins);
  const width = (max - min) / bins.length;
  const bars = element('div', 'bars');
  const reading = element('output', 'reading', 'Distribution');
  bins.forEach((count, i) => {
    const bar = element('span', 'bar');
    bar.tabIndex = 0;
    const range = `${figure(min + i * width)} to ${figure(min + (i + 1) * width)}`;
    const label = `${range}: ${figure(count)} ${count === 1 ? unit.replace(/s$/, '') : unit}`;
    bar.setAttribute('role', 'img');
    bar.setAttribute('aria-label', label);
    const mark = element('span', '');
    mark.style.height = count === 0 ? '0' : `max(2px, ${(count / most) * 100}%)`;
    bar.append(mark);
    bar.onmouseenter = bar.onfocus = () => (reading.textContent = label);
    bar.onmouseleave = bar.onblur = () => (reading.textContent = 'Distribution');
    bars.append(bar);
  });
  const axis = element('div', 'axis');
  axis.append(element('span', '', figure(min)), element('span', '', figure(max)));
  chart.append(reading, bars, axis);
  return chart;
}

function top(values: [string, number][], filled: number): HTMLElement {
  const chart = element('figure', 'top-values');
  chart.append(element('figcaption', 'reading', 'Most common'));
  for (const [value, count] of values) {
    const row = element('div', 'row');
    row.title = `${value}: ${exact(count)} of ${exact(filled)}`;
    const track = element('span', 'track');
    const mark = element('span', '');
    mark.style.width = `max(2px, ${(count / values[0][1]) * 100}%)`;
    track.append(mark);
    row.append(element('span', 'value', value), element('span', 'count', figure(count)), track);
    chart.append(row);
  }
  return chart;
}
