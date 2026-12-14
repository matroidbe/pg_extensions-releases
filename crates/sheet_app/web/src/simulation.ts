// A simulation: the total of a distribution column, how sure it is, and what
// drives it. Drawn in SVG from the numbers Postgres sends; every label is set
// with textContent, as names come from the data.

import type { Column, Simulation, SimulationData, SimulationDefinition } from './api';
import { element } from './dom';
import { estimate, exact, figure, rounded } from './numbers';

const DIST = 'pgprob.dist';
const SVG = 'http://www.w3.org/2000/svg';
/** The accent for what reaches the target, a light step of it for the rest. */
const REACHED = '#0e9f6e';
const BELOW = '#9fd8c3';
const RANGE = '#bfe6d6';
const INK = '#111827';
const SOFT = '#4b5563';
const AXIS = '#c2c2c2';
const GAP = 2;

/** Whether the numbers are shown as tables instead, by simulation. */
const asTable = new Set<string>();

function svg(tag: string, attributes: Record<string, string | number>, parent?: Element): SVGElement {
  const made = document.createElementNS(SVG, tag);
  for (const [key, value] of Object.entries(attributes)) made.setAttribute(key, String(value));
  parent?.append(made);
  return made;
}

function text(content: string, attributes: Record<string, string | number>, parent: Element): SVGElement {
  const made = svg('text', { fill: SOFT, 'font-size': 11.5, ...attributes }, parent);
  made.textContent = content;
  return made;
}

const percent = (share: number) => `${Math.round(share * 1000) / 10}%`;
const maybe = (n: number | null) => (n === null ? '–' : estimate(n));
/** In a table */
const cell = (n: number | null) => (n === null ? '–' : rounded(n));

/** A bar with a rounded end at the top. */
function column(x: number, y: number, width: number, height: number): string {
  const r = Math.min(4, width / 2, height / 2);
  const [x2, y2] = [x + width, y + height];
  return `M${x},${y2}V${y + r}Q${x},${y} ${x + r},${y}H${x2 - r}Q${x2},${y} ${x2},${y + r}V${y2}Z`;
}

/** A bar from the left, with a rounded end at the right. */
function row(x: number, y: number, width: number, height: number): string {
  const r = Math.min(4, width / 2, height / 2);
  const [x2, y2] = [x + width, y + height];
  return `M${x},${y}H${x2 - r}Q${x2},${y} ${x2},${y + r}V${y2 - r}Q${x2},${y2} ${x2 - r},${y2}H${x}Z`;
}

function hint(title: string, content: string): HTMLElement {
  const made = element('div', 'hint');
  made.append(element('h2', '', title), element('p', '', content));
  return made;
}

/** A tooltip inside `box`, shown next to the pointer or the focused mark. */
function tooltip(box: HTMLElement): { show(x: number, y: number, title: string, lines: string[]): void; hide(): void } {
  const tip = element('div', 'tip');
  tip.hidden = true;
  box.append(tip);
  return {
    show(x, y, title, lines) {
      tip.replaceChildren(element('div', 'what', title), ...lines.map((l) => element('div', 'row', l)));
      tip.hidden = false;
      const left = Math.min(x + 14, box.clientWidth - tip.offsetWidth - 4);
      tip.style.left = `${Math.max(4, left)}px`;
      tip.style.top = `${Math.max(4, y - tip.offsetHeight - 10)}px`;
    },
    hide: () => (tip.hidden = true),
  };
}

/** Make a mark answer to hover and focus. */
function hoverable(mark: SVGElement, label: string, show: () => void, hide: () => void): void {
  mark.setAttribute('tabindex', '0');
  mark.setAttribute('role', 'img');
  mark.setAttribute('aria-label', label);
  mark.classList.add('mark');
  mark.addEventListener('mouseenter', show);
  mark.addEventListener('focus', show);
  mark.addEventListener('mouseleave', hide);
  mark.addEventListener('blur', hide);
}

function card(title: string, note?: string): HTMLElement {
  const made = element('section', 'card');
  made.append(element('h3', '', title));
  if (note) made.append(element('p', 'note', note));
  return made;
}

/** The headline figures: the expected total, its likely range, the chance. */
function figures(data: SimulationData): HTMLElement {
  const made = element('div', 'figures');
  const tile = (label: string, value: string, detail: string, title?: string) => {
    const box = element('div', 'figure-tile');
    const number = element('strong', '', value);
    if (title) number.title = title;
    box.append(element('span', 'label', label), number, element('span', 'detail', detail));
    return box;
  };
  const { total } = data;
  made.append(
    tile('Expected total', total.mean === null ? '–' : estimate(total.mean), `of ${data.value}, over ${figure(data.rows)} rows`, total.mean === null ? undefined : exact(total.mean)),
    tile('Likely between', `${maybe(total.p5)} – ${maybe(total.p95)}`, '9 runs in 10 fall in this range', total.p5 === null || total.p95 === null ? undefined : `${exact(total.p5)} – ${exact(total.p95)}`),
  );
  if (data.target !== null && data.chance !== null) {
    made.append(tile(`Chance to reach ${figure(data.target)}`, percent(data.chance), `${figure(Math.round(data.chance * data.runs))} of ${figure(data.runs)} runs`));
  }
  return made;
}

/** The histogram of the total, split at the target. */
function spread(box: HTMLElement, data: SimulationData): void {
  const { histogram, min, max } = data.total;
  if (min === null || max === null || max <= min) {
    box.append(element('p', 'note', 'The total is certain: every run gives the same number.'));
    return;
  }
  const holder = element('div', 'drawing');
  box.append(holder);
  const width = Math.max(320, holder.clientWidth);
  const height = 220;
  const pad = { left: 8, right: 8, top: 26, bottom: 30 };
  const drawing = svg('svg', { width, height, viewBox: `0 0 ${width} ${height}`, role: 'img' }, holder);
  drawing.setAttribute('aria-label', `Histogram of the total of ${data.value} over ${data.runs} runs`);
  const tip = tooltip(holder);
  const plot = width - pad.left - pad.right;
  const x = (v: number) => pad.left + ((v - min) / (max - min)) * plot;
  const most = Math.max(...histogram);
  const step = (max - min) / histogram.length;
  const slot = plot / histogram.length;
  const bottom = height - pad.bottom;
  histogram.forEach((count, i) => {
    const low = min + i * step;
    const high = low + step;
    const h = count === 0 ? 0 : Math.max(2, (count / most) * (bottom - pad.top));
    const reached = data.target === null || low >= data.target;
    const bar = svg('path', {
      d: column(pad.left + i * slot + GAP / 2, bottom - h, Math.max(1, slot - GAP), h),
      fill: reached ? REACHED : BELOW,
    }, drawing);
    const label = `${estimate(low)} to ${estimate(high)}`;
    const share = `${percent(count / data.runs)} of runs`;
    hoverable(bar, `${label}: ${share}`, () => tip.show(pad.left + (i + 0.5) * slot, bottom - h, label, [share]), tip.hide);
  });
  svg('line', { x1: pad.left, x2: width - pad.right, y1: bottom + 0.5, y2: bottom + 0.5, stroke: AXIS }, drawing);
  text(estimate(min), { x: pad.left, y: height - 10 }, drawing);
  text(estimate(max), { x: width - pad.right, y: height - 10, 'text-anchor': 'end' }, drawing);
  // P5 and P95 on the axis
  for (const [name, value] of [['P5', data.total.p5], ['P95', data.total.p95]] as const) {
    if (value === null) continue;
    svg('line', { x1: x(value), x2: x(value), y1: bottom, y2: bottom + 5, stroke: SOFT }, drawing);
    text(name, { x: x(value), y: bottom + 16, 'text-anchor': 'middle', 'font-size': 10.5 }, drawing);
  }
  if (data.target !== null && data.target >= min && data.target <= max) {
    const at = x(data.target);
    svg('line', { x1: at, x2: at, y1: pad.top - 8, y2: bottom, stroke: INK, 'stroke-width': 1.5, 'stroke-dasharray': '4 3' }, drawing);
    const right = at < width / 2;
    text(`Target ${figure(data.target)}`, { x: at + (right ? 6 : -6), y: pad.top - 12, 'text-anchor': right ? 'start' : 'end', fill: INK, 'font-weight': 600 }, drawing);
  }
}

/** Per group: the likely range of its total, its median and its mean. */
function groups(box: HTMLElement, data: SimulationData): void {
  const holder = element('div', 'drawing');
  box.append(holder);
  const width = Math.max(320, holder.clientWidth);
  const line = 30;
  const labelWidth = Math.min(180, width * 0.3);
  const valueWidth = 80;
  const height = data.groups.length * line + 26;
  const drawing = svg('svg', { width, height, viewBox: `0 0 ${width} ${height}`, role: 'img' }, holder);
  drawing.setAttribute('aria-label', `Likely range of the total per ${data.by}`);
  const tip = tooltip(holder);
  const lows = data.groups.map((g) => g.p5 ?? 0);
  const highs = data.groups.map((g) => g.p95 ?? 0);
  const low = Math.min(0, ...lows);
  const high = Math.max(...highs, low + 1e-9);
  const left = labelWidth + 8;
  const plot = width - left - valueWidth - 8;
  const x = (v: number) => left + ((v - low) / (high - low)) * plot;
  data.groups.forEach((g, i) => {
    const y = i * line + 4;
    const name = g.label ?? '(empty)';
    text(name.length > 28 ? `${name.slice(0, 27)}…` : name, { x: 0, y: y + 17, fill: INK }, drawing);
    svg('line', { x1: left, x2: left + plot, y1: y + 12.5, y2: y + 12.5, stroke: '#eef0f2' }, drawing);
    if (g.p5 === null || g.p95 === null) return;
    const bar = svg('rect', { x: x(g.p5), y: y + 6, width: Math.max(2, x(g.p95) - x(g.p5)), height: 13, rx: 4, fill: RANGE }, drawing);
    if (g.p50 !== null) svg('rect', { x: x(g.p50) - 1, y: y + 3, width: 2, height: 19, fill: REACHED }, drawing);
    if (g.mean !== null) text(estimate(g.mean), { x: width, y: y + 17, 'text-anchor': 'end', fill: INK, 'font-weight': 600 }, drawing);
    const lines = [`Expected ${maybe(g.mean)}`, `Likely ${maybe(g.p5)} – ${maybe(g.p95)}`, `Median ${maybe(g.p50)}`];
    hoverable(bar, `${name}: ${lines.join(', ')}`, () => tip.show(x(g.p95!), y + 6, name, lines), tip.hide);
  });
  // The scale, under the bars
  const base = data.groups.length * line + 8;
  svg('line', { x1: left, x2: left + plot, y1: base + 0.5, y2: base + 0.5, stroke: AXIS }, drawing);
  text(estimate(low), { x: left, y: base + 14, 'font-size': 10.5 }, drawing);
  text(estimate(high), { x: left + plot, y: base + 14, 'text-anchor': 'end', 'font-size': 10.5 }, drawing);
}

/** The rows that add most to the uncertainty of the total. */
function drivers(box: HTMLElement, data: SimulationData): void {
  const holder = element('div', 'drawing');
  box.append(holder);
  const width = Math.max(320, holder.clientWidth);
  const line = 28;
  const labelWidth = Math.min(180, width * 0.3);
  const valueWidth = 56;
  const height = data.drivers.length * line + 4;
  const drawing = svg('svg', { width, height, viewBox: `0 0 ${width} ${height}`, role: 'img' }, holder);
  drawing.setAttribute('aria-label', 'Rows that drive the uncertainty of the total');
  const tip = tooltip(holder);
  const left = labelWidth + 8;
  const plot = width - left - valueWidth - 8;
  const most = Math.max(...data.drivers.map((d) => d.share), 1e-9);
  data.drivers.forEach((d, i) => {
    const y = i * line + 2;
    const name = d.label;
    text(name.length > 28 ? `${name.slice(0, 27)}…` : name, { x: 0, y: y + 16, fill: INK }, drawing);
    const w = Math.max(0, (d.share / most) * plot);
    const bar = svg('path', { d: row(left, y + 5, Math.max(2, w), 14), fill: REACHED }, drawing);
    text(percent(d.share), { x: width, y: y + 16, 'text-anchor': 'end', fill: INK, 'font-weight': 600 }, drawing);
    const lines = [`${percent(d.share)} of the total's variance`, `Expected ${estimate(d.mean)}`];
    if (d.group !== null) lines.push(`${data.by}: ${d.group}`);
    hoverable(bar, `${name}: ${lines.join(', ')}`, () => tip.show(left + w, y + 5, name, lines), tip.hide);
  });
}

function table(headings: string[], rows: string[][]): HTMLElement {
  const made = element('table', 'numbers');
  const head = element('thead', '');
  const top = element('tr', '');
  top.append(...headings.map((h) => element('th', '', h)));
  head.append(top);
  const body = element('tbody', '');
  for (const cells of rows) {
    const line = element('tr', '');
    cells.forEach((c, i) => line.append(element(i === 0 ? 'th' : 'td', '', c)));
    body.append(line);
  }
  made.append(head, body);
  return made;
}

/** Draw a simulation, or its numbers as tables. Redraws when the box resizes. */
export function render(box: HTMLElement, shown: Simulation): void {
  observe(box, () => render(box, shown));
  const { data } = shown;
  if (!data) {
    box.replaceChildren(hint('This simulation cannot be shown', shown.problem ?? ''));
    return;
  }
  if (data.rows === 0) {
    box.replaceChildren(hint('Nothing to add up yet', `No row of ${shown.sheet} has a value in ${data.value}.`));
    return;
  }
  const head = element('div', 'head');
  const toggle = element('button', 'toggle', asTable.has(shown.name) ? 'Show charts' : 'Show numbers');
  toggle.onclick = () => {
    if (asTable.has(shown.name)) asTable.delete(shown.name);
    else asTable.add(shown.name);
    render(box, shown);
  };
  head.append(element('h2', '', `Total of ${data.value}`), toggle);
  const parts: HTMLElement[] = [head, figures(data)];
  box.replaceChildren(...parts);
  const foot = element('p', 'note', `${figure(data.runs)} runs of the simulation, the same on every read. Each row is drawn once per run.`);

  if (asTable.has(shown.name)) {
    const t = data.total;
    box.append(table(['Total', 'Expected', 'P5', 'Median', 'P95'], [[data.value, cell(t.mean), cell(t.p5), cell(t.p50), cell(t.p95)]]));
    if (data.groups.length) {
      box.append(table([data.by ?? '', 'Expected', 'P5', 'Median', 'P95'], data.groups.map((g) => [g.label ?? '(empty)', cell(g.mean), cell(g.p5), cell(g.p50), cell(g.p95)])));
    }
    box.append(table(['Row', 'Share of the variance', 'Expected'], data.drivers.map((d) => [d.label, percent(d.share), rounded(d.mean)])), foot);
    return;
  }

  const total = card('How the total may turn out', data.target === null ? undefined : 'Dark bars reach the target; light ones fall short.');
  box.append(total);
  spread(total, data);
  if (data.groups.length) {
    const per = card(`Per ${data.by}`, 'The bar is the likely range (9 runs in 10), the line the median, the number the expected total.');
    box.append(per);
    groups(per, data);
  }
  if (data.drivers.length) {
    const driving = card('What drives the uncertainty', "Each row's share of the variance of the total. Narrow the estimates at the top first.");
    box.append(driving);
    drivers(driving, data);
  }
  box.append(foot);
}

const observed = new WeakMap<HTMLElement, { redraw: () => void }>();

function observe(box: HTMLElement, redraw: () => void): void {
  const known = observed.get(box);
  if (known) {
    known.redraw = redraw;
    return;
  }
  let width = box.clientWidth;
  const entry = { redraw };
  new ResizeObserver(() => {
    if (box.hidden || box.clientWidth === width) return;
    width = box.clientWidth;
    entry.redraw();
  }).observe(box);
  observed.set(box, entry);
}

// --- The panel ---------------------------------------------------------------

function section(title: string): HTMLElement {
  const made = element('section', 'well');
  const top = element('div', 'title');
  top.append(element('h3', '', title));
  made.append(top);
  return made;
}

function select(label: string, options: [string, string][], value: string, change: (value: string) => void): HTMLSelectElement {
  const made = document.createElement('select');
  made.setAttribute('aria-label', label);
  made.append(...options.map(([v, text]) => new Option(text, v)));
  made.value = value;
  made.onchange = () => change(made.value);
  return made;
}

/** A first definition for a sheet: its first distribution column. */
export function first(columns: Column[]): SimulationDefinition | null {
  const value = columns.find((c) => c.type === DIST);
  return value ? { value: value.name } : null;
}

export function simulationFields(box: HTMLElement, shown: Simulation, events: { change(definition: SimulationDefinition): void }): void {
  const { definition, columns } = shown;
  const change = (edit: (next: SimulationDefinition) => void) => {
    const next = structuredClone(definition);
    edit(next);
    events.change(next);
  };
  const head = element('div', 'head');
  head.append(element('span', 'badge calculated', 'Simulation'), element('p', '', `Live from sheet ${shown.sheet}.`));

  const dists = columns.filter((c) => c.type === DIST);
  const others = columns.filter((c) => c.type !== DIST && c.name !== 'id');
  const value = section('Adds up');
  value.append(select('Column to add up', dists.map((c) => [c.name, c.name]), definition.value, (v) => change((d) => (d.value = v))));

  const by = section('Per group of');
  by.append(
    select('Group by', [['', 'No groups'], ...others.map((c): [string, string] => [c.name, c.name])], definition.by ?? '', (v) =>
      change((d) => {
        if (v) d.by = v;
        else delete d.by;
      }),
    ),
  );

  const target = section('Target');
  const input = document.createElement('input');
  input.type = 'number';
  input.step = 'any';
  input.name = 'target';
  input.placeholder = 'None';
  input.setAttribute('aria-label', 'Target for the total');
  input.value = definition.target === undefined ? '' : String(definition.target);
  input.onchange = () =>
    change((d) => {
      const n = Number(input.value);
      if (input.value.trim() === '' || !Number.isFinite(n)) delete d.target;
      else d.target = n;
    });
  target.append(input, element('p', 'note', 'Shows the chance that the total reaches it.'));

  const label = section('Name rows by');
  label.append(
    select('Name rows by', [['', 'First text column'], ...others.map((c): [string, string] => [c.name, c.name])], definition.label ?? '', (v) =>
      change((d) => {
        if (v) d.label = v;
        else delete d.label;
      }),
    ),
  );
  box.replaceChildren(head, value, by, target, label);
}
