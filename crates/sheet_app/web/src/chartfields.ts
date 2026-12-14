// The panel of a chart: its kind, what it shows, and its titles.

import type { Chart, ChartDefinition, ChartKind, Column } from './api';
import { COLOURS } from './chart';
import { element } from './dom';

const KINDS: [ChartKind, string][] = [
  ['column', 'Columns'],
  ['bar', 'Bars'],
  ['line', 'Lines'],
  ['area', 'Area'],
  ['pie', 'Pie'],
  ['scatter', 'Dots'],
];
const STACKS: ChartKind[] = ['column', 'bar', 'area'];
const MAX_SERIES = 8;

const isNumber = (type: string) => /^(smallint|integer|bigint|numeric|real|double|money)/.test(type);
const isDate = (type: string) => /^(date|timestamp)/.test(type);

export interface ChartFieldEvents {
  change(definition: ChartDefinition): void;
}

/** A definition that fits another kind or source, keeping what still fits. */
export function adapt(definition: ChartDefinition, columns: Column[]): ChartDefinition {
  const next = structuredClone(definition);
  if (!STACKS.includes(next.kind)) delete next.stacked;
  if (next.pivot) {
    delete next.categories;
    delete next.series;
    return next;
  }
  const numbers = columns.filter((c) => isNumber(c.type) && c.name !== 'id');
  next.series = (next.series ?? []).filter((s) => numbers.some((c) => c.name === s));
  if (next.kind === 'scatter') {
    const fits = (name?: string) => columns.some((c) => c.name === name && (isNumber(c.type) || isDate(c.type)));
    if (!fits(next.categories)) {
      next.categories = columns.find((c) => (isNumber(c.type) || isDate(c.type)) && c.name !== 'id' && !next.series!.includes(c.name))?.name;
    }
  } else if (next.categories === undefined) {
    next.categories = columns.find((c) => !isNumber(c.type) && c.name !== 'id')?.name;
  }
  if (next.series.length === 0) {
    const first = numbers.find((c) => c.name !== next.categories);
    if (first) next.series = [first.name];
  }
  if (next.kind === 'pie') next.series = next.series.slice(0, 1);
  if (!next.categories) delete next.categories;
  return next;
}

export function chartFields(box: HTMLElement, chart: Chart, events: ChartFieldEvents): void {
  const { definition, columns } = chart;
  const change = (edit: (next: ChartDefinition) => void) => {
    const next = structuredClone(definition);
    edit(next);
    events.change(adapt(next, columns));
  };

  const head = element('div', 'head');
  const from = definition.pivot ? `pivot ${definition.pivot}` : `sheet ${chart.sheet}`;
  head.append(element('span', 'badge calculated', 'Chart'), element('p', '', `Live from ${from}.`));

  // The kind, as a row of buttons
  const kinds = element('div', 'kinds');
  kinds.setAttribute('role', 'radiogroup');
  kinds.setAttribute('aria-label', 'Kind of chart');
  for (const [kind, name] of KINDS) {
    const button = element('button', 'kind', name);
    button.setAttribute('role', 'radio');
    button.setAttribute('aria-checked', String(definition.kind === kind));
    button.prepend(picture(kind));
    button.onclick = () => change((d) => (d.kind = kind));
    kinds.append(button);
  }

  // What it shows: the rows of the sheet, or a pivot
  const source = section('Shows');
  const pick = document.createElement('select');
  pick.setAttribute('aria-label', 'What the chart shows');
  pick.append(new Option(`Rows of ${chart.sheet}`, ''), ...chart.pivots.map((p) => new Option(`Pivot ${p}`, p)));
  pick.value = definition.pivot ?? '';
  pick.onchange = () =>
    change((d) => {
      if (pick.value) d.pivot = pick.value;
      else delete d.pivot;
    });
  source.append(pick);
  const parts: HTMLElement[] = [head, kinds, source];

  if (!definition.pivot) {
    const scatter = definition.kind === 'scatter';
    const labels = section(scatter ? 'Across (x)' : 'Labels');
    const category = document.createElement('select');
    category.setAttribute('aria-label', 'Labels of the points');
    const fits = columns.filter((c) => c.name !== 'id' && (!scatter || isNumber(c.type) || isDate(c.type)));
    if (!scatter) category.append(new Option('Row number', ''));
    category.append(...fits.map((c) => new Option(c.name)));
    category.value = definition.categories ?? '';
    category.onchange = () =>
      change((d) => {
        if (category.value) d.categories = category.value;
        else d.categories = '';
      });
    labels.append(category);

    const numbers = section(definition.kind === 'pie' ? 'Slices of' : 'Numbers');
    const chosen = definition.series ?? [];
    const list = element('div', 'series');
    for (const column of columns.filter((c) => isNumber(c.type) && c.name !== 'id')) {
      const index = chosen.indexOf(column.name);
      const line = element('label', 'pick');
      const box = document.createElement('input');
      box.type = definition.kind === 'pie' ? 'radio' : 'checkbox';
      box.name = 'series';
      box.checked = index >= 0;
      box.disabled = index < 0 && chosen.length >= MAX_SERIES && definition.kind !== 'pie';
      box.onchange = () =>
        change((d) => {
          if (d.kind === 'pie') d.series = [column.name];
          else if (box.checked) d.series = [...chosen, column.name];
          else d.series = chosen.filter((s) => s !== column.name);
        });
      const key = element('i', 'key');
      if (index >= 0) key.style.background = COLOURS[index];
      line.append(box, key, element('span', 'text', column.name));
      list.append(line);
    }
    if (!list.childElementCount) list.append(element('p', 'note', 'This sheet has no columns with numbers.'));
    numbers.append(list);
    parts.push(labels, numbers);
  }

  if (STACKS.includes(definition.kind)) {
    const label = element('label', 'order');
    const box = document.createElement('input');
    box.type = 'checkbox';
    box.checked = Boolean(definition.stacked);
    box.onchange = () => change((d) => (d.stacked = box.checked || undefined));
    label.append(box, 'Stacked');
    parts.push(label);
  }

  const titles = section('Titles');
  const across = definition.kind === 'bar';
  for (const [key, name] of [
    ['title', 'Title'],
    ['x_title', across ? 'Left axis' : 'Bottom axis'],
    ['y_title', across ? 'Bottom axis' : 'Left axis'],
  ] as const) {
    if (definition.kind === 'pie' && key !== 'title') continue;
    const input = document.createElement('input');
    input.placeholder = name;
    input.setAttribute('aria-label', name);
    input.value = definition[key] ?? '';
    input.onchange = () =>
      change((d) => {
        const value = input.value.trim();
        if (value) d[key] = value;
        else delete d[key];
      });
    titles.append(input);
  }
  parts.push(titles);
  box.replaceChildren(...parts);
}

function section(title: string): HTMLElement {
  const made = element('section', 'well');
  const top = element('div', 'title');
  top.append(element('h3', '', title));
  made.append(top);
  return made;
}

/** A small drawing of each kind. */
function picture(kind: ChartKind): SVGElement {
  const paths: Record<ChartKind, string> = {
    column: 'M5 20V12M10 20V6M15 20V10M20 20V4',
    bar: 'M4 5h10M4 10h16M4 15h7M4 20h13',
    line: 'M3 17l5-6 4 3 8-9',
    area: 'M3 20V15l5-6 4 3 8-8v16z',
    pie: 'M12 3a9 9 0 1 0 9 9h-9zM15 2.5V9h6.5A7 7 0 0 0 15 2.5',
    scatter: 'M6 17h.01M9 11h.01M13 14h.01M16 7h.01M19 10h.01',
  };
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('aria-hidden', 'true');
  const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  path.setAttribute('d', paths[kind]);
  svg.append(path);
  return svg;
}
