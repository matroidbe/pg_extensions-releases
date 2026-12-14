// Filters: the chips above the grid and the Filter section of the panel.
// pg_sheet checks and compiles them; see design/pg_sheet/filters.md.

import { DIST, type Column, type Condition, type FilterNode, type Suggestion, type Value } from './api';
import { element } from './dom';

/** The filter of the grid: conditions that all hold. */
export interface Filter {
  all: FilterNode[];
}

const NUMBERS = /^(smallint|integer|bigint|numeric|real|double precision|money)/;

type Sort = 'number' | 'date' | 'text' | 'bool' | 'dist';

function sortOf(column: Column): Sort {
  if (column.type === DIST) return 'dist';
  if (NUMBERS.test(column.type)) return 'number';
  if (column.type === 'date' || column.type.startsWith('timestamp')) return 'date';
  if (column.type === 'boolean') return 'bool';
  return 'text';
}

/** The tests that fit a column, with how they read. */
const TESTS: Record<Sort, [string, string][]> = {
  number: [
    ['>', '> greater than'],
    ['>=', '≥ at least'],
    ['<', '< less than'],
    ['<=', '≤ at most'],
    ['=', '= equals'],
    ['<>', '≠ is not'],
    ['between', 'between'],
    ['top', 'top N'],
    ['bottom', 'bottom N'],
    ['above average', 'above average'],
    ['below average', 'below average'],
    ['blank', 'is blank'],
    ['not blank', 'is not blank'],
  ],
  date: [
    ['in period', 'in a period'],
    ['=', 'on'],
    ['>', 'after'],
    ['<', 'before'],
    ['between', 'between'],
    ['top', 'latest N'],
    ['bottom', 'earliest N'],
    ['blank', 'is blank'],
    ['not blank', 'is not blank'],
  ],
  text: [
    ['contains', 'contains'],
    ['not contains', 'does not contain'],
    ['begins', 'begins with'],
    ['ends', 'ends with'],
    ['=', 'is'],
    ['<>', 'is not'],
    ['blank', 'is blank'],
    ['not blank', 'is not blank'],
  ],
  bool: [
    ['=', 'is'],
    ['blank', 'is blank'],
  ],
  dist: [
    ['blank', 'is blank'],
    ['not blank', 'is not blank'],
  ],
};

const PERIODS = [
  'today', 'yesterday', 'tomorrow', 'this week', 'last week', 'next week',
  'this month', 'last month', 'next month', 'this quarter', 'last quarter',
  'next quarter', 'this year', 'last year', 'next year', 'year to date',
  'last days', 'next days',
];

const shown = (v: Value | undefined) => (v === null || v === undefined ? 'blank' : String(v));

/** A filter as people read it: "stage is Offer or Lead". */
export function describe(node: FilterNode): string {
  if ('all' in node) return node.all.map(describe).join(' and ');
  if ('any' in node) return `(${node.any.map(describe).join(' or ')})`;
  const { column, is } = node;
  switch (is) {
    case 'in':
      return `${column} is ${(node.values ?? []).map(shown).join(' or ')}`;
    case 'not in':
      return `${column} is not ${(node.values ?? []).map(shown).join(' or ')}`;
    case 'blank':
      return `${column} is blank`;
    case 'not blank':
      return `${column} is not blank`;
    case 'between':
      return `${column} between ${shown(node.from)} and ${shown(node.to)}`;
    case 'contains':
    case 'not contains':
    case 'begins':
    case 'ends':
      return `${column} ${is === 'begins' ? 'begins with' : is === 'ends' ? 'ends with' : is} "${shown(node.value)}"`;
    case 'top':
    case 'bottom':
      return `${column}: ${is} ${node.n}`;
    case 'above average':
    case 'below average':
      return `${column} ${is}`;
    case 'in period':
    case 'not in period': {
      const period = node.period === 'last days' || node.period === 'next days'
        ? `${node.period.split(' ')[0]} ${node.n} days`
        : node.period;
      return `${column} ${is === 'in period' ? 'in' : 'not in'} ${period}`;
    }
    default:
      return `${column} ${is} ${shown(node.value)}`;
  }
}

/** The filter with one more condition. A value of a column that is already
 * ticked joins it, as ticking a second box in Excel does. */
export function add(filter: Filter | null, node: FilterNode): Filter {
  const all = [...(filter?.all ?? [])];
  if (!('all' in node) && !('any' in node) && node.is === 'in') {
    const same = all.findIndex((n) => !('all' in n) && !('any' in n) && n.is === 'in' && n.column === node.column);
    if (same >= 0) {
      const before = all[same] as Condition;
      const values = [...(before.values ?? [])];
      for (const v of node.values ?? []) if (!values.includes(v)) values.push(v);
      all[same] = { ...before, values };
      return { all };
    }
  }
  return { all: [...all, node] };
}

/** A saved definition as the grid's filter. */
export function asFilter(node: FilterNode): Filter {
  return 'all' in node ? { all: node.all } : { all: [node] };
}

/** The Filter section of the panel, for one column. */
export function section(
  box: HTMLElement,
  column: Column,
  suggestions: Suggestion[] | null,
  apply: (node: FilterNode) => void,
): void {
  const sort = sortOf(column);
  const head = element('h3', '', 'Filter');
  const offered = element('div', 'suggestions');
  if (suggestions === null) offered.append(element('p', 'note', 'Looking at the values…'));
  for (const s of suggestions ?? []) {
    const button = element('button', 'suggestion');
    button.append(element('span', '', s.label), element('span', 'count', s.rows.toLocaleString('en')));
    button.title = `Keep the ${s.rows.toLocaleString('en')} rows where ${describe(s.filter)}`;
    button.onclick = () => apply(s.filter);
    offered.append(button);
  }

  // One condition to fill in
  const form = element('form', 'condition') as HTMLFormElement;
  const is = element('select', '') as HTMLSelectElement;
  is.name = 'is';
  is.setAttribute('aria-label', `Condition on ${column.name}`);
  for (const [value, label] of TESTS[sort]) {
    const option = element('option', '', label) as HTMLOptionElement;
    option.value = value;
    is.append(option);
  }
  const value = element('input', '') as HTMLInputElement;
  value.name = 'value';
  value.setAttribute('aria-label', 'Value');
  value.autocomplete = 'off';
  const to = element('input', '') as HTMLInputElement;
  to.name = 'to';
  to.setAttribute('aria-label', 'To');
  to.autocomplete = 'off';
  const period = element('select', '') as HTMLSelectElement;
  period.name = 'period';
  period.setAttribute('aria-label', 'Period');
  for (const p of PERIODS) period.append(element('option', '', p));
  period.value = 'this month';
  const go = element('button', 'apply', 'Apply');
  const fit = () => {
    const test = is.value;
    const days = test.includes('period') && period.value.endsWith(' days');
    period.hidden = !test.includes('period');
    value.hidden = ['blank', 'not blank', 'above average', 'below average'].includes(test) || (test.includes('period') && !days);
    to.hidden = test !== 'between';
    value.type = sort === 'date' && !['top', 'bottom'].includes(test) && !days ? 'date' : 'text';
    value.placeholder = ['top', 'bottom'].includes(test) || days ? 'How many' : test === 'between' ? 'From' : sort === 'bool' ? 'true or false' : 'Value';
    to.placeholder = 'To';
  };
  is.onchange = fit;
  period.onchange = fit;
  fit();
  form.onsubmit = (event) => {
    event.preventDefault();
    const test = is.value;
    const node: Condition = { column: column.name, is: test };
    const days = test.includes('period') && period.value.endsWith(' days');
    if (test === 'between') Object.assign(node, { from: value.value, to: to.value });
    else if (test === 'top' || test === 'bottom' || days) node.n = Number(value.value) || 10;
    else if (!value.hidden) node.value = value.value;
    if (test.includes('period')) node.period = period.value;
    apply(node);
  };
  form.append(is, period, value, to, go);
  box.replaceChildren(head, offered, form);
}

/** The chips above the grid. */
export function bar(
  box: HTMLElement,
  filter: Filter | null,
  about: { kept: number; total: number; saved: string | null; mayChange: boolean },
  actions: { remove(index: number): void; clear(): void; save(): void; drop(): void },
): void {
  box.hidden = !filter;
  if (!filter) return box.replaceChildren();
  const chips = filter.all.map((node, i) => {
    const chip = element('span', 'chip');
    const remove = element('button', 'remove', '×');
    remove.title = 'Remove this condition';
    remove.setAttribute('aria-label', `Remove ${describe(node)}`);
    remove.onclick = () => actions.remove(i);
    chip.append(element('span', '', describe(node)), remove);
    return chip;
  });
  const count = element('span', 'kept', `${about.kept.toLocaleString('en')} of ${about.total.toLocaleString('en')} rows`);
  const buttons: HTMLElement[] = [];
  const save = element('button', 'save', about.saved ? `Save ${about.saved}` : 'Save filter');
  save.onclick = actions.save;
  if (about.mayChange) buttons.push(save);
  if (about.saved && about.mayChange) {
    const drop = element('button', 'drop', 'Delete filter');
    drop.onclick = actions.drop;
    buttons.push(drop);
  }
  const clear = element('button', 'clear', 'Show all rows');
  clear.onclick = actions.clear;
  buttons.push(clear);
  const label = element('span', 'label', about.saved ?? 'Filter');
  box.replaceChildren(label, ...chips, count, ...buttons);
}
