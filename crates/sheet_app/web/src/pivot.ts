// A pivot's table. Postgres calculates every number in it, totals included.

import type { Label, Pivot, PivotTable } from './api';
import { element } from './dom';
import { exact, formatter } from './numbers';

/** More would make the page slow; the totals are of all rows. */
const MAX_LINES = 2000;

export interface PivotEvents {
  /** A number was chosen: show the rows behind it. */
  open(row: Label[], column: Label[], value: string): void;
}

/** Rows that are folded, by pivot. */
const folded = new Map<string, Set<string>>();

const shown = (label: Label): string => (label === null ? '(empty)' : label);
const starts = (labels: Label[], with_: Label[]) => with_.every((l, i) => labels[i] === l);

export function render(box: HTMLElement, pivot: Pivot, events: PivotEvents): void {
  const { definition, table } = pivot;
  if (!table) {
    box.replaceChildren(hint('This pivot cannot be shown', pivot.problem ?? ''));
    return;
  }
  if (definition.values.length + definition.rows.length + definition.columns.length === 0) {
    box.replaceChildren(
      hint('Ask your data a question', 'Click a column on the right, or drag it to Rows, Columns or Values.'),
    );
    return;
  }
  const folds = folded.get(pivot.name) ?? new Set<string>();
  folded.set(pivot.name, folds);
  const again = () => render(box, pivot, events);

  const made = element('table', '');
  made.append(head(pivot, table), body(pivot, table, folds, again, events));
  const scroll = box.querySelector('.scroll');
  const [top, left] = [scroll?.scrollTop ?? 0, scroll?.scrollLeft ?? 0];
  const wrap = element('div', 'scroll');
  wrap.append(made);
  if (table.rows.length > MAX_LINES) {
    const count = table.rows.length.toLocaleString('en');
    wrap.append(element('p', 'note', `The first ${MAX_LINES} of ${count} lines. Add a filter to see the others.`));
  }
  box.replaceChildren(wrap);
  wrap.scrollTo(left, top);
}

function hint(title: string, text: string): HTMLElement {
  const made = element('div', 'hint');
  made.append(element('h2', '', title), element('p', '', text));
  return made;
}

/** One line per column field, and one for the values if there are several. */
function head(pivot: Pivot, table: PivotTable): HTMLElement {
  const { rows, columns } = pivot.definition;
  const values = table.values;
  const depth = columns.length;
  const perColumn = Math.max(values.length, 1);
  const withValues = values.length > 1 || depth === 0;
  const made = element('thead', '');

  const corner = element('th', 'corner', rows.map((f) => f.column).join(' / ') || (depth ? (values[0] ?? '') : ''));
  corner.setAttribute('rowspan', String(depth + (withValues ? 1 : 0)));
  for (let level = 0; level < depth; level++) {
    const line = element('tr', '');
    if (level === 0) line.append(corner);
    for (let i = 0; i < table.columns.length; ) {
      const labels = table.columns[i];
      let end = i + 1;
      if (labels.length > level) {
        const outer = labels.slice(0, level + 1);
        while (end < table.columns.length && table.columns[end].length > level && starts(table.columns[end], outer)) {
          end++;
        }
        const last = level === labels.length - 1;
        const cell = element('th', last && labels.length < depth ? 'total' : '', shown(labels[level]));
        cell.setAttribute('colspan', String((end - i) * perColumn));
        line.append(cell);
      } else if (labels.length === level) {
        const cell = element('th', 'total', 'Total');
        cell.setAttribute('colspan', String(perColumn));
        cell.setAttribute('rowspan', String(depth - level));
        line.append(cell);
      }
      i = end;
    }
    made.append(line);
  }
  if (withValues) {
    const line = element('tr', '');
    if (depth === 0) line.append(corner);
    for (const labels of table.columns) {
      for (const value of values) line.append(element('th', labels.length < depth ? 'total' : '', value));
    }
    made.append(line);
  }
  return made;
}

function body(
  pivot: Pivot,
  table: PivotTable,
  folds: Set<string>,
  again: () => void,
  events: PivotEvents,
): HTMLElement {
  const { rows, columns } = pivot.definition;
  const formats = table.values.map((_, v) => {
    const numbers: number[] = [];
    for (const line of table.cells) {
      for (const cell of line) if (typeof cell[v] === 'number') numbers.push(cell[v] as number);
    }
    return formatter(numbers);
  });
  const made = element('tbody', '');
  let hidden: Label[] | null = null;
  for (const [r, labels] of table.rows.slice(0, MAX_LINES).entries()) {
    if (hidden && labels.length > hidden.length && starts(labels, hidden)) continue;
    hidden = null;
    const isTotal = labels.length === 0;
    const isGroup = !isTotal && labels.length < rows.length;
    const key = JSON.stringify(labels);
    if (folds.has(key)) hidden = labels;

    const line = element('tr', isTotal ? 'total' : isGroup ? 'group' : '');
    const name = element('th', '');
    name.setAttribute('scope', 'row');
    name.style.paddingLeft = `${14 + Math.max(0, labels.length - 1) * 18 + (rows.length > 1 && !isGroup && !isTotal ? 18 : 0)}px`;
    if (isGroup) {
      const toggle = element('button', 'fold', folds.has(key) ? '▸' : '▾');
      toggle.setAttribute('aria-expanded', String(!folds.has(key)));
      toggle.setAttribute('aria-label', `Details of ${shown(labels[labels.length - 1])}`);
      toggle.onclick = () => {
        if (!folds.delete(key)) folds.add(key);
        again();
      };
      name.append(toggle);
    }
    const label = isTotal ? (rows.length ? 'Total' : (table.values.length > 1 ? 'All rows' : (table.values[0] ?? 'All rows'))) : shown(labels[labels.length - 1]);
    name.append(element('span', labels[labels.length - 1] === null ? 'empty' : '', label));
    line.append(name);
    table.cells[r].forEach((cells, c) => {
      const path = table.columns[c];
      cells.forEach((value, v) => {
        const cell = element('td', path.length < columns.length ? 'total' : '');
        if (value !== null) {
          const text = typeof value === 'number' ? formats[v](value) : value;
          const open = element('button', '', text);
          open.title = `${typeof value === 'number' ? exact(value) : value}: show the rows`;
          open.onclick = () => events.open(labels, path, table.values[v]);
          cell.append(open);
        }
        line.append(cell);
      });
    });
    made.append(line);
  }
  return made;
}
