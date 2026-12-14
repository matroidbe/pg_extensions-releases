// The panel of a pivot: the sheet's columns, and where they go.

import type { By, Column, Definition, Field, Label, Pivot, Show } from './api';
import { element } from './dom';

type Place = 'rows' | 'columns' | 'values' | 'filters';

const PLACES: [Place, string, string][] = [
  ['rows', 'Rows', 'One line for each'],
  ['columns', 'Columns', 'Side by side'],
  ['values', 'Values', 'Numbers to show'],
  ['filters', 'Filter', 'Only some rows'],
];
const SHOWS: [Show, string][] = [
  ['sum', 'Sum'],
  ['average', 'Average'],
  ['count', 'Count'],
  ['min', 'Lowest'],
  ['max', 'Highest'],
];
const BYS: [By | '', string][] = [
  ['year', 'by year'],
  ['quarter', 'by quarter'],
  ['month', 'by month'],
  ['day', 'by day'],
  ['', 'exact'],
];

export interface FieldEvents {
  change(definition: Definition): void;
  /** Let the user choose which labels to keep. */
  choose(field: Field, chosen: Label[] | null): Promise<Label[] | null>;
}

const isNumber = (type: string) => /^(smallint|integer|bigint|numeric|real|double|money)/.test(type);
const isDate = (type: string) => /^(date|timestamp)/.test(type);

/** What is being dragged: a column, and where it was. */
let dragged: { column: string; from?: { place: Place; index: number } } | null = null;

export function fields(box: HTMLElement, pivot: Pivot, events: FieldEvents): void {
  const { definition, columns } = pivot;
  const typeOf = (name: string) => columns.find((c) => c.name === name)?.type ?? 'text';
  const copy = (): Definition => structuredClone(definition);

  /** Put a column somewhere, after taking it away from where it was. */
  async function put(column: string, place: Place, from?: { place: Place; index: number }, index?: number) {
    const next = copy();
    let at = index ?? next[place].length;
    let old: Partial<Field> = {};
    if (from) {
      [old] = next[from.place].splice(from.index, 1) as Field[];
      if (from.place === place) {
        const item = definition[place][from.index];
        if (from.index < at) at--;
        (next[place] as unknown[]).splice(at, 0, item);
        events.change(next);
        return;
      }
    }
    const type = typeOf(column);
    const by = isDate(type) ? { by: old.by ?? ('month' as By) } : {};
    if (place === 'values') {
      next.values.splice(at, 0, { column, show: isNumber(type) ? 'sum' : 'count' });
    } else if (place === 'filters') {
      const values = await events.choose({ column, ...by }, null);
      if (!values) return;
      next.filters.splice(at, 0, { column, ...by, values });
    } else {
      next[place].splice(at, 0, { column, ...by });
    }
    events.change(next);
  }

  const used = new Set([...definition.rows, ...definition.columns, ...definition.values, ...definition.filters].map((f) => f.column));
  const list = element('div', 'list');
  for (const column of columns) {
    const chip = element('button', `chip ${used.has(column.name) ? 'used' : ''}`);
    chip.append(element('span', 'sign', sign(column)), element('span', 'text', column.name));
    chip.title = `${column.name} (${column.type}). Click to add, or drag.`;
    chip.draggable = true;
    chip.ondragstart = (event) => start(event, { column: column.name });
    chip.ondragend = stop;
    chip.onclick = () => void put(column.name, isNumber(column.type) ? 'values' : 'rows');
    list.append(chip);
  }

  const head = element('div', 'head');
  head.append(element('span', 'badge calculated', 'Pivot'), element('p', '', `Live from sheet ${pivot.sheet}.`));
  const wells = PLACES.map(([place, title, text]) => well(place, title, text));

  function well(place: Place, title: string, text: string): HTMLElement {
    const made = element('section', 'well');
    made.dataset.place = place;
    const top = element('div', 'title');
    const add = document.createElement('select');
    add.setAttribute('aria-label', `Add to ${title}`);
    add.append(new Option('+', ''), ...columns.map((c) => new Option(c.name)));
    add.onchange = () => add.value && void put(add.value, place);
    top.append(element('h3', '', title), add);
    made.append(top);
    definition[place].forEach((field, index) => made.append(item(place, field, index)));
    if (definition[place].length === 0) made.append(element('p', 'note', text));
    if (place === 'rows' && definition.rows.length && definition.values.length) made.append(order());
    made.ondragover = (event) => {
      if (!dragged) return;
      event.preventDefault();
      made.classList.add('over');
    };
    made.ondragleave = (event) => {
      if (!made.contains(event.relatedTarget as Node)) made.classList.remove('over');
    };
    made.ondrop = (event) => {
      event.preventDefault();
      if (!dragged) return;
      const { column, from } = dragged;
      stop();
      // Before the item that it was dropped on
      const on = (event.target as HTMLElement).closest<HTMLElement>('.item');
      void put(column, place, from, on ? Number(on.dataset.index) : undefined);
    };
    return made;
  }

  function item(place: Place, field: Definition[Place][number], index: number): HTMLElement {
    const made = element('div', 'item');
    made.dataset.index = String(index);
    made.draggable = true;
    made.ondragstart = (event) => start(event, { column: field.column, from: { place, index } });
    made.ondragend = stop;
    made.append(element('span', 'text', field.column));
    const change = (edit: (next: Definition) => void) => {
      const next = copy();
      edit(next);
      events.change(next);
    };
    if (place === 'values') {
      const { show } = definition.values[index];
      const numbers = isNumber(typeOf(field.column));
      const dates = isDate(typeOf(field.column));
      const possible = SHOWS.filter(([s]) => numbers || s === 'count' || (dates && (s === 'min' || s === 'max')));
      made.append(
        choice(possible, show, `Show for ${field.column}`, (value) => change((d) => (d.values[index].show = value as Show))),
      );
    } else if (isDate(typeOf(field.column)) && place !== 'filters') {
      const { by } = definition[place][index];
      made.append(
        choice(BYS, by ?? '', `Group ${field.column}`, (value) =>
          change((d) => {
            if (value) d[place][index].by = value as By;
            else delete d[place][index].by;
          }),
        ),
      );
    } else if (place === 'filters') {
      const filter = definition.filters[index];
      const button = element('button', 'choose', `${filter.values.length} chosen`);
      button.onclick = async () => {
        const values = await events.choose(filter, filter.values);
        if (values) change((d) => (d.filters[index].values = values));
      };
      made.append(button);
    }
    const remove = element('button', 'remove', '×');
    remove.setAttribute('aria-label', `Remove ${field.column} from ${place}`);
    remove.onclick = () => change((d) => d[place].splice(index, 1));
    made.append(remove);
    return made;
  }

  function order(): HTMLElement {
    const label = element('label', 'order');
    const box = document.createElement('input');
    box.type = 'checkbox';
    box.checked = definition.sort === 'largest';
    box.onchange = () => events.change({ ...copy(), sort: box.checked ? 'largest' : 'label' });
    label.append(box, 'Largest first');
    return label;
  }

  const scroll = box.querySelector('.list')?.scrollTop ?? 0;
  box.replaceChildren(head, list, ...wells);
  list.scrollTop = scroll;
}

function start(event: DragEvent, what: NonNullable<typeof dragged>): void {
  dragged = what;
  event.dataTransfer!.effectAllowed = 'copyMove';
  event.dataTransfer!.setData('text/plain', what.column);
  event.stopPropagation();
}

function stop(): void {
  dragged = null;
  for (const over of document.querySelectorAll('.well.over')) over.classList.remove('over');
}

function sign(column: Column): string {
  if (isNumber(column.type)) return '#';
  return isDate(column.type) ? '◷' : column.type === 'boolean' ? '✓' : 'A';
}

function choice(options: [string, string][], value: string, label: string, change: (value: string) => void): HTMLElement {
  const made = document.createElement('select');
  made.setAttribute('aria-label', label);
  made.append(...options.map(([v, text]) => new Option(text, v, false, v === value)));
  made.onchange = () => change(made.value);
  return made;
}
