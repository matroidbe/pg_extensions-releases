// A chart, drawn in SVG from the numbers Postgres sends. Every label is set
// with textContent: names come from the data.

import type { Chart, ChartData } from './api';
import { element } from './dom';
import { exact, formatter } from './numbers';

/** The series colours in a fixed order, as in exported files. */
export const COLOURS = ['#257de0', '#f47230', '#00b894', '#f2a600', '#ee7fac', '#008a17', '#6a4ce2', '#ec4647'];
const OTHER = '#9ca3af';
const GRID = '#e5e7eb';
const AXIS = '#c2c2c2';
const SOFT = '#4b5563';
const SVG = 'http://www.w3.org/2000/svg';
const GAP = 2;
const BAR = 24;
/** Scatter dots: more colours cannot all be told apart from each other. */
const MAX_DOT_SERIES = 3;

type Point = (number | null)[];
interface Series {
  name: string;
  values: Point;
  colour: string;
}

/** Whether the numbers are shown as a table instead, by chart. */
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

const label = (labels: (string | number | null)[]) =>
  labels.map((l) => (l === null ? '(empty)' : typeof l === 'number' ? exact(l) : l)).join(' / ');

/** About 5 round numbers from low to high, with 0 among them. */
function ticks(low: number, high: number): number[] {
  if (low === high) [low, high] = low === 0 ? [0, 1] : [Math.min(0, low), Math.max(0, high)];
  const rough = (high - low) / 5;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * power).find((s) => s >= rough) ?? 10 * power;
  const found: number[] = [];
  for (let t = Math.floor(low / step) * step; t <= high + step * 1e-9; t += step) found.push(Number(t.toPrecision(12)));
  if (found[found.length - 1] < high) found.push(found[found.length - 1] + step);
  return found;
}

const compact = new Intl.NumberFormat('en', { notation: 'compact', maximumSignificantDigits: 3 });

/** Round numbers in full under 10,000, compact above; as many decimals as the step needs. */
function tickFormat(values: number[]): (n: number) => string {
  const largest = Math.max(...values.map(Math.abs));
  if (largest >= 10_000) return (n) => compact.format(n);
  const step = values.length > 1 ? Math.abs(values[1] - values[0]) : 1;
  const decimals = String(Number(step.toPrecision(6))).split('.')[1] ?? '';
  const digits = Math.min(10, decimals.length);
  const format = new Intl.NumberFormat('en', { minimumFractionDigits: digits, maximumFractionDigits: digits });
  return (n) => format.format(n);
}

/** Text that fits in about `width` pixels. */
function cut(content: string, width: number): string {
  const most = Math.max(3, Math.floor(width / 6.6));
  return content.length > most ? `${content.slice(0, most - 1)}…` : content;
}

/** A bar from the baseline, with a rounded end at the value only. */
function bar(x: number, y: number, width: number, height: number, end: 'top' | 'bottom' | 'left' | 'right' | 'none'): string {
  const r = end === 'none' ? 0 : Math.min(4, width / 2, height / 2);
  const [x2, y2] = [x + width, y + height];
  switch (end) {
    case 'top':
      return `M${x},${y2}V${y + r}Q${x},${y} ${x + r},${y}H${x2 - r}Q${x2},${y} ${x2},${y + r}V${y2}Z`;
    case 'bottom':
      return `M${x},${y}V${y2 - r}Q${x},${y2} ${x + r},${y2}H${x2 - r}Q${x2},${y2} ${x2},${y2 - r}V${y}Z`;
    case 'right':
      return `M${x},${y}H${x2 - r}Q${x2},${y} ${x2},${y + r}V${y2 - r}Q${x2},${y2} ${x2 - r},${y2}H${x}Z`;
    case 'left':
      return `M${x2},${y}H${x + r}Q${x},${y} ${x},${y + r}V${y2 - r}Q${x},${y2} ${x + r},${y2}H${x2}Z`;
    default:
      return `M${x},${y}H${x2}V${y2}H${x}Z`;
  }
}

/** Draw a chart, or its numbers as a table. Redraws when the box resizes. */
export function render(box: HTMLElement, chart: Chart): void {
  const { data } = chart;
  observe(box, () => render(box, chart));
  if (!data) {
    box.replaceChildren(hint('This chart cannot be drawn', chart.problem ?? ''));
    return;
  }
  if (data.series.length === 0 || data.categories.length === 0) {
    box.replaceChildren(hint('Nothing to draw yet', chart.definition.pivot
      ? `Pivot ${chart.definition.pivot} has no numbers. Give it a value and rows.`
      : 'Choose the columns with the numbers on the right.'));
    return;
  }
  const notes: string[] = [];
  const most = data.kind === 'scatter' ? MAX_DOT_SERIES : COLOURS.length;
  const series: Series[] = data.series.slice(0, most).map((s, i) => ({ ...s, colour: COLOURS[i] }));
  if (data.series.length > most) {
    notes.push(`The first ${most} of ${data.series.length} series are drawn; all are in the numbers.`);
  }

  const head = element('div', 'head');
  const title = element('h2', '', data.title ?? '');
  const toggle = element('button', 'toggle', asTable.has(chart.name) ? 'Show chart' : 'Show numbers');
  toggle.onclick = () => {
    if (asTable.has(chart.name)) asTable.delete(chart.name);
    else asTable.add(chart.name);
    render(box, chart);
  };
  head.append(title, toggle);
  const figure = element('div', 'figure');
  const parts: HTMLElement[] = [head];
  if (asTable.has(chart.name)) {
    figure.append(table(data));
    parts.push(figure);
  } else {
    const legend = keys(data, series);
    if (legend) parts.push(legend);
    parts.push(figure);
  }
  const foot = element('p', 'note', notes.join(' '));
  parts.push(foot);
  box.replaceChildren(...parts);
  if (asTable.has(chart.name)) return;

  const width = Math.max(360, figure.clientWidth);
  const height = Math.max(260, figure.clientHeight);
  const drawing = svg('svg', { width, height, viewBox: `0 0 ${width} ${height}`, role: 'img' });
  drawing.setAttribute('aria-label', data.title ?? `${data.kind} chart of ${series.map((s) => s.name).join(', ')}`);
  const tip = element('div', 'tip');
  tip.hidden = true;
  figure.append(drawing, tip);
  const show = (x: number, y: number, heading: string, rows: [string, string, string][]) => {
    tip.replaceChildren(element('div', 'what', heading));
    for (const [colour, value, name] of rows) {
      const row = element('div', 'row');
      const key = element('i', '');
      key.style.background = colour;
      row.append(key, element('b', '', value), element('span', '', name));
      tip.append(row);
    }
    tip.hidden = false;
    const left = Math.min(x + 14, width - tip.offsetWidth - 4);
    tip.style.left = `${Math.max(4, left)}px`;
    tip.style.top = `${Math.max(4, y - tip.offsetHeight - 10)}px`;
  };
  const hide = () => (tip.hidden = true);
  const draw = data.kind === 'pie' ? pie : data.kind === 'scatter' ? scatter : axes;
  draw({ data, series, svg: drawing, width, height, show, hide, notes });
  foot.textContent = notes.join(' ');
}

const observed = new WeakMap<HTMLElement, { observer: ResizeObserver; redraw: () => void }>();

function observe(box: HTMLElement, redraw: () => void): void {
  const known = observed.get(box);
  if (known) {
    known.redraw = redraw;
    return;
  }
  let width = box.clientWidth;
  let height = box.clientHeight;
  const entry = {
    redraw,
    observer: new ResizeObserver(() => {
      if (box.hidden || (box.clientWidth === width && box.clientHeight === height)) return;
      [width, height] = [box.clientWidth, box.clientHeight];
      entry.redraw();
    }),
  };
  entry.observer.observe(box);
  observed.set(box, entry);
}

function hint(title: string, content: string): HTMLElement {
  const made = element('div', 'hint');
  made.append(element('h2', '', title), element('p', '', content));
  return made;
}

/** The legend: for two or more series, or the slices of a pie. */
function keys(data: ChartData, series: Series[]): HTMLElement | null {
  const items: [string, string][] =
    data.kind === 'pie' ? [] : series.length > 1 ? series.map((s) => [s.colour, s.name]) : [];
  if (items.length === 0) return null;
  const made = element('ul', 'legend');
  for (const [colour, name] of items) {
    const item = element('li', data.kind === 'line' ? 'line' : data.kind === 'scatter' ? 'dot' : '');
    const key = element('i', '');
    key.style.background = colour;
    item.append(key, element('span', '', name));
    made.append(item);
  }
  return made;
}

/** The numbers, for reading them exactly and for those who cannot see colour. */
function table(data: ChartData): HTMLElement {
  const made = element('table', 'numbers') as HTMLTableElement;
  const head = made.createTHead().insertRow();
  head.append(element('th', '', data.x_title ?? ''), ...data.series.map((s) => element('th', '', s.name)));
  const body = made.createTBody();
  const formats = data.series.map((s) => formatter(s.values.filter((v): v is number => v !== null)));
  data.categories.forEach((labels, i) => {
    const row = body.insertRow();
    row.append(element('th', '', label(labels)));
    data.series.forEach((s, j) => {
      const value = s.values[i];
      row.append(element('td', '', value === null || value === undefined ? '' : formats[j](value)));
    });
  });
  const wrap = element('div', 'scroll');
  wrap.append(made);
  return wrap;
}

interface Canvas {
  data: ChartData;
  series: Series[];
  svg: SVGElement;
  width: number;
  height: number;
  show(x: number, y: number, heading: string, rows: [string, string, string][]): void;
  hide(): void;
  notes: string[];
}

/** Column, bar, line and area charts: categories along one axis. */
function axes(c: Canvas): void {
  const { data, series, svg: root, width, height } = c;
  const across = data.kind === 'bar';
  const names = data.categories.map(label);
  const count = names.length;
  // The range of the values, stacked or not
  let [low, high] = [0, 0];
  for (let i = 0; i < count; i++) {
    let [up, down] = [0, 0];
    for (const s of series) {
      const v = s.values[i] ?? 0;
      if (data.stacked) {
        if (v >= 0) up += v;
        else down += v;
      } else {
        [up, down] = [Math.max(up, v), Math.min(down, v)];
      }
    }
    [low, high] = [Math.min(low, down), Math.max(high, up)];
  }
  const marks = ticks(low, high);
  const format = tickFormat(marks);
  [low, high] = [marks[0], marks[marks.length - 1]];

  // Room for the labels
  const longest = Math.max(...names.map((n) => n.length));
  const tickWidth = Math.max(...marks.map((m) => format(m).length)) * 7 + 12;
  const left = (across ? Math.min(170, longest * 6.6 + 14) : tickWidth) + (data.y_title && !across ? 18 : 0) + (data.x_title && across ? 18 : 0);
  const bottom = 30 + ((across ? data.y_title : data.x_title) ? 20 : 0);
  const plot = { x: left, y: 12, w: width - left - 18, h: height - 12 - bottom };
  const band = (across ? plot.h : plot.w) / count;
  const value = (v: number) =>
    across ? plot.x + ((v - low) / (high - low)) * plot.w : plot.y + plot.h - ((v - low) / (high - low)) * plot.h;
  const zero = value(0);

  // Grid and value labels
  const grid = svg('g', {}, root);
  for (const m of marks) {
    const at = value(m);
    if (across) {
      svg('line', { x1: at, x2: at, y1: plot.y, y2: plot.y + plot.h, stroke: m === 0 ? AXIS : GRID }, grid);
      text(format(m), { x: at, y: plot.y + plot.h + 18, 'text-anchor': 'middle' }, grid);
    } else {
      svg('line', { x1: plot.x, x2: plot.x + plot.w, y1: at, y2: at, stroke: m === 0 ? AXIS : GRID }, grid);
      text(format(m), { x: plot.x - 8, y: at + 4, 'text-anchor': 'end' }, grid);
    }
  }
  // Category labels, as many as fit
  const room = across ? 18 : Math.min(160, Math.max(...names.map((n) => n.length)) * 6.6 + 10);
  const every = Math.max(1, Math.ceil(room / band));
  names.forEach((name, i) => {
    if (i % every) return;
    const middle = (across ? plot.y : plot.x) + band * (i + 0.5);
    if (across) text(cut(name, left - 14), { x: plot.x - 8, y: middle + 4, 'text-anchor': 'end' }, grid);
    else {
      const shown = cut(name, band * every - 6);
      // Kept inside the drawing at both ends
      const half = shown.length * 3.3;
      const anchor = middle + half > width - 2 ? 'end' : middle - half < 2 ? 'start' : 'middle';
      const x = anchor === 'end' ? width - 2 : anchor === 'start' ? 2 : middle;
      text(shown, { x, y: plot.y + plot.h + 18, 'text-anchor': anchor }, grid);
    }
  });
  // Axis titles
  const categoryTitle = data.x_title;
  const valueTitle = data.y_title;
  if (across) {
    if (valueTitle) text(valueTitle, { x: plot.x + plot.w / 2, y: height - 6, 'text-anchor': 'middle' }, grid);
    if (categoryTitle) {
      const t = text(categoryTitle, { x: 12, y: plot.y + plot.h / 2, 'text-anchor': 'middle' }, grid);
      t.setAttribute('transform', `rotate(-90 12 ${plot.y + plot.h / 2})`);
    }
  } else {
    if (categoryTitle) text(categoryTitle, { x: plot.x + plot.w / 2, y: height - 6, 'text-anchor': 'middle' }, grid);
    if (valueTitle) {
      const t = text(valueTitle, { x: 12, y: plot.y + plot.h / 2, 'text-anchor': 'middle' }, grid);
      t.setAttribute('transform', `rotate(-90 12 ${plot.y + plot.h / 2})`);
    }
  }

  const formats = series.map((s) => formatter(s.values.filter((v): v is number => v !== null)));
  const readout = (i: number): [string, string, string][] =>
    series.map((s, j) => [s.colour, s.values[i] === null ? '–' : formats[j](s.values[i]!), s.name]);
  const marksGroup = svg('g', {}, root);

  if (data.kind === 'column' || data.kind === 'bar') {
    const k = data.stacked ? 1 : series.length;
    const thick = Math.max(1, Math.min(BAR, (band * 0.72 - GAP * (k - 1)) / k));
    const group = thick * k + GAP * (k - 1);
    for (let i = 0; i < count; i++) {
      const start = (across ? plot.y : plot.x) + band * i + (band - group) / 2;
      let [up, down] = [0, 0];
      const parts: { s: number; from: number; to: number; outer: boolean }[] = [];
      series.forEach((s, j) => {
        const v = s.values[i];
        if (v === null || v === 0) return;
        if (data.stacked) {
          const from = v > 0 ? up : down;
          if (v > 0) up += v;
          else down += v;
          parts.push({ s: j, from, to: from + v, outer: false });
        } else {
          parts.push({ s: j, from: 0, to: v, outer: true });
        }
      });
      if (data.stacked) {
        // The last part on each side carries the rounded end
        const lastUp = parts.filter((p) => p.to > p.from).pop();
        const lastDown = parts.filter((p) => p.to < p.from).pop();
        for (const p of parts) p.outer = p === lastUp || p === lastDown;
      }
      for (const p of parts) {
        const slot = data.stacked ? 0 : p.s;
        const offset = start + slot * (thick + GAP);
        let [a, b] = [value(p.from), value(p.to)];
        // The surface gap between stacked parts
        if (data.stacked && p.from !== 0) a += (b > a ? 1 : -1) * GAP;
        const [lo, hi] = [Math.min(a, b), Math.max(a, b)];
        if (hi - lo < 0.5) continue;
        const positive = p.to > p.from;
        const end = !p.outer ? 'none' : across ? (positive ? 'right' : 'left') : positive ? 'top' : 'bottom';
        const d = across ? bar(lo, offset, hi - lo, thick, end) : bar(offset, lo, thick, hi - lo, end);
        const shape = svg('path', { d, fill: series[p.s].colour, class: 'mark', tabindex: 0 }, marksGroup);
        const tell = () => {
          const box = shape.getBoundingClientRect();
          const frame = root.getBoundingClientRect();
          c.show(box.left - frame.left + box.width / 2, box.top - frame.top, names[i], [readout(i)[p.s]]);
        };
        shape.addEventListener('pointerenter', tell);
        shape.addEventListener('focus', tell);
        shape.addEventListener('pointerleave', c.hide);
        shape.addEventListener('blur', c.hide);
      }
    }
    return;
  }

  // Lines and areas: a point in the middle of each band
  const x = (i: number) => plot.x + band * (i + 0.5);
  const base = new Array<number>(count).fill(0);
  series.forEach((s) => {
    const tops = s.values.map((v, i) => (data.stacked ? base[i] + (v ?? 0) : v));
    // Runs of points without a gap
    const pieces: number[][] = [[]];
    tops.forEach((v, i) => {
      if (v === null) pieces.push([]);
      else pieces[pieces.length - 1].push(i);
    });
    const at = (i: number) => `${x(i)},${value(tops[i]!)}`;
    for (const piece of pieces.filter((p) => p.length)) {
      if (data.kind === 'area') {
        const under = data.stacked
          ? [...piece].reverse().map((i) => `${x(i)},${value(base[i])}`)
          : [`${x(piece[piece.length - 1])},${zero}`, `${x(piece[0])},${zero}`];
        const d = `M${[...piece.map(at), ...under].join('L')}Z`;
        svg('path', { d, fill: s.colour, 'fill-opacity': 0.12 }, marksGroup);
      }
      if (piece.length === 1) {
        const i = piece[0];
        svg('circle', { cx: x(i), cy: value(tops[i]!), r: 4, fill: s.colour, stroke: '#fff', 'stroke-width': 2 }, marksGroup);
      } else {
        const d = `M${piece.map(at).join('L')}`;
        svg('path', { d, fill: 'none', stroke: s.colour, 'stroke-width': 2, 'stroke-linejoin': 'round', 'stroke-linecap': 'round' }, marksGroup);
      }
    }
    if (data.stacked) tops.forEach((v, i) => (base[i] = v ?? base[i]));
  });

  // The crosshair finds the nearest category
  const cross = svg('line', { y1: plot.y, y2: plot.y + plot.h, stroke: AXIS, visibility: 'hidden' }, root);
  const dots = svg('g', {}, root);
  const layer = svg('rect', { x: plot.x, y: plot.y, width: plot.w, height: plot.h, fill: 'transparent' }, root);
  const stackedTops = (i: number) => {
    let sum = 0;
    return series.map((s) => (data.stacked ? (sum += s.values[i] ?? 0) : s.values[i]));
  };
  layer.addEventListener('pointermove', (event) => {
    const frame = root.getBoundingClientRect();
    const px = (event as PointerEvent).clientX - frame.left;
    const i = Math.max(0, Math.min(count - 1, Math.floor((px - plot.x) / band)));
    cross.setAttribute('x1', String(x(i)));
    cross.setAttribute('x2', String(x(i)));
    cross.setAttribute('visibility', 'visible');
    dots.replaceChildren();
    const tops = stackedTops(i);
    series.forEach((s, j) => {
      const v = tops[j];
      if (v !== null && s.values[i] !== null) {
        svg('circle', { cx: x(i), cy: value(v), r: 4, fill: s.colour, stroke: '#fff', 'stroke-width': 2 }, dots);
      }
    });
    const highest = Math.min(...tops.filter((v): v is number => v !== null).map(value), plot.y + plot.h);
    c.show(x(i), highest, names[i], readout(i));
  });
  layer.addEventListener('pointerleave', () => {
    cross.setAttribute('visibility', 'hidden');
    dots.replaceChildren();
    c.hide();
  });
}

/** A pie of the first series. More than eight slices: the smallest together. */
function pie(c: Canvas): void {
  const { data, svg: root, width, height } = c;
  const first = c.series[0];
  let slices = data.categories
    .map((labels, i) => ({ name: label(labels), value: first.values[i] ?? 0, colour: '' }))
    .filter((s) => s.value > 0);
  const skipped = data.categories.length - slices.length;
  if (skipped) c.notes.push(`${skipped} empty, zero or negative value(s) are not in the pie.`);
  if (data.series.length > 1) c.notes.push(`A pie shows one series: ${first.name}.`);
  if (slices.length > COLOURS.length) {
    const kept = [...slices].sort((a, b) => b.value - a.value).slice(0, COLOURS.length - 1);
    const rest = slices.filter((s) => !kept.includes(s));
    slices = [...slices.filter((s) => kept.includes(s)), { name: `Other (${rest.length})`, value: rest.reduce((t, s) => t + s.value, 0), colour: OTHER }];
  }
  slices.forEach((s, i) => (s.colour ||= COLOURS[i]));
  const total = slices.reduce((t, s) => t + s.value, 0);
  const format = formatter(slices.map((s) => s.value));
  const share = new Intl.NumberFormat('en', { style: 'percent', maximumFractionDigits: 1 });
  const legendWidth = Math.min(260, width * 0.4);
  const r = Math.max(40, Math.min((width - legendWidth) / 2, height / 2) - 14);
  const [cx, cy] = [(width - legendWidth) / 2, height / 2];
  let angle = -Math.PI / 2;
  slices.forEach((s, i) => {
    const turn = (s.value / total) * Math.PI * 2;
    const [a, b] = [angle, angle + turn];
    angle = b;
    const point = (t: number) => `${cx + r * Math.cos(t)},${cy + r * Math.sin(t)}`;
    const d = slices.length === 1
      ? `M${cx - r},${cy}A${r},${r} 0 1 1 ${cx + r},${cy}A${r},${r} 0 1 1 ${cx - r},${cy}Z`
      : `M${cx},${cy}L${point(a)}A${r},${r} 0 ${turn > Math.PI ? 1 : 0} 1 ${point(b)}Z`;
    // The white edge is the gap between slices
    const shape = svg('path', { d, fill: s.colour, stroke: '#fff', 'stroke-width': GAP, class: 'mark', tabindex: 0 }, root);
    const middle = (a + b) / 2;
    const tell = () => c.show(cx + (r / 2) * Math.cos(middle), cy + (r / 2) * Math.sin(middle), s.name, [[s.colour, format(s.value), share.format(s.value / total)]]);
    shape.addEventListener('pointerenter', tell);
    shape.addEventListener('focus', tell);
    shape.addEventListener('pointerleave', c.hide);
    shape.addEventListener('blur', c.hide);
    // The legend beside it names every slice
    const y = cy - (slices.length * 22) / 2 + i * 22 + 11;
    const lx = width - legendWidth + 8;
    svg('rect', { x: lx, y: y - 6, width: 12, height: 12, rx: 3, fill: s.colour }, root);
    text(cut(s.name, legendWidth - 80), { x: lx + 20, y: y + 4, fill: '#111827', 'font-size': 12.5 }, root);
    text(share.format(s.value / total), { x: width - 6, y: y + 4, 'text-anchor': 'end', 'font-size': 12.5 }, root);
  });
}

/** Dots: x and y are both numbers, or dates along x. */
function scatter(c: Canvas): void {
  const { data, series, svg: root, width, height } = c;
  const isDate = data.categories.some(([v]) => typeof v === 'string');
  const xs = data.categories.map(([v]) => (typeof v === 'number' ? v : typeof v === 'string' ? Date.parse(v) : null));
  const known = (list: Point) => list.filter((v): v is number => v !== null && !Number.isNaN(v));
  const allX = known(xs);
  const allY = series.flatMap((s) => known(s.values));
  if (!allX.length || !allY.length) {
    c.notes.push('There are no points with both numbers.');
    return;
  }
  const xMarks = isDate ? [] : ticks(Math.min(...allX), Math.max(...allX));
  const yMarks = ticks(Math.min(...allY), Math.max(...allY));
  const [xLow, xHigh] = isDate ? [Math.min(...allX), Math.max(...allX) || 1] : [xMarks[0], xMarks[xMarks.length - 1]];
  const [yLow, yHigh] = [yMarks[0], yMarks[yMarks.length - 1]];
  const yFormat = tickFormat(yMarks);
  const left = Math.max(...yMarks.map((m) => yFormat(m).length)) * 7 + 14 + (data.y_title ? 18 : 0);
  const bottom = 30 + (data.x_title ? 20 : 0);
  const plot = { x: left, y: 12, w: width - left - 24, h: height - 12 - bottom };
  const px = (v: number) => plot.x + (xHigh === xLow ? 0.5 : (v - xLow) / (xHigh - xLow)) * plot.w;
  const py = (v: number) => plot.y + plot.h - ((v - yLow) / (yHigh - yLow)) * plot.h;
  const grid = svg('g', {}, root);
  for (const m of yMarks) {
    svg('line', { x1: plot.x, x2: plot.x + plot.w, y1: py(m), y2: py(m), stroke: m === 0 ? AXIS : GRID }, grid);
    text(yFormat(m), { x: plot.x - 8, y: py(m) + 4, 'text-anchor': 'end' }, grid);
  }
  const dateText = (ms: number) => new Date(ms).toISOString().slice(0, 10);
  const xLabels: [number, string][] = isDate
    ? [0, 0.25, 0.5, 0.75, 1].map((f) => [xLow + f * (xHigh - xLow), dateText(xLow + f * (xHigh - xLow))])
    : xMarks.map((m) => [m, tickFormat(xMarks)(m)]);
  for (const [v, name] of xLabels) {
    svg('line', { x1: px(v), x2: px(v), y1: plot.y, y2: plot.y + plot.h, stroke: GRID }, grid);
    text(name, { x: px(v), y: plot.y + plot.h + 18, 'text-anchor': 'middle' }, grid);
  }
  if (data.x_title) text(data.x_title, { x: plot.x + plot.w / 2, y: height - 6, 'text-anchor': 'middle' }, grid);
  if (data.y_title) {
    const t = text(data.y_title, { x: 12, y: plot.y + plot.h / 2, 'text-anchor': 'middle' }, grid);
    t.setAttribute('transform', `rotate(-90 12 ${plot.y + plot.h / 2})`);
  }
  const xFormat = isDate ? dateText : formatter(allX);
  series.forEach((s) => {
    const yFormat = formatter(known(s.values));
    s.values.forEach((v, i) => {
      const x = xs[i];
      if (v === null || x === null || Number.isNaN(x)) return;
      const [cx, cy] = [px(x), py(v)];
      svg('circle', { cx, cy, r: 4, fill: s.colour, stroke: '#fff', 'stroke-width': 2 }, root);
      // Bigger than the dot, so that it is easy to point at
      const hit = svg('circle', { cx, cy, r: 12, fill: 'transparent', tabindex: 0 }, root);
      const tell = () => c.show(cx, cy, `${data.x_title ?? 'x'} ${xFormat(x)}`, [[s.colour, yFormat(v), s.name]]);
      hit.addEventListener('pointerenter', tell);
      hit.addEventListener('focus', tell);
      hit.addEventListener('pointerleave', c.hide);
      hit.addEventListener('blur', c.hide);
    });
  });
}
