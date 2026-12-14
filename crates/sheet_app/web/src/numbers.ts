// How numbers look. Only the look: the values stay exact.

import { type Column, type Line, type Value, DIST } from './api';

/** Names of columns whose numbers are codes, not amounts. */
const CODE = /(^|[^a-z])(id|no|nr|year|jaar|code|zip|number|nummer)([^a-z]|$)/i;

/** A number format for a column, from the numbers in it. */
export function pattern(column: Column, index: number, rows: Line[]): string | null {
  let decimals = 0;
  let found = false;
  let largest = 0;
  for (let i = 0; i < Math.min(rows.length, 1000); i++) {
    const value = rows[i].values[index];
    if (typeof value !== 'number') continue;
    found = true;
    if (value !== 0 && (Math.abs(value) < 1e-4 || Math.abs(value) >= 1e15)) return null;
    largest = Math.max(largest, Math.abs(value));
    const text = String(value);
    const dot = text.indexOf('.');
    if (dot >= 0) decimals = Math.max(decimals, text.length - dot - 1);
  }
  if (column.type === DIST) {
    // A mean of draws: an estimate, marked so
    return found ? `"≈ "#,##0${largest >= 100 ? '' : '.00'}` : null;
  }
  if (!found || (decimals === 0 && CODE.test(column.name))) return null;
  if (decimals === 0) return '#,##0';
  // The same number of decimals in every row, so that the digits line up
  const shown = decimals <= 3 ? Math.max(decimals, 2) : largest >= 100 ? 2 : largest >= 0.1 ? 4 : 6;
  return `#,##0.${'0'.repeat(shown)}`;
}

const compact = new Intl.NumberFormat('en', { notation: 'compact', maximumSignificantDigits: 4 });
const full = new Intl.NumberFormat('en', { maximumSignificantDigits: 15 });
const short = new Intl.NumberFormat('en', { maximumFractionDigits: 2 });
const small = new Intl.NumberFormat('en', { maximumSignificantDigits: 3 });

/** For a headline: 1.284M */
export const headline = (n: number): string =>
  Math.abs(n) >= 1e6 ? compact.format(n) : figure(n);
/** For a list: 1,284,003.5 */
export const figure = (n: number): string =>
  n !== 0 && Math.abs(n) < 0.01 ? small.format(n) : Math.abs(n) >= 1e15 ? compact.format(n) : short.format(n);
export const exact = (n: number): string => full.format(n);

const whole = new Intl.NumberFormat('en', { maximumFractionDigits: 0 });
/** For a result of a simulation, whose cents are noise: 12.56M, 448, 0.123 */
export const estimate = (n: number): string =>
  Math.abs(n) >= 1e6 ? compact.format(n) : rounded(n);
/** The same, in a table, where digits should line up: 12,558,173, 448, 0.123 */
export const rounded = (n: number): string =>
  Math.abs(n) >= 100 ? whole.format(n) : n === 0 ? '0' : small.format(n);

/** One format for all numbers that belong together, so that they line up. */
export function formatter(numbers: number[]): (n: number) => string {
  let largest = 0;
  let whole = true;
  for (const n of numbers) {
    largest = Math.max(largest, Math.abs(n));
    // 0.1 + 0.2 and the like should not add digits
    whole &&= Math.abs(n - Math.round(n)) < 1e-9 * Math.max(1, Math.abs(n));
  }
  const digits = whole ? 0 : largest >= 1 ? 2 : largest >= 0.1 ? 4 : 6;
  const format = new Intl.NumberFormat('en', { minimumFractionDigits: digits, maximumFractionDigits: digits });
  return (n) => (Math.abs(n) >= 1e15 ? compact.format(n) : format.format(n));
}

/** Sum, average and so on of selected cells. */
export function summary(values: Value[]): [string, string][] {
  const numbers = values.filter((v): v is number => typeof v === 'number');
  const filled = values.filter((v) => v !== null).length;
  if (numbers.length === 0) return [['Count', figure(filled)]];
  let [sum, min, max] = [0, Infinity, -Infinity];
  for (const n of numbers) {
    sum += n;
    if (n < min) min = n;
    if (n > max) max = n;
  }
  return [
    ['Sum', figure(sum)],
    ['Average', figure(sum / numbers.length)],
    ['Min', figure(min)],
    ['Max', figure(max)],
    ['Count', figure(filled)],
  ];
}
