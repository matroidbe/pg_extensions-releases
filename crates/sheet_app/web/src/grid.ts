// The spreadsheet. It shows values; Postgres calculates them.
//
// Every change a user makes ends up as one of Univer's "mutations". This file
// stops all of them, and passes the ones to input cells on as edits. The grid
// changes only when Postgres has answered.

import { UniverSheetsCorePreset } from '@univerjs/preset-sheets-core';
import enUS from '@univerjs/preset-sheets-core/locales/en-US';
import '@univerjs/preset-sheets-core/lib/index.css';
import { createUniver, type FUniver, greenTheme, LocaleType, mergeLocales } from '@univerjs/presets';

import type { Edit, Line, Sheet, Value } from './api';
import { pattern } from './numbers';

const PAGE = 'page';
const SET_VALUES = 'sheet.mutation.set-range-values';

/** Changes that are not to the content, such as a column's width. */
const HARMLESS = new Set([
  'sheet.mutation.set-worksheet-col-width',
  'sheet.mutation.set-worksheet-row-height',
  'sheet.mutation.set-worksheet-row-auto-height',
  'sheet.mutation.set-worksheet-row-is-auto-height',
  'sheet.mutation.set-worksheet-default-style',
]);

export interface Range {
  startRow: number;
  endRow: number;
  startColumn: number;
  endColumn: number;
}

export interface GridEvents {
  select(range: Range): void;
  edit(edits: Edit[]): void;
  refuse(reason: string): void;
}

export class Grid {
  private api: FUniver | null = null;
  private sheet: Sheet | null = null;
  /** Set while the grid itself changes cells. */
  private own = false;
  private rowOf = new Map<string, number>();
  /** Each workbook gets a new id: Univer keeps some state of a removed one. */
  private book = 0;

  constructor(
    private container: string,
    private events: GridEvents,
  ) {}

  show(sheet: Sheet, cell: { row: number; column: number }): void {
    this.sheet = sheet;
    this.rowOf = new Map(sheet.rows.map((line, i) => [line.id, i + 1]));
    const api = this.api ?? this.start();
    this.own = true;
    try {
      if (this.book > 0) api.disposeUnit(this.bookId());
      this.book += 1;
      this.formats = sheet.columns.map((c, i) => pattern(c, i, sheet.rows));
      const columnData = Object.fromEntries(
        sheet.columns.map((_, i) => [i, { w: this.width(sheet, i) }]),
      );
      // For the end-to-end test: the cells are on a canvas
      const widths = sheet.columns.map((_, i) => columnData[i].w);
      document.getElementById(this.container)!.dataset.widths = JSON.stringify(widths);
      const cellData: Record<number, Record<number, object>> = {
        0: Object.fromEntries(sheet.columns.map((c, i) => [i, { v: c.name, t: 1, s: `h-${c.kind}${isNumber(sheet, i) ? '-n' : ''}` }])),
      };
      sheet.rows.forEach((line, i) => (cellData[i + 1] = this.cells(line)));
      api.createWorkbook({
        id: this.bookId(),
        name: sheet.name,
        styles: this.styles(sheet),
        sheetOrder: [PAGE],
        sheets: {
          [PAGE]: {
            id: PAGE,
            name: sheet.name,
            rowCount: sheet.rows.length + 1,
            columnCount: sheet.columns.length,
            cellData,
            columnData,
            defaultRowHeight: 30,
            rowHeader: { width: 52 },
            columnHeader: { height: 24 },
            gridlinesColor: '#eceff1',
            freeze: { xSplit: 0, ySplit: 1, startRow: 1, startColumn: 0 },
          },
        },
      } as Parameters<FUniver['createWorkbook']>[0]);
      const row = Math.min(cell.row, sheet.rows.length);
      const page = api.getActiveWorkbook()?.getActiveSheet();
      page?.getRange(row, cell.column).activate();
      // Univer attaches its scroll controller to a new workbook a moment later,
      // and not at all while the grid is hidden: scrolling before that fails
      // inside Univer ("Cannot find … registered by any injector"). The cell
      // is selected either way; only the scroll position is lost.
      const book = this.book;
      requestAnimationFrame(() => {
        if (this.book !== book) return;
        try {
          page?.scrollToCell(Math.max(1, row - 8), 0);
        } catch {
          // Not ready: the sheet stays at its top
        }
      });
    } finally {
      this.own = false;
    }
  }

  /** Show rows as Postgres has them now. */
  update(lines: Line[]): void {
    const cellValue: Record<number, Record<number, object>> = {};
    for (const line of lines) {
      const row = this.rowOf.get(line.id);
      if (row === undefined || !this.sheet) continue;
      this.sheet.rows[row - 1] = line;
      cellValue[row] = this.cells(line);
    }
    this.own = true;
    try {
      this.api?.syncExecuteCommand(SET_VALUES, {
        unitId: this.bookId(),
        subUnitId: PAGE,
        cellValue,
      });
    } finally {
      this.own = false;
    }
  }

  /** Number format per column. */
  private formats: (string | null)[] = [];

  private styles(sheet: Sheet): Record<string, object> {
    const base = { ff: FONT, fs: 11, vt: 2, pd: { l: 8, r: 8 } };
    const styles: Record<string, object> = {};
    const heads = { source: '#374151', input: '#374151', calculated: '#047857' };
    for (const [kind, rgb] of Object.entries(heads)) {
      const bg = { rgb: kind === 'calculated' ? '#d1fae5' : '#e5e9ee' };
      styles[`h-${kind}`] = { ...base, bl: 1, cl: { rgb }, bg, ht: 1 };
      styles[`h-${kind}-n`] = { ...base, bl: 1, cl: { rgb }, bg, ht: 3 };
    }
    sheet.columns.forEach((column, i) => {
      const looks = {
        source: { cl: { rgb: '#4b5563' }, bg: { rgb: '#f8f9fa' } },
        input: { cl: { rgb: '#111827' } },
        calculated: { cl: { rgb: '#065f46' }, bg: { rgb: '#f3fcf8' } },
      };
      const format = this.formats[i];
      styles[`c${i}`] = {
        ...base,
        ...looks[column.kind],
        ...(format ? { n: { pattern: format } } : {}),
      };
    });
    return styles;
  }

  /** Wide enough for the name and for what the first rows hold. */
  private width(sheet: Sheet, column: number): number {
    let longest = sheet.columns[column].name.length + 1;
    for (const line of sheet.rows.slice(0, 200)) {
      const value = line.values[column];
      const text = typeof value === 'number' ? value.toLocaleString('en') : plain(value);
      longest = Math.max(longest, Math.min(text.length, 40));
    }
    return Math.min(300, Math.max(96, 26 + longest * 8));
  }

  /** The shown values in a range. */
  values(range: Range): Value[] {
    const found: Value[] = [];
    for (let row = Math.max(1, range.startRow); row <= range.endRow; row++) {
      const line = this.sheet?.rows[row - 1];
      if (line) found.push(...line.values.slice(range.startColumn, range.endColumn + 1));
    }
    return found;
  }

  private bookId = () => `book-${this.book}`;

  private cells(line: Line): Record<number, object> {
    const columns = this.sheet?.columns ?? [];
    return Object.fromEntries(
      columns.map((_, i) => [i, { ...content(line.values[i]), s: `c${i}` }]),
    );
  }

  private start(): FUniver {
    const { univerAPI: api } = createUniver({
      locale: LocaleType.EN_US,
      theme: greenTheme,
      locales: { [LocaleType.EN_US]: mergeLocales(enUS) },
      presets: [
        UniverSheetsCorePreset({
          container: this.container,
          header: false,
          footer: false,
          formulaBar: false,
          contextMenu: false,
          disableTextFormatAlert: true,
          disableTextFormatMark: true,
          // No warning marks on text that looks like a number or a date
          sheets: { disableForceStringAlert: true, disableForceStringMark: true },
        }),
      ],
    });
    this.api = api;

    api.addEvent(api.Event.BeforeSheetEditStart, (event) => {
      const reason = this.locked(event.row, event.column);
      if (reason) {
        event.cancel = true;
        this.events.refuse(reason);
      }
    });
    // Before the grid interprets it: 007 and 2026-01-05 stay what was typed
    api.addEvent(api.Event.BeforeSheetEditEnd, (event) => {
      if (!event.isConfirm) return;
      const text = event.value.toPlainText().replace(/\r\n?/g, '\n').replace(/\n$/, '');
      this.typed(event.row, event.column, text);
    });
    api.addEvent(api.Event.BeforeCommandExecute, (event) => {
      if (this.own || !event.id.startsWith('sheet.mutation.') || HARMLESS.has(event.id)) return;
      event.cancel = true;
      if (event.id === SET_VALUES) {
        this.changed((event.params as { cellValue?: CellMatrix }).cellValue ?? {});
      } else {
        this.events.refuse('Rows and columns come from the database and cannot be changed here.');
      }
    });
    // Not Univer's SelectionChanged event: the first workbook does not send it
    api.addEvent(api.Event.CommandExecuted, (event) => {
      if (event.id !== 'sheet.operation.set-selections') return;
      const { selections } = event.params as { selections?: { range: Range }[] };
      const range = selections?.[0]?.range;
      if (range) this.events.select(normal(range, this.sheet));
    });
    return api;
  }

  /** The text last sent from the cell editor, which also reports a change. */
  private justTyped: { row: number; column: number } | null = null;

  private typed(row: number, column: number, text: string): void {
    const line = this.sheet?.rows[row - 1];
    const header = this.sheet?.columns[column];
    if (!line || !header) return;
    this.justTyped = { row, column };
    setTimeout(() => (this.justTyped = null));
    if (text !== this.textAt(row, column)) {
      this.events.edit([{ id: line.id, column: header.name, text, row, typed: true }]);
    }
  }

  /** Pasted, deleted or filled cells. */
  private changed(cells: CellMatrix): void {
    const edits: Edit[] = [];
    for (const [r, columns] of Object.entries(cells)) {
      for (const [c, cell] of Object.entries(columns ?? {})) {
        const [row, column] = [Number(r), Number(c)];
        // Formatting only
        if (cell !== null && !('v' in cell) && !('p' in cell) && !('f' in cell)) continue;
        if (this.justTyped?.row === row && this.justTyped.column === column) continue;
        const reason = this.locked(row, column);
        if (reason) {
          this.events.refuse(reason);
          return;
        }
        const line = this.sheet?.rows[row - 1];
        const header = this.sheet?.columns[column];
        if (!line || !header) continue;
        const text = cell?.v == null ? (cell?.p?.body?.dataStream ?? '').trim() : String(cell.v);
        edits.push({ id: line.id, column: header.name, text, row, typed: false });
      }
    }
    if (edits.length > 0) this.events.edit(edits);
  }

  /** Why a cell cannot be changed. */
  private locked(row: number, column: number): string | null {
    const header = this.sheet?.columns[column];
    if (!header || row > (this.sheet?.rows.length ?? 0)) return 'There is no cell there.';
    if (row === 0) return 'To change a column name, use Rename.';
    if (header.kind === 'source') return `'${header.name}' is raw data and cannot be changed here.`;
    if (header.kind === 'calculated') {
      return `'${header.name}' is calculated. Change its formula in the bar above.`;
    }
    return null;
  }

  /** What the formula bar shows for a cell. */
  textAt(row: number, column: number): string {
    const line = this.sheet?.rows[row - 1];
    const header = this.sheet?.columns[column];
    if (!header) return '';
    if (header.kind === 'calculated') return header.formula ?? '';
    const value = line?.values[column] ?? null;
    return line?.formulas?.[header.name] ?? plain(value);
  }
}

type CellMatrix = Record<
  string,
  Record<string, { v?: unknown; f?: unknown; p?: { body?: { dataStream?: string } } | null } | null> | null
>;

const plain = (value: Value): string =>
  value === null ? '' : typeof value === 'boolean' ? String(value).toUpperCase() : String(value);

/** A cell for the grid: always a value, also if the text looks like a formula. */
function content(value: Value): object {
  const none = { f: null, si: null, p: null };
  if (value === null) return { v: null, t: null, ...none };
  if (typeof value === 'boolean') return { v: value ? 1 : 0, t: 3, ...none };
  return { v: value, t: typeof value === 'number' ? 2 : 1, ...none };
}

const FONT = 'Helvetica Neue, Inter, Arial, sans-serif';

const isNumber = (sheet: Sheet, column: number): boolean =>
  sheet.rows.some((line) => typeof line.values[column] === 'number');

/** A whole row or column has no start or end; give it one. */
function normal(range: Range, sheet: Sheet | null): Range {
  const whole = (n: number, otherwise: number) => (Number.isFinite(n) ? n : otherwise);
  return {
    startRow: whole(range.startRow, 0),
    endRow: whole(range.endRow, sheet?.rows.length ?? 0),
    startColumn: whole(range.startColumn, 0),
    endColumn: whole(range.endColumn, (sheet?.columns.length ?? 1) - 1),
  };
}
