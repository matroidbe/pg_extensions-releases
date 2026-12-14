export type Kind = 'source' | 'input' | 'calculated';
export type Value = string | number | boolean | null;

export interface Column {
  name: string;
  type: string;
  kind: Kind;
  formula: string | null;
}

/** pg_prob's distribution; the grid shows its mean. */
export const DIST = 'pgprob.dist';

/** One distribution cell, from the sheet's own draws. */
export interface Spread {
  mean: number | null;
  sd: number | null;
  p5: number | null;
  p50: number | null;
  p95: number | null;
  min: number | null;
  max: number | null;
  runs: number;
  histogram: number[];
  above?: { at: number; chance: number | null };
}

export interface Line {
  id: string;
  values: Value[];
  formulas?: Record<string, string>;
}

export interface Sheet {
  name: string;
  source: string;
  /** The role that may change what the sheet is. */
  owner: string;
  /** Whether every change needs a reason. */
  require_reason: boolean;
  /** Whether the database user may change what the sheet is. */
  may_change: boolean;
  columns: Column[];
  rows: Line[];
  total: number;
  /** With a filter: the rows it keeps, of total. */
  kept?: number;
}

/** A condition on one column, as pg_sheet takes it. See design/pg_sheet/filters.md. */
export interface Condition {
  column: string;
  is: string;
  value?: Value;
  values?: Value[];
  from?: Value;
  to?: Value;
  n?: number;
  period?: string;
}
export type FilterNode = Condition | { all: FilterNode[] } | { any: FilterNode[] };
export interface Suggestion {
  label: string;
  filter: FilterNode;
  rows: number;
}
export interface SavedFilter {
  name: string;
  sheet: string;
  definition: FilterNode;
}

export type Insight = { rows: number; filled: number } & (
  | {
      kind: 'number';
      sum: number | null;
      average: number | null;
      median: number | null;
      min: number | null;
      max: number | null;
      bins: number[] | null;
    }
  | { kind: 'date'; distinct: number; min: string | null; max: string | null }
  | { kind: 'text'; distinct: number; top: [string, number][] | null }
);

export interface Edit {
  id: string;
  column: string;
  text: string;
  row: number;
  typed: boolean;
  reason?: string;
}

/** A change in the record: of a cell, or of a column's formula. */
export interface Change {
  old: string | null;
  new: string | null;
  /** The person, as the app says, or else the database role. */
  who: string | null;
  role: string | null;
  when: string;
  reason: string | null;
}

export interface DefinitionChange extends Change {
  object: 'sheet' | 'column' | 'pivot' | 'chart';
  name: string;
  action: 'insert' | 'update' | 'delete';
}

export interface Notice {
  id: number;
  sheet: string;
  kind: string;
  message: string;
  when: string;
}

export interface Sources {
  tables: { schema: string; table: string }[];
  schemas: string[];
}

export type By = 'year' | 'quarter' | 'month' | 'day';
export type Show = 'sum' | 'count' | 'average' | 'min' | 'max';
export type Label = string | null;

export interface Field {
  column: string;
  by?: By;
}

export interface Definition {
  rows: Field[];
  columns: Field[];
  values: { column: string; show: Show; name?: string }[];
  filters: (Field & { values: Label[] })[];
  sort: 'label' | 'largest';
}

export interface PivotTable {
  values: string[];
  /** Labels from the outer field in; fewer labels are a total. */
  rows: Label[][];
  columns: Label[][];
  /** By row, column and value. */
  cells: (number | string | null)[][][];
}

export interface Pivot {
  name: string;
  sheet: string;
  columns: Column[];
  definition: Definition;
  table: PivotTable | null;
  problem: string | null;
}

export type ChartKind = 'column' | 'bar' | 'line' | 'area' | 'pie' | 'scatter';

export interface ChartDefinition {
  kind: ChartKind;
  /** A pivot of the sheet; or else `series` and maybe `categories`. */
  pivot?: string;
  categories?: string;
  series?: string[];
  stacked?: boolean;
  title?: string;
  x_title?: string;
  y_title?: string;
}

export interface ChartData {
  kind: ChartKind;
  stacked: boolean;
  title: string | null;
  x_title: string | null;
  y_title: string | null;
  pivot: string | null;
  /** One list of labels per point: one per row field of a pivot. */
  categories: (string | number | null)[][];
  series: { name: string; values: (number | null)[] }[];
}

/** A simulation: what a distribution column adds up to. */
export interface SimulationDefinition {
  value: string;
  by?: string;
  target?: number;
  label?: string;
}

export interface SimRange {
  mean: number | null;
  sd: number | null;
  p5: number | null;
  p50: number | null;
  p95: number | null;
  min: number | null;
  max: number | null;
}

export interface SimulationData {
  value: string;
  by: string | null;
  target: number | null;
  label: string | null;
  runs: number;
  rows: number;
  total: SimRange & { histogram: number[] };
  chance: number | null;
  groups: (SimRange & { label: string | null })[];
  drivers: { id: string; label: string; group: string | null; mean: number; share: number }[];
}

export interface Simulation {
  name: string;
  sheet: string;
  columns: Column[];
  definition: SimulationDefinition;
  data: SimulationData | null;
  problem: string | null;
}

/** pg_augur's pipeline steps for one column. See design/pg_sheet/models.md. */
export interface Transforms {
  impute?: string | number;
  encode?: string;
  scale?: string;
  transform?: string;
  winsorize?: string;
  vectorize?: string;
  missing_indicator?: boolean;
}

export interface ModelDefinition {
  predict: string;
  task?: string;
  features?: string[];
  transforms?: Record<string, Transforms>;
  filter?: string | FilterNode;
  action?: string | { create?: string; tune?: string };
  test?: number;
  folds?: number;
  split_by?: string;
}

/** How a model does on rows it predicted since it was trained. */
export interface Live {
  version: number;
  predicted: number;
  known: number;
  metrics: Record<string, number> | null;
  test: Record<string, number> | null;
  main: string;
  by_month: ({ month: string; predicted: number; known: number } & Record<string, number | string | null>)[];
  drift: { feature: string; score: number; drifted: boolean; rows: number }[];
  since: string | null;
}

export interface Model {
  name: string;
  sheet: string;
  definition: ModelDefinition;
  experiment: string | null;
  problem: string | null;
  result: {
    algorithm: string;
    metrics: Record<string, number> | null;
    rows: number;
    experiment: string;
    started_at: string;
    split?: { by: string; test: number; folds: number; test_rows: number; from?: string | null };
    validation?: Record<string, number> | null;
  } | null;
  stale: boolean;
  leaderboard: { algorithm: string; best: boolean; metrics: Record<string, number> }[];
  importance: { feature: string; importance: number; share: number }[];
  classes: string[];
  /** Whether the deployed model gives class probabilities, for PREDICT.PROBA. */
  probabilities: boolean;
  live: Live | null;
  /** A training in pg_augur's worker: running, finished, or why it failed. */
  training: Training | null;
  columns: Column[];
  filters: string[];
  augur: boolean;
}

export interface Training {
  job: number;
  started_at: string;
  rows: number;
  state?: string;
  progress?: number | null;
  step?: string | null;
  error?: string;
  /** Why it failed, kept until the next training. */
  failed?: string;
}

/** Whether a training in the background is still going. */
export function training(model: Model): boolean {
  const t = model.training;
  return !!t && !t.failed && !['completed', 'failed', 'cancelled'].includes(t.state ?? '');
}

export interface Chart {
  name: string;
  sheet: string;
  columns: Column[];
  /** The pivots of the sheet. */
  pivots: string[];
  definition: ChartDefinition;
  data: ChartData | null;
  problem: string | null;
}

export interface Named {
  name: string;
  value: string;
}

export interface ImportReport {
  names: { name: string; from: string; value: string }[];
  pivots: { name: string; sheet?: string; notes: string[] }[];
  charts: { name: string; sheet?: string; notes: string[] }[];
  tables: { sheet: string; from: string; rows: number; calculated: string[]; notes: string[] }[];
  ignored: string[];
}

export interface UploadReport {
  formulas_changed: string[];
  columns_added: string[];
  names_changed: string[];
  pivots_changed: string[];
  charts_changed: string[];
  charts_left_out: { name: string; notes: string[] }[];
  cells_changed: number;
  rows_skipped: number;
  ignored: string[];
}

async function request(method: string, path: string, body?: unknown): Promise<Response> {
  const isFile = body instanceof Blob;
  const headers: Record<string, string> = { 'X-Sheet-App': '1' };
  if (body !== undefined && !isFile) headers['Content-Type'] = 'application/json';
  let response: Response;
  try {
    response = await fetch(`/api/${path}`, {
      method,
      headers,
      body: isFile ? body : body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new Error('The app is not running any more. Start pg-sheet-app again.');
  }
  if (!response.ok) {
    const text = await response.text();
    let message = text || response.statusText;
    try {
      message = JSON.parse(text).error ?? message;
    } catch {
      // Not from our API; the text is the message
    }
    throw new Error(message);
  }
  return response;
}

const json = async <T>(method: string, path: string, body?: unknown): Promise<T> =>
  (await request(method, path, body)).json();

const at = (sheet: string, rest = '') => `sheets/${encodeURIComponent(sheet)}${rest}`;
const column = (sheet: string, name: string) =>
  at(sheet, `/columns/${encodeURIComponent(name)}`);

export const api = {
  sheets: () => json<{ name: string; source: string }[]>('GET', 'sheets'),
  sources: () => json<Sources>('GET', 'sources'),
  create: (name: string, schema: string, table: string) =>
    json<{ name: string }>('POST', 'sheets', { name, schema, table }),
  sheet: (name: string, filter?: FilterNode) =>
    json<Sheet>('GET', at(name, filter ? `?${new URLSearchParams({ filter: JSON.stringify(filter) })}` : '')),
  filters: () => json<SavedFilter[]>('GET', 'filters'),
  models: () => json<{ name: string; sheet: string }[]>('GET', 'models'),
  model: (name: string) => json<Model>('GET', `models/${encodeURIComponent(name)}`),
  setModel: (name: string, sheet: string, definition: ModelDefinition, isNew = false) =>
    json<Model>('PUT', `models/${encodeURIComponent(name)}`, { sheet, definition, new: isNew }),
  trainModel: (name: string) => json<Model>('POST', `models/${encodeURIComponent(name)}/train`),
  dropModel: (name: string) => json('DELETE', `models/${encodeURIComponent(name)}`),
  setFilter: (name: string, sheet: string, definition: FilterNode, isNew = false) =>
    json('PUT', `filters/${encodeURIComponent(name)}`, { sheet, definition, new: isNew }),
  dropFilter: (name: string) => json('DELETE', `filters/${encodeURIComponent(name)}`),
  suggestions: (sheet: string, name: string) => json<Suggestion[]>('GET', `${column(sheet, name)}/suggestions`),
  edit: (sheet: string, edits: Edit[]) =>
    json<{ rows: Line[] }>('POST', at(sheet, '/cells'), edits),
  addColumn: (
    sheet: string,
    body: { name: string; type?: string; formula?: string; row: number; reason?: string },
  ) => json('POST', at(sheet, '/columns'), body),
  changeColumn: (
    sheet: string,
    name: string,
    body: { name?: string; formula?: string; row?: number; reason?: string },
  ) => json('PUT', column(sheet, name), body),
  dropColumn: (sheet: string, name: string, reason?: string) =>
    json('DELETE', `${column(sheet, name)}${reason ? `?${new URLSearchParams({ reason })}` : ''}`),
  history: (sheet: string, row: string, name: string) =>
    json<Change[]>('GET', at(sheet, `/history?${new URLSearchParams({ row, column: name })}`)),
  changes: (sheet: string) => json<DefinitionChange[]>('GET', at(sheet, '/changes')),
  notices: () => json<Notice[]>('GET', 'notices'),
  seen: (id?: number) => json('POST', 'notices/seen', { id: id ?? null }),
  insight: (sheet: string, name: string) =>
    json<Insight>('GET', `${column(sheet, name)}/insight`),
  spread: (sheet: string, name: string, row: string, above?: number) =>
    json<Spread | null>(
      'GET',
      `${column(sheet, name)}/spread?row=${row}${above === undefined ? '' : `&above=${above}`}`,
    ),
  pivots: () => json<{ name: string; sheet: string }[]>('GET', 'pivots'),
  pivot: (name: string) => json<Pivot>('GET', `pivots/${encodeURIComponent(name)}`),
  setPivot: (name: string, sheet: string, definition: Definition, isNew = false) =>
    json<Pivot>('PUT', `pivots/${encodeURIComponent(name)}`, { sheet, definition, new: isNew }),
  dropPivot: (name: string) => json('DELETE', `pivots/${encodeURIComponent(name)}`),
  pivotRows: (name: string, row: Label[], column: Label[]) =>
    json<{ total: number; rows: Record<string, Value>[] }>('POST', `pivots/${encodeURIComponent(name)}/rows`, {
      row,
      column,
    }),
  labels: (sheet: string, name: string, by?: By) =>
    json<[Label, number][]>('GET', `${column(sheet, name)}/labels${by ? `?by=${by}` : ''}`),
  charts: () => json<{ name: string; sheet: string; pivot: string | null; kind: string }[]>('GET', 'charts'),
  chart: (name: string) => json<Chart>('GET', `charts/${encodeURIComponent(name)}`),
  setChart: (name: string, sheet: string, definition: ChartDefinition, isNew = false) =>
    json<Chart>('PUT', `charts/${encodeURIComponent(name)}`, { sheet, definition, new: isNew }),
  dropChart: (name: string) => json('DELETE', `charts/${encodeURIComponent(name)}`),
  simulations: () => json<{ name: string; sheet: string }[]>('GET', 'simulations'),
  simulation: (name: string) => json<Simulation>('GET', `simulations/${encodeURIComponent(name)}`),
  setSimulation: (name: string, sheet: string, definition: SimulationDefinition, isNew = false) =>
    json<Simulation>('PUT', `simulations/${encodeURIComponent(name)}`, { sheet, definition, new: isNew }),
  dropSimulation: (name: string) => json('DELETE', `simulations/${encodeURIComponent(name)}`),
  names: () => json<Named[]>('GET', 'names'),
  setName: (name: string, value: string, isNew: boolean) =>
    json('PUT', `names/${encodeURIComponent(name)}`, { value, new: isNew }),
  dropName: (name: string) => json('DELETE', `names/${encodeURIComponent(name)}`),
  download: async (sheet: string) => (await request('GET', at(sheet, '/file'))).blob(),
  upload: (sheet: string, file: Blob, overwrite: boolean) =>
    json<UploadReport>('POST', at(sheet, `/file?overwrite=${overwrite}`), file),
  import: (file: Blob, schema: string, name: string) =>
    json<ImportReport>('POST', `import?${new URLSearchParams({ schema, name })}`, file),
};
