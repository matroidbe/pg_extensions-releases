import './style.css';

import { api, DIST, training, type Chart, type ChartDefinition, type Column, type Definition, type Edit, type FilterNode, type Label, type Model, type ModelDefinition, type Pivot, type SavedFilter, type Sheet, type Simulation, type SimulationDefinition } from './api';
import { render as drawChart } from './chart';
import { adapt, chartFields } from './chartfields';
import { ask, choose, look, pickLabels, tell } from './dialog';
import { fields } from './fields';
import { Grid, type Range } from './grid';
import { drawIcons, icon } from './icons';
import { exact, summary } from './numbers';
import { about, fill, history, notices, spread, values } from './panel';
import { render } from './pivot';
import { first, render as drawSimulation, simulationFields } from './simulation';
import { first as firstModel, modelFields, render as drawModel } from './model';
import { add as addCondition, asFilter, bar as filterBar, describe as describeFilter, section as filterSection, type Filter } from './filter';

const $ = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
const formula = $<HTMLInputElement>('formula');
const TYPES = ['numeric', 'text', 'date', 'boolean', 'integer', 'timestamp'];

let sheet: Sheet | null = null;
/** Set while a pivot is shown instead of a sheet. */
let pivot: Pivot | null = null;
/** Set while a chart is shown. */
let chart: Chart | null = null;
/** Set while a simulation is shown. */
let simulation: Simulation | null = null;
/** Set while a model is shown. */
let model: Model | null = null;
/** The grid's filter, and the name of the saved filter it came from. */
let filter: Filter | null = null;
let savedFilter: string | null = null;
/** The sheet the filter is of; another sheet opens with all its rows. */
let filterOf = '';
let cell = { row: 1, column: 0 };
let busy = Promise.resolve();

const grid = new Grid('grid', { select: selected, edit, refuse: (reason) => say(reason, 'error') });

// --- Messages ---------------------------------------------------------------

let hide = 0;

function say(text: string, kind: 'info' | 'error' = 'info'): void {
  const box = $('message');
  box.textContent = text;
  box.className = kind;
  box.hidden = false;
  clearTimeout(hide);
  hide = window.setTimeout(() => (box.hidden = true), kind === 'error' ? 9000 : 5000);
}

/** Run one action after the other, and show what goes wrong. */
function run(action: () => Promise<void>): Promise<void> {
  busy = busy.then(action).catch((e: Error) => say(e.message, 'error'));
  return busy;
}

// --- Sheets -----------------------------------------------------------------

async function list(): Promise<void> {
  const [sheets, pivots, charts, simulations, models, filters, found] = await Promise.all([
    api.sheets(),
    api.pivots(),
    api.charts(),
    api.simulations(),
    api.models(),
    api.filters(),
    api.notices(),
  ]);
  notices(found, { seen: () => void run(async () => (await api.seen(), await list())) });
  const tab = (name: string, title: string, current: boolean, show: () => Promise<void>) => {
    const button = document.createElement('button');
    button.textContent = name;
    button.title = title;
    if (current) button.setAttribute('aria-current', 'page');
    button.onclick = () => run(show);
    return button;
  };
  // The sheet whose view is open: itself, or one of its pivots, charts or simulations
  const owner =
    (pivot && pivots.find((p) => p.name === pivot!.name)?.sheet) ||
    (chart && charts.find((c) => c.name === chart!.name)?.sheet) ||
    (simulation && simulations.find((s) => s.name === simulation!.name)?.sheet) ||
    (model && models.find((m) => m.name === model!.name)?.sheet) ||
    sheet?.name;
  $('sheets').replaceChildren(...sheets.map(({ name, source }) => tab(name, source, name === owner, () => openAll(name))));
  // Under it, that sheet's views
  const view = (kind: 'pivot' | 'chart' | 'simulation' | 'model' | 'filter', name: string, title: string, current: boolean, show: () => Promise<void>) => {
    const button = tab(name, title, current, show);
    button.prepend(icon(kind));
    return button;
  };
  const at = sheets.find((s) => s.name === owner);
  $('view-tabs').hidden = !at;
  if (!at) return $('views').replaceChildren();
  const grid = !pivot && !chart && !simulation && !model;
  const data = tab('Data', at.source, grid && !savedFilter, () => openAll(at.name));
  data.prepend(icon('column'));
  $('views').replaceChildren(
    data,
    ...filters
      .filter((f) => f.sheet === at.name)
      .map((f) => view('filter', f.name, `Rows of ${at.name} where ${describeFilter(f.definition)}`, grid && f.name === savedFilter, () => openFilter(f))),
    ...pivots.filter((p) => p.sheet === at.name).map((p) => view('pivot', p.name, `Pivot of ${at.name}`, p.name === pivot?.name, () => openPivot(p.name))),
    ...charts
      .filter((c) => c.sheet === at.name)
      .map((c) => view('chart', c.name, `Chart of ${c.pivot ? `pivot ${c.pivot}` : at.name}`, c.name === chart?.name, () => openChart(c.name))),
    ...simulations
      .filter((s) => s.sheet === at.name)
      .map((s) => view('simulation', s.name, `Simulation of ${at.name}`, s.name === simulation?.name, () => openSimulation(s.name))),
    ...models
      .filter((m) => m.sheet === at.name)
      .map((m) => view('model', m.name, `Model of ${at.name}`, m.name === model?.name, () => openModel(m.name))),
  );
  // A sheet can have more views than fit: keep the open one in sight
  for (const row of ['sheets', 'views']) $(row).querySelector('[aria-current]')?.scrollIntoView({ block: 'nearest', inline: 'nearest' });
}

/** Show the parts of the page that belong to a sheet, a pivot or a chart. */
function mode(shown: 'sheet' | 'pivot' | 'chart' | 'simulation' | 'model'): void {
  $('empty').hidden = true;
  for (const id of ['actions', 'panel']) $(id).hidden = false;
  const parts: Record<typeof shown, string[]> = {
    sheet: ['bar', 'filter-bar', 'status', 'grid', 'column', 'filter', 'values', 'add-column', 'new-pivot', 'new-chart', 'new-simulation', 'new-model', 'download', 'upload'],
    pivot: ['pivot', 'fields', 'drop-pivot', 'new-chart'],
    chart: ['chart', 'chart-fields', 'drop-chart'],
    simulation: ['simulation', 'simulation-fields', 'drop-simulation'],
    model: ['model', 'model-fields', 'drop-model'],
  };
  const all = new Set(Object.values(parts).flat());
  for (const id of all) $(id).hidden = !parts[shown].includes(id);
}

/** A sheet with all its rows. */
function openAll(name: string): Promise<void> {
  filter = null;
  savedFilter = null;
  return open(name);
}

/** A sheet with the rows of a saved filter. */
function openFilter(saved: SavedFilter): Promise<void> {
  filter = asFilter(saved.definition);
  savedFilter = saved.name;
  filterOf = saved.sheet;
  return open(saved.sheet);
}

/** The grid with another filter, or none. */
function refilter(next: Filter | null): Promise<void> {
  filter = next && next.all.length ? next : null;
  filterOf = sheet!.name;
  if (!filter) savedFilter = null;
  return run(() => open(sheet!.name));
}

function showFilterBar(): void {
  if (!sheet) return;
  filterBar(
    $('filter-bar'),
    filter,
    { kept: sheet.kept ?? sheet.total, total: sheet.total, saved: savedFilter, mayChange: sheet.may_change },
    {
      remove: (i) => void refilter({ all: filter!.all.filter((_, j) => j !== i) }),
      clear: () => void refilter(null),
      save: () => void saveFilter(),
      drop: () =>
        void run(async () => {
          await api.dropFilter(savedFilter!);
          say(`Filter ${savedFilter} deleted`);
          savedFilter = null;
          await list();
          showFilterBar();
        }),
    },
  );
}

async function saveFilter(): Promise<void> {
  if (!sheet || !filter) return;
  if (savedFilter) {
    await run(async () => {
      await api.setFilter(savedFilter!, sheet!.name, filter!);
      say(`Filter ${savedFilter} saved`);
      await list();
    });
    return;
  }
  const answer = await ask(`Save the filter of ${sheet.name}`, 'Save', [
    { name: 'name', label: 'Name', hint: 'Such as Big offers. Everyone sees it as a view of the sheet.' },
  ]);
  if (!answer) return;
  await run(async () => {
    const name = answer.name.trim();
    await api.setFilter(name, sheet!.name, filter!, true);
    savedFilter = name;
    showFilterBar();
    await list();
  });
}

async function open(name: string): Promise<void> {
  const same = sheet?.name === name;
  if (filterOf !== name) {
    filter = null;
    savedFilter = null;
  }
  sheet = await api.sheet(name, filter ?? undefined);
  pivot = null;
  chart = null;
  simulation = null;
  model = null;
  mode('sheet');
  $('title').textContent = sheet.name;
  const shown = sheet.rows.length.toLocaleString('en');
  const rows =
    sheet.total > sheet.rows.length
      ? `first ${shown} of ${sheet.total.toLocaleString('en')} rows`
      : `${shown} rows`;
  const rules = sheet.require_reason ? '  ·  changes need a reason' : '';
  const kept = sheet.kept === undefined ? rows : `${sheet.kept.toLocaleString('en')} of ${sheet.total.toLocaleString('en')} rows`;
  $('source').textContent = `${sheet.source}  ·  ${kept}  ·  owner ${sheet.owner}${rules}`;
  showFilterBar();
  location.hash = savedFilter ? `filter/${encodeURIComponent(savedFilter)}` : encodeURIComponent(name);
  if (!same) cell = { row: 1, column: 0 };
  cell.column = Math.min(cell.column, sheet.columns.length - 1);
  described = '';
  grid.show(sheet, cell);
  status([]);
  select(cell.row, cell.column);
  await list();
  await showValues();
}

const reload = () =>
  model ? openModel(model.name) : simulation ? openSimulation(simulation.name) : chart ? openChart(chart.name) : pivot ? openPivot(pivot.name) : open(sheet!.name);

// --- Pivots -----------------------------------------------------------------

async function openPivot(name: string): Promise<void> {
  showPivot(await api.pivot(name));
  await list();
}

function showPivot(shown: Pivot): void {
  pivot = shown;
  chart = null;
  simulation = null;
  model = null;
  mode('pivot');
  $('title').textContent = shown.name;
  const what = shown.table?.values.join(', ');
  $('source').textContent = `${what ? `${what}  ·  ` : ''}Pivot of ${shown.sheet}, always up to date`;
  location.hash = `pivot/${encodeURIComponent(shown.name)}`;
  render($('pivot'), shown, { open: showRows });
  showFields(shown);
}

/** Counts changes, to tell whether an answer is about the last one. */
let changes = 0;

function changePivot(definition: Definition): void {
  const { name, sheet: of } = pivot!;
  const mine = ++changes;
  // At once, as the next change starts from this one
  pivot!.definition = definition;
  showFields(pivot!);
  void run(async () => {
    try {
      const changed = await api.setPivot(name, of, definition);
      if (pivot?.name === name && mine === changes) showPivot(changed);
    } catch (e) {
      if (pivot?.name === name && mine === changes) showPivot(await api.pivot(name));
      throw e;
    }
  });
}

const showFields = (shown: Pivot) =>
  fields($('fields'), shown, { change: changePivot, choose: chooseLabels });

async function chooseLabels(field: { column: string; by?: Definition['rows'][number]['by'] }, chosen: Label[] | null) {
  try {
    const labels = await api.labels(pivot!.sheet, field.column, field.by);
    return await pickLabels(`Rows to keep, by ${field.column}`, labels, chosen);
  } catch (e) {
    say((e as Error).message, 'error');
    return null;
  }
}

function showRows(row: Label[], column: Label[], value: string): void {
  const { name, columns } = pivot!;
  void run(async () => {
    const { total, rows } = await api.pivotRows(name, row, column);
    const text = (v: unknown) =>
      v === null || v === undefined ? '' : typeof v === 'number' ? exact(v) : typeof v === 'object' ? JSON.stringify(v) : String(v);
    const count = total.toLocaleString('en');
    const all = total > rows.length ? `The first ${rows.length} of ${count} rows` : `${count} ${total === 1 ? 'row' : 'rows'}`;
    const where = [...row, ...column].map((l) => l ?? '(empty)').join(', ') || 'All rows';
    // Not awaited: the page can go on while it is open
    void look(
      `${value}: ${where}`,
      `${all} of sheet ${pivot!.sheet}.`,
      columns.map((c) => c.name),
      rows.map((r) => columns.map((c) => text(r[c.name]))),
      columns.map((c) => rows.some((r) => typeof r[c.name] === 'number')),
    );
  });
}

$('new-pivot').onclick = async () => {
  const of = sheet!.name;
  const answer = await ask(`New pivot of ${of}`, 'Create', [
    { name: 'name', label: 'Name', hint: 'Such as Revenue per stage.' },
  ]);
  if (!answer) return;
  await run(async () => {
    const empty: Definition = { rows: [], columns: [], values: [], filters: [], sort: 'label' };
    showPivot(await api.setPivot(answer.name.trim(), of, empty, true));
    await list();
  });
};

$('drop-pivot').onclick = async () => {
  const { name, sheet: of } = pivot!;
  if (!(await choose(`Delete pivot '${name}'?`, 'The sheet and its data stay as they are.', 'Delete'))) return;
  await run(async () => {
    await api.dropPivot(name);
    await open(of);
  });
};

// --- Charts -----------------------------------------------------------------

async function openChart(name: string): Promise<void> {
  showChart(await api.chart(name));
  await list();
}

function showChart(shown: Chart): void {
  chart = shown;
  pivot = null;
  simulation = null;
  model = null;
  mode('chart');
  $('title').textContent = shown.name;
  const of = shown.definition.pivot ? `pivot ${shown.definition.pivot}` : `sheet ${shown.sheet}`;
  $('source').textContent = `Chart of ${of}, always up to date`;
  location.hash = `chart/${encodeURIComponent(shown.name)}`;
  drawChart($('chart'), shown);
  chartFields($('chart-fields'), shown, { change: changeChart });
}

function changeChart(definition: ChartDefinition): void {
  const { name, sheet: of } = chart!;
  const mine = ++changes;
  chart!.definition = definition;
  chartFields($('chart-fields'), chart!, { change: changeChart });
  void run(async () => {
    try {
      const changed = await api.setChart(name, of, definition);
      if (chart?.name === name && mine === changes) showChart(changed);
    } catch (e) {
      if (chart?.name === name && mine === changes) showChart(await api.chart(name));
      throw e;
    }
  });
}

$('new-chart').onclick = async () => {
  const over = pivot;
  const of = over ? over.sheet : sheet!.name;
  const answer = await ask(`New chart of ${over ? `pivot ${over.name}` : of}`, 'Create', [
    { name: 'name', label: 'Name', hint: 'Such as Revenue per month.' },
  ]);
  if (!answer) return;
  await run(async () => {
    const definition: ChartDefinition = over
      ? { kind: 'column', pivot: over.name }
      : adapt({ kind: 'column' }, sheet!.columns);
    if (!over && !definition.series?.length) {
      throw new Error(`Sheet ${of} has no column with numbers to chart.`);
    }
    showChart(await api.setChart(answer.name.trim(), of, definition, true));
    await list();
  });
};

$('drop-chart').onclick = async () => {
  const { name, sheet: of } = chart!;
  if (!(await choose(`Delete chart '${name}'?`, 'Its data stays as it is.', 'Delete'))) return;
  await run(async () => {
    await api.dropChart(name);
    await open(of);
  });
};

// --- Simulations ------------------------------------------------------------

async function openSimulation(name: string): Promise<void> {
  showSimulation(await api.simulation(name));
  await list();
}

function showSimulation(shown: Simulation): void {
  simulation = shown;
  pivot = null;
  chart = null;
  model = null;
  mode('simulation');
  $('title').textContent = shown.name;
  $('source').textContent = `Simulation of sheet ${shown.sheet}, always up to date`;
  location.hash = `simulation/${encodeURIComponent(shown.name)}`;
  drawSimulation($('simulation'), shown);
  simulationFields($('simulation-fields'), shown, { change: changeSimulation });
}

function changeSimulation(definition: SimulationDefinition): void {
  const { name, sheet: of } = simulation!;
  const mine = ++changes;
  simulation!.definition = definition;
  simulationFields($('simulation-fields'), simulation!, { change: changeSimulation });
  void run(async () => {
    try {
      const changed = await api.setSimulation(name, of, definition);
      if (simulation?.name === name && mine === changes) showSimulation(changed);
    } catch (e) {
      if (simulation?.name === name && mine === changes) showSimulation(await api.simulation(name));
      throw e;
    }
  });
}

$('new-simulation').onclick = async () => {
  const of = sheet!.name;
  const definition = first(sheet!.columns);
  if (!definition) {
    await tell('No uncertain values yet', [
      `A simulation adds up a column of ranges. Add one to ${of} first, such as =SIM.TRIANGULAR([@low],[@likely],[@high]).`,
    ]);
    return;
  }
  const answer = await ask(`New simulation of ${of}`, 'Create', [
    { name: 'name', label: 'Name', hint: 'Such as Pipeline outlook.' },
  ]);
  if (!answer) return;
  await run(async () => {
    showSimulation(await api.setSimulation(answer.name.trim(), of, definition, true));
    await list();
  });
};

$('drop-simulation').onclick = async () => {
  const { name, sheet: of } = simulation!;
  if (!(await choose(`Delete simulation '${name}'?`, 'The sheet and its data stay as they are.', 'Delete'))) return;
  await run(async () => {
    await api.dropSimulation(name);
    await open(of);
  });
};

// --- Models -----------------------------------------------------------------

async function openModel(name: string): Promise<void> {
  showModel(await api.model(name));
  await list();
}

/** Looks at a model training in the background again, until it is done. */
let trainingCheck: number | undefined;

function showModel(shown: Model): void {
  window.clearTimeout(trainingCheck);
  if (training(shown)) {
    trainingCheck = window.setTimeout(() => {
      void run(async () => {
        if (model?.name !== shown.name) return;
        const now = await api.model(shown.name);
        if (model?.name !== shown.name) return;
        showModel(now);
        if (!training(now)) say(now.training?.failed ? `Model ${now.name} failed to train` : `Model ${now.name} trained and deployed`);
      });
    }, 3000);
  }
  model = shown;
  pivot = null;
  chart = null;
  simulation = null;
  mode('model');
  $('title').textContent = shown.name;
  $('source').textContent = `Model of sheet ${shown.sheet}, with pg_augur`;
  location.hash = `model/${encodeURIComponent(shown.name)}`;
  drawModel($('model'), shown, {
    addPrediction: () => void addPrediction(shown, null),
    addChance: (c) => void addPrediction(shown, c),
  });
  modelFields($('model-fields'), shown, { change: changeModel, train: trainModel });
}

function changeModel(definition: ModelDefinition): void {
  const { name, sheet: of } = model!;
  const mine = ++changes;
  model!.definition = definition;
  modelFields($('model-fields'), model!, { change: changeModel, train: trainModel });
  void run(async () => {
    try {
      const changed = await api.setModel(name, of, definition);
      if (model?.name === name && mine === changes) showModel(changed);
    } catch (e) {
      if (model?.name === name && mine === changes) showModel(await api.model(name));
      throw e;
    }
  });
}

function trainModel(): void {
  const { name } = model!;
  const button = $('model-fields').querySelector<HTMLButtonElement>('.train');
  if (button) {
    button.disabled = true;
    button.textContent = 'Training…';
  }
  say('Training: pg_augur fits the model and measures it on rows it held out. This can take a minute.');
  void run(async () => {
    try {
      const trained = await api.trainModel(name);
      if (model?.name === name) showModel(trained);
      say(
        training(trained)
          ? `Training ${name} in the background on ${trained.training!.rows.toLocaleString('en')} rows: this page shows the result when it is done.`
          : `Model ${name} trained and deployed`,
      );
    } catch (e) {
      if (model?.name === name) showModel(await api.model(name));
      throw e;
    }
  });
}

/** The model's prediction, or the chance of one class, as a column of its sheet. */
async function addPrediction(shown: Model, className: string | null): Promise<void> {
  const suggested = className ? `chance of ${className}` : `${shown.definition.predict} predicted`;
  const answer = await ask(`Add to ${shown.sheet}`, 'Add column', [
    { name: 'name', label: 'Column name', value: suggested },
  ]);
  if (!answer) return;
  const formula = className
    ? `=PREDICT.PROBA("${shown.name}", "${className.replace(/"/g, '""')}")`
    : `=PREDICT("${shown.name}")`;
  await run(async () => {
    await api.addColumn(shown.sheet, { name: answer.name.trim(), formula, row: 1 });
    await openAll(shown.sheet);
  });
}

$('new-model').onclick = async () => {
  const of = sheet!.name;
  const definition = firstModel(sheet!.columns);
  if (!definition) return;
  const answer = await ask(`New model of ${of}`, 'Create', [
    { name: 'name', label: 'Name', hint: 'Lowercase letters, digits and _, such as deal_win. Formulas use it: =PREDICT("deal_win").' },
  ]);
  if (!answer) return;
  await run(async () => {
    showModel(await api.setModel(answer.name.trim(), of, definition, true));
    await list();
  });
};

$('drop-model').onclick = async () => {
  const { name, sheet: of } = model!;
  if (!(await choose(`Delete model '${name}'?`, 'The sheet and its data stay as they are. Columns that use it stop predicting.', 'Delete'))) return;
  await run(async () => {
    await api.dropModel(name);
    await open(of);
  });
};

// --- The selected cell ------------------------------------------------------

const current = (): Column | undefined => sheet?.columns[cell.column];

function letters(index: number): string {
  const rest = Math.floor(index / 26);
  return (rest > 0 ? letters(rest - 1) : '') + String.fromCharCode(65 + (index % 26));
}

const status = (figures: [string, string][]) =>
  $('status').replaceChildren(
    ...figures.map(([label, value]) => {
      const item = document.createElement('span');
      const number = document.createElement('b');
      number.textContent = value;
      item.append(label, number);
      return item;
    }),
  );

function selected(range: Range): void {
  select(range.startRow, range.startColumn);
  const single = range.startRow === range.endRow && range.startColumn === range.endColumn;
  status(single ? [] : summary(grid.values(range)));
}

/** The column that the panel is about. */
let described = '';

/** Show the key figures of the selected column, unless they are there. */
function describe(column: Column): void {
  if (!sheet || described === column.name) return;
  described = column.name;
  about(column, { rename, drop });
  const { name } = sheet;
  const apply = (node: FilterNode) => void refilter(addCondition(filter, node));
  filterSection($('filter'), column, null, apply);
  api
    .suggestions(name, column.name)
    .then((found) => {
      if (sheet?.name === name && described === column.name) filterSection($('filter'), column, found, apply);
    })
    .catch((e: Error) => say(e.message, 'error'));
  api
    .insight(name, column.name)
    .then((insight) => {
      if (sheet?.name === name && described === column.name) fill(insight);
    })
    .catch((e: Error) => say(e.message, 'error'));
}

function select(row: number, column: number): void {
  cell = { row, column };
  const header = current();
  $('where').textContent = header ? `${letters(column)}${row + 1}  ${header.name}` : '';
  formula.value = grid.textAt(row, column);
  formula.readOnly = !header || header.kind === 'source' || (header.kind === 'input' && row === 0);
  $('lock').hidden = header?.kind !== 'source';
  if (header) describe(header);
  showHistory();
  showSpread();
}

/** The cell whose spread the panel shows. */
let spreadOf = '';

/** For a distribution cell: its likely range, from the sheet's draws. */
function showSpread(above?: number): void {
  const header = current();
  const line = sheet?.rows[cell.row - 1];
  if (!sheet || !header || header.type !== DIST || !line) {
    spreadOf = '';
    spread(null, { above: () => undefined });
    return;
  }
  const key = `${sheet.name}/${line.id}/${header.name}/${above ?? ''}`;
  if (key === spreadOf) return;
  spreadOf = key;
  const { name } = sheet;
  api
    .spread(name, header.name, line.id, above)
    .then((found) => {
      if (spreadOf === key) spread(found, { above: (at) => showSpread(at) });
    })
    .catch((e: Error) => say(e.message, 'error'));
}

/**
 * Why a change is made, when the sheet asks for it. Null if the person
 * cancels; undefined if no reason is needed.
 */
async function why(what: string): Promise<string | null | undefined> {
  if (!sheet?.require_reason) return undefined;
  // Let the grid finish the edit that it is reporting
  await new Promise((done) => setTimeout(done));
  const answer = await ask(what, 'Save', [
    { name: 'reason', label: 'Reason', hint: 'Kept with the change, for whoever looks at it later.' },
  ]);
  return answer ? answer.reason.trim() : null;
}

/** The record of the selected cell, or of the selected column's formula. */
let historyOf = '';

function showHistory(): void {
  const header = current();
  const line = sheet?.rows[cell.row - 1];
  if (!sheet || !header || header.kind === 'source' || (header.kind === 'input' && !line)) {
    historyOf = '';
    history('', null);
    return;
  }
  const key = header.kind === 'calculated' ? `${sheet.name}/${header.name}` : `${sheet.name}/${line!.id}/${header.name}`;
  if (key === historyOf) return;
  historyOf = key;
  const { name } = sheet;
  const found =
    header.kind === 'calculated'
      ? api.changes(name).then((all) =>
          all.filter((c) => c.object === 'column' && c.name === header.name && c.new !== null),
        )
      : api.history(name, line!.id, header.name);
  found
    .then((changes) => {
      if (historyOf === key) history(header.kind === 'calculated' ? 'Formula history' : 'History of this cell', changes);
    })
    .catch((e: Error) => say(e.message, 'error'));
}

function edit(edits: Edit[]): void {
  const name = sheet?.name;
  if (!name) return;
  void run(async () => {
    const reason = await why(edits.length === 1 ? `Why change ${edits[0].column}?` : `Why change ${edits.length} cells?`);
    if (reason === null) return; // the grid shows a cell as Postgres has it until then
    const { rows } = await api.edit(
      name,
      edits.map((e) => ({ ...e, reason })),
    );
    if (sheet?.name !== name) return;
    grid.update(rows);
    described = ''; // its figures may have changed
    historyOf = '';
    spreadOf = '';
    select(cell.row, cell.column);
  });
}

$<HTMLFormElement>('bar').onsubmit = (event) => {
  event.preventDefault();
  const header = current();
  const text = formula.value;
  if (!sheet || !header || formula.readOnly || text === grid.textAt(cell.row, cell.column)) return;
  const { name } = sheet;
  if (header.kind === 'calculated') {
    void run(async () => {
      const reason = await why(`Why change the formula of ${header.name}?`);
      if (reason === null) return;
      await api.changeColumn(name, header.name, { formula: text, row: Math.max(1, cell.row), reason });
      await reload();
      say(`'${header.name}' is calculated again for every row.`);
    });
  } else {
    const line = sheet.rows[cell.row - 1];
    if (line) edit([{ id: line.id, column: header.name, text, row: cell.row, typed: true }]);
  }
};
formula.onkeydown = (event) => {
  if (event.key === 'Escape') formula.value = grid.textAt(cell.row, cell.column);
};

// --- Columns ----------------------------------------------------------------

$('add-column').onclick = async () => {
  const answer = await ask('Add a column', 'Add', [
    { name: 'name', label: 'Name' },
    {
      name: 'formula',
      label: 'Formula',
      hint: 'Such as =[@revenue]*0.21 or =SUM([revenue]). Leave empty for a column to type in.',
      optional: true,
    },
    { name: 'type', label: 'Type, if you type the values', options: TYPES },
  ]);
  if (!answer) return;
  await run(async () => {
    const { name, type } = answer;
    const text = answer.formula.trim();
    const reason = await why(`Why add ${name}?`);
    if (reason === null) return;
    await api.addColumn(sheet!.name, {
      name,
      reason,
      row: Math.max(1, cell.row),
      ...(text ? { formula: text.startsWith('=') ? text : `=${text}` } : { type }),
    });
    await reload();
  });
};

async function rename(): Promise<void> {
  const header = current();
  if (!header) return;
  const answer = await ask(`Rename '${header.name}'`, 'Rename', [
    { name: 'name', label: 'New name', value: header.name },
  ]);
  if (!answer || answer.name === header.name) return;
  await run(async () => {
    const reason = await why(`Why rename ${header.name}?`);
    if (reason === null) return;
    await api.changeColumn(sheet!.name, header.name, { name: answer.name, reason });
    await reload();
  });
}

async function drop(): Promise<void> {
  const header = current();
  if (!header) return;
  const lost = header.kind === 'input' ? 'Everything typed in it is lost.' : 'Its formula is lost.';
  if (!(await choose(`Delete column '${header.name}'?`, lost, 'Delete'))) return;
  await run(async () => {
    const reason = await why(`Why delete ${header.name}?`);
    if (reason === null) return;
    await api.dropColumn(sheet!.name, header.name, reason);
    cell.column = 0;
    await reload();
  });
}

// --- Values -----------------------------------------------------------------

async function showValues(): Promise<void> {
  values(await api.names(), { add: addValue, set: setValue, drop: dropValue });
}

async function addValue(): Promise<void> {
  const answer = await ask('Add a value', 'Add', [
    { name: 'name', label: 'Name', hint: 'Formulas use it by this name, such as vat_rate.' },
    { name: 'value', label: 'Value', hint: 'A number, 21%, a date as 2026-01-31, or text.' },
  ]);
  if (!answer) return;
  await run(async () => {
    await api.setName(answer.name.trim(), answer.value, true);
    await showValues();
  });
}

function setValue(name: string, value: string): void {
  void run(async () => {
    try {
      await api.setName(name, value, false);
      await reload();
      say(`Everything that uses ${name} is calculated again.`);
    } catch (e) {
      await showValues(); // the old value again
      throw e;
    }
  });
}

function dropValue(name: string): void {
  void run(async () => {
    await api.dropName(name);
    await showValues();
  });
}

// --- Files ------------------------------------------------------------------

function pick(): Promise<File | null> {
  return new Promise((resolve) => {
    const input = document.createElement('input');
    input.type = 'file';
    input.accept = '.xlsx,.xlsm';
    input.onchange = () => resolve(input.files?.[0] ?? null);
    input.oncancel = () => resolve(null);
    input.click();
  });
}

$('refresh').onclick = () => run(reload);

$('download').onclick = () =>
  run(async () => {
    const { name } = sheet!;
    const link = document.createElement('a');
    link.href = URL.createObjectURL(await api.download(name));
    link.download = `${name.replace(/[\\/:*?"<>|]/g, '_')}.xlsx`;
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 10_000);
    say('Edit the file in Excel, save it, and bring it back with Upload changes.');
  });

$('upload').onclick = async () => {
  const file = await pick();
  if (!file || !sheet) return;
  const { name } = sheet;
  await run(async () => {
    let report;
    try {
      report = await api.upload(name, file, false);
    } catch (e) {
      const { message } = e as Error;
      if (!message.includes('overwrite => true')) throw e;
      const replace = await choose(
        'The sheet was changed after this file was downloaded',
        'Replacing overwrites those changes with what is in the file.',
        'Replace',
      );
      if (!replace) return;
      report = await api.upload(name, file, true);
    }
    await reload();
    await tell('Changes applied', [
      `${report.cells_changed} cell(s) changed`,
      ...report.formulas_changed.map((c) => `Formula of '${c}' changed`),
      ...report.columns_added.map((c) => `Column '${c}' added`),
      ...report.names_changed.map((n) => `Value of ${n} changed`),
      ...report.pivots_changed.map((p) => `Pivot '${p}' changed`),
      ...report.charts_changed.map((c) => `Chart '${c}' changed`),
      ...report.charts_left_out.map((c) => `Chart '${c.name}' is left out: ${c.notes.join('; ')}`),
      ...(report.rows_skipped ? [`${report.rows_skipped} row(s) no longer exist`] : []),
      ...report.ignored.map((i) => `Not used: ${i}`),
    ]);
  });
};

$('import').onclick = async () => {
  const file = await pick();
  if (file) await importFile(file);
};

// A file dropped anywhere on the page
document.addEventListener('dragover', (event) => {
  if (!event.dataTransfer?.types.includes('Files')) return;
  event.preventDefault();
  document.body.classList.add('dropping');
});
document.addEventListener('dragleave', (event) => {
  if (!event.relatedTarget) document.body.classList.remove('dropping');
});
document.addEventListener('drop', (event) => {
  document.body.classList.remove('dropping');
  const file = event.dataTransfer?.files[0];
  if (!file) return;
  event.preventDefault();
  if (/\.xls[xm]$/i.test(file.name)) void importFile(file);
  else say('Only Excel files (.xlsx) can be imported.', 'error');
});

async function importFile(file: File): Promise<void> {
  await run(async () => {
    const { schemas } = await api.sources();
    if (schemas.length === 0) throw new Error('You may not create tables in this database.');
    const answer = await ask(`Import ${file.name}`, 'Import', [
      { name: 'schema', label: 'Make the table in schema', options: schemas },
      {
        name: 'name',
        label: 'Table name',
        hint: 'Leave empty to use the name in the file.',
        optional: true,
      },
    ]);
    if (!answer) return;
    const report = await api.import(file, answer.schema, answer.name);
    await open(report.tables[0].sheet);
    await tell('Imported', [
      ...report.tables.flatMap((t) => [
        `${t.sheet}: ${t.rows} rows from ${t.from}`,
        ...(t.calculated.length ? [`Calculated columns: ${t.calculated.join(', ')}`] : []),
        ...t.notes,
      ]),
      ...report.names.map((n) => `Value ${n.name} from ${n.from}`),
      ...report.pivots.flatMap((p) => [
        p.sheet ? `Pivot '${p.name}'` : `Pivot '${p.name}' is left out`,
        ...p.notes.map((note) => `  ${note}`),
      ]),
      ...report.charts.flatMap((c) => [
        c.sheet ? `Chart '${c.name}'` : `Chart '${c.name}' is left out`,
        ...c.notes.map((note) => `  ${note}`),
      ]),
      ...report.ignored.map((i) => `Not used: ${i}`),
    ]);
  });
}

$('new-sheet').onclick = () =>
  run(async () => {
    const { tables } = await api.sources();
    if (tables.length === 0) {
      throw new Error('There is no table with a uuid column named id. Import an Excel file instead.');
    }
    const names = tables.map((t) => `${t.schema}.${t.table}`);
    const answer = await ask('New sheet', 'Create', [
      { name: 'table', label: 'Table', options: names },
      { name: 'name', label: 'Name of the sheet', hint: 'Leave empty to use the table name.', optional: true },
    ]);
    if (!answer) return;
    const { schema, table } = tables[names.indexOf(answer.table)];
    const { name } = await api.create(answer.name.trim() || table, schema, table);
    await open(name);
  });

for (const button of document.querySelectorAll<HTMLElement>('#empty button')) {
  button.onclick = () => $(button.dataset.for!).click();
}
drawIcons();

void run(async () => {
  await list();
  const wanted = location.hash.slice(1);
  if (wanted.startsWith('pivot/')) await openPivot(decodeURIComponent(wanted.slice(6)));
  else if (wanted.startsWith('chart/')) await openChart(decodeURIComponent(wanted.slice(6)));
  else if (wanted.startsWith('simulation/')) await openSimulation(decodeURIComponent(wanted.slice(11)));
  else if (wanted.startsWith('model/')) await openModel(decodeURIComponent(wanted.slice(6)));
  else if (wanted.startsWith('filter/')) {
    const saved = (await api.filters()).find((f) => f.name === decodeURIComponent(wanted.slice(7)));
    if (saved) await openFilter(saved);
  }
  else if (wanted) await open(decodeURIComponent(wanted));
});
