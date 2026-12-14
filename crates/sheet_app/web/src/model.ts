// A model: one column learned from others with pg_augur. The page shows how
// well it does, the algorithms compared and what it learns from; the panel
// says what it learns. See design/pg_sheet/models.md.

import { DIST, training, type Column, type Model, type ModelDefinition, type Transforms } from './api';
import { element } from './dom';

const NUMBERS = /^(smallint|integer|bigint|numeric|real|double precision|money)/;
const ACCENT = '#0e9f6e';
const LIGHT = '#9fd8c3';

/** Algorithms by the names people know. */
const ALGORITHMS: Record<string, string> = {
  lr: 'Logistic regression',
  linear: 'Linear regression',
  ridge: 'Ridge',
  lasso: 'Lasso',
  dt: 'Decision tree',
  rf: 'Random forest',
  et: 'Extra trees',
  xgboost: 'XGBoost',
  lightgbm: 'LightGBM',
  svm: 'Support vector machine',
  nb: 'Naive Bayes',
  knn: 'Nearest neighbours',
};
const named = (algorithm: string) => ALGORITHMS[algorithm] ?? algorithm;

/** The algorithms offered in the panel, besides the best of all. */
const CHOICES = ['lr', 'dt', 'rf', 'xgboost', 'lightgbm'];

const percent = (share: number) => `${Math.round(share * 1000) / 10}%`;
const two = (n: number) => (Math.abs(n) >= 100 ? Math.round(n).toLocaleString('en') : n.toFixed(2));

/** Columns a model can learn from: not the target, its id or a distribution. */
export function learnable(columns: Column[], predict: string): Column[] {
  // Never a model's own predictions
  return columns.filter((c) => c.name !== 'id' && c.name !== predict && c.type !== DIST && !/PREDICT(\.PROBA)?\s*\(/i.test(c.formula ?? ''));
}

/** A first definition for a new model: the sheet's last column, from all others. */
export function first(columns: Column[]): ModelDefinition | null {
  const target = [...columns].reverse().find((c) => c.name !== 'id' && c.type !== DIST);
  return target ? { predict: target.name } : null;
}

function isClassification(model: Model): boolean {
  const target = model.columns.find((c) => c.name === model.definition.predict);
  if (model.definition.task) return model.definition.task === 'classification';
  return !target || !NUMBERS.test(target.type);
}

function bars(rows: { label: string; value: number; text: string; strong: boolean }[], title: string): HTMLElement {
  const box = element('div', 'bars-list');
  box.setAttribute('role', 'list');
  box.setAttribute('aria-label', title);
  const most = Math.max(...rows.map((r) => r.value), 1e-9);
  for (const r of rows) {
    const row = element('div', 'bar-row');
    row.setAttribute('role', 'listitem');
    row.title = `${r.label}: ${r.text}`;
    const track = element('span', 'track');
    const fill = element('span', 'fill');
    fill.style.width = `${Math.max(1, (Math.max(0, r.value) / most) * 100)}%`;
    fill.style.background = r.strong ? ACCENT : LIGHT;
    track.append(fill);
    row.append(element('span', 'name', r.label), track, element('span', 'value', r.text));
    box.append(row);
  }
  return box;
}

function card(title: string, note?: string): HTMLElement {
  const box = element('section', 'card');
  box.append(element('h3', '', title));
  if (note) box.append(element('p', 'note', note));
  return box;
}

/** The time of a timestamp from Postgres, as 14:02; the date too when not today. */
function clock(at: string): string {
  const when = new Date(at.replace(' ', 'T').replace(/([+-]\d\d)$/, '$1:00'));
  if (Number.isNaN(when.getTime())) return at;
  const time = when.toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' });
  return when.toDateString() === new Date().toDateString() ? time : `${when.toISOString().slice(0, 10)} ${time}`;
}

/** How the deployed version does on rows it predicted since it was trained. */
function since(live: NonNullable<Model['live']>, classification: boolean): HTMLElement {
  const box = card('Since it was trained', 'Rows whose outcome was not yet known: what it predicted, checked as outcomes arrive.');
  const tiles = element('div', 'figures');
  const tile = (label: string, value: string, detail: string) => {
    const t = element('div', 'figure-tile');
    t.append(element('span', 'label', label), element('strong', '', value), element('span', 'detail', detail));
    return t;
  };
  const main = live.main;
  const show = (v: number | undefined) => (v === undefined ? '–' : classification ? percent(v) : two(v));
  tiles.append(
    tile('New rows predicted', live.predicted.toLocaleString('en'), 'remembered when first predicted'),
    tile('Outcomes known', live.known.toLocaleString('en'), live.predicted ? `of the ${live.predicted.toLocaleString('en')}` : 'none yet'),
    tile(
      classification ? 'Accuracy on them' : 'R² on them',
      show(live.metrics?.[main]),
      `${show(live.test?.[main])} when it was tested`,
    ),
  );
  box.append(tiles);
  if (live.by_month.length > 1 || live.known > 0) {
    box.append(
      bars(
        live.by_month.map((m) => {
          const v = typeof m[main] === 'number' ? (m[main] as number) : 0;
          return {
            label: m.month,
            value: v,
            text: m.known ? show(v) : `${m.predicted} open`,
            strong: true,
          };
        }),
        'Per month',
      ),
    );
  }
  const moved = live.drift.filter((d) => d.drifted);
  if (live.drift.some((d) => d.rows > 0)) {
    box.append(
      element(
        'p',
        moved.length ? 'warning' : 'note',
        moved.length
          ? `The new rows differ from those it learned on: ${moved.map((d) => d.feature).join(', ')}. Train it again on newer rows.`
          : 'The new rows look like those it learned on.',
      ),
    );
  }
  return box;
}

/** The page of a model. */
export function render(
  box: HTMLElement,
  model: Model,
  actions: { addPrediction(): void; addChance(className: string): void },
): void {
  const classification = isClassification(model);
  const parts: HTMLElement[] = [];
  const head = element('div', 'head');
  const features = model.definition.features?.length ?? learnable(model.columns, model.definition.predict).length;
  head.append(element('h2', '', `Predicts ${model.definition.predict}`));
  parts.push(head);
  const filter = typeof model.definition.filter === 'string' ? `the rows of ${model.definition.filter}` : model.definition.filter ? 'filtered rows' : 'all rows';
  parts.push(
    element('p', 'note', `${classification ? 'A class' : 'A number'}, learned from ${features} column${features === 1 ? '' : 's'} on ${filter}.`),
  );
  if (!model.augur) parts.push(element('p', 'warning', 'Training needs the pg_augur extension in this database.'));
  if (model.problem) parts.push(element('p', 'warning', model.problem));
  const t = model.training;
  if (t && training(model)) {
    const step = t.step ? `: ${t.step.toLowerCase()}` : '';
    parts.push(
      element(
        'p',
        'note training',
        `Training in the background on ${t.rows.toLocaleString('en')} rows, since ${clock(t.started_at)}${step}. This page shows the result when it is done.`,
      ),
    );
  } else if (t?.failed) {
    parts.push(element('p', 'warning', `The training in the background failed: ${t.failed}`));
  } else if (t?.state === 'completed') {
    parts.push(element('p', 'note', 'A training in the background is done; an owner of the sheet opening the model keeps its result.'));
  }
  const result = model.result;
  if (!result) {
    parts.push(element('p', 'note', 'Not trained yet. Choose what it learns from in the panel, then Train.'));
    box.replaceChildren(...parts);
    return;
  }
  if (model.stale) parts.push(element('p', 'warning', 'Changed since it was trained: train again to use the changes.'));

  // How well it does on the rows held out
  const m = result.metrics ?? {};
  const tiles = element('div', 'figures');
  const tile = (label: string, value: string, detail: string) => {
    const t = element('div', 'figure-tile');
    t.append(element('span', 'label', label), element('strong', '', value), element('span', 'detail', detail));
    return t;
  };
  if (classification) {
    if (m.accuracy !== undefined) tiles.append(tile('Accuracy', percent(m.accuracy), 'of the rows held out, predicted right'));
    if (m.f1 !== undefined) tiles.append(tile('F1', two(m.f1), 'precision and recall in one, 1 is best'));
  } else {
    if (m.r2 !== undefined) tiles.append(tile('R²', two(m.r2), 'share of the variation it explains, 1 is best'));
    if (m.mae !== undefined) tiles.append(tile('Average error', two(m.mae), 'off by this much, on average'));
  }
  tiles.append(tile('Algorithm', named(result.algorithm), `trained on ${result.rows.toLocaleString('en')} rows`));
  parts.push(tiles);
  // How it was tested
  const split = result.split;
  if (split) {
    const share = `${Math.round(split.test * 100)}%`;
    const rows = `${split.test_rows.toLocaleString('en')} rows`;
    parts.push(
      element(
        'p',
        'note tested',
        split.by === 'random'
          ? `Tested on ${share} held out at random (${rows}); the algorithm was chosen by ${split.folds}-fold cross-validation on the rest.`
          : `Tested on the newest ${share} by ${split.by}: ${rows} from ${split.from ?? '?'}, which it never saw. The algorithm was chosen by ${split.folds}-fold cross-validation on the older rows.`,
      ),
    );
  }

  const main = classification ? 'accuracy' : 'r2';
  if (model.leaderboard.length > 1) {
    const compared = card('Algorithms compared', `By ${classification ? 'accuracy' : 'R²'}, cross-validated; the deployed one is dark.`);
    compared.append(
      bars(
        model.leaderboard.map((r) => {
          const v = r.metrics[main] ?? 0;
          return { label: named(r.algorithm), value: v, text: classification ? percent(v) : two(v), strong: r.best };
        }),
        'Algorithms compared',
      ),
    );
    parts.push(compared);
  }

  const learns = card('What it learns from', 'Each column’s share of what moves the prediction (SHAP).');
  if (model.importance.length) {
    learns.append(
      bars(
        model.importance.map((r, i) => ({ label: r.feature, value: r.share, text: percent(r.share), strong: i === 0 })),
        'What it learns from',
      ),
    );
  } else {
    learns.append(element('p', 'note', `pg_augur can’t show this for ${named(result.algorithm)}. Decision tree, Random forest and XGBoost can.`));
  }
  parts.push(learns);

  if (model.live && !model.stale) parts.push(since(model.live, classification));

  const use = card('Use it in the sheet');
  const row = element('div', 'actions-row');
  const add = element('button', 'main add-prediction', `Add prediction to ${model.sheet}`);
  add.onclick = actions.addPrediction;
  row.append(add);
  if (classification && model.probabilities) {
    for (const c of model.classes.slice(-2)) {
      const chance = element('button', 'add-chance', `Add chance of ${c}`);
      chance.onclick = () => actions.addChance(c);
      row.append(chance);
    }
  }
  use.append(row);
  parts.push(use);

  if (result.experiment) {
    const details = element('details', '');
    details.append(element('summary', '', 'The experiment pg_augur ran'), element('pre', '', result.experiment));
    parts.push(details);
  }
  box.replaceChildren(...parts);
}

type Choice = [string, string, Transforms | undefined];

const NUMBER_CHOICES: Choice[] = [
  ['', 'Standard scale', undefined],
  ['robust', 'Robust scale (outliers)', { scale: 'robust' }],
  ['minmax', 'Scale to 0–1', { scale: 'minmax' }],
  ['yeo', 'Robust scale, unskewed', { scale: 'robust', transform: 'yeo_johnson' }],
  ['quantile', 'By rank (quantiles)', { transform: 'quantile' }],
  ['none', 'As it is', { scale: 'none' }],
];
const TEXT_CHOICES: Choice[] = [
  ['', 'Categories (automatic)', undefined],
  ['onehot', 'One column per value', { encode: 'onehot' }],
  ['target', 'Mean of the target', { encode: 'target' }],
  ['frequency', 'How common the value is', { encode: 'frequency' }],
  ['tfidf', 'Words in it (TF-IDF)', { vectorize: 'tfidf' }],
];

function choiceOf(choices: Choice[], given: Transforms | undefined): string {
  const same = (a?: Transforms, b?: Transforms) => JSON.stringify(a ?? {}) === JSON.stringify(b ?? {});
  return choices.find(([, , t]) => same(t, given))?.[0] ?? '';
}

function select(label: string, name: string, options: [string, string][], value: string, change: (v: string) => void): HTMLSelectElement {
  const s = element('select', '') as HTMLSelectElement;
  s.name = name;
  s.setAttribute('aria-label', label);
  for (const [v, text] of options) {
    const o = element('option', '', text) as HTMLOptionElement;
    o.value = v;
    s.append(o);
  }
  s.value = value;
  s.onchange = () => change(s.value);
  return s;
}

function section(title: string): HTMLElement {
  const box = element('div', 'well');
  box.append(element('h3', '', title));
  return box;
}

/** The panel of a model. */
export function modelFields(
  box: HTMLElement,
  model: Model,
  events: { change(definition: ModelDefinition): void; train(): void },
): void {
  const { definition, columns } = model;
  const change = (edit: (next: ModelDefinition) => void) => {
    const next = structuredClone(definition);
    edit(next);
    events.change(next);
  };
  const head = element('div', 'head');
  head.append(element('span', 'badge calculated', 'Model'), element('p', '', `Learns from sheet ${model.sheet}, with pg_augur.`));

  const predict = section('Predicts');
  const targets = columns.filter((c) => c.name !== 'id' && c.type !== DIST);
  predict.append(
    select('Column to predict', 'predict', targets.map((c) => [c.name, c.name]), definition.predict, (v) =>
      change((d) => {
        d.predict = v;
        d.features = d.features?.filter((f) => f !== v);
        if (d.transforms) delete d.transforms[v];
      }),
    ),
  );

  const rows = section('Learns from the rows');
  const filter = typeof definition.filter === 'string' ? definition.filter : '';
  rows.append(
    select('Rows to learn from', 'rows', [['', 'All rows'], ...model.filters.map((f): [string, string] => [f, f])], filter, (v) =>
      change((d) => {
        if (v) d.filter = v;
        else delete d.filter;
      }),
    ),
  );

  const algorithm = section('Algorithm');
  const action = definition.action;
  const chosen = typeof action === 'object' && action ? (action.create ?? '') : '';
  algorithm.append(
    select('Algorithm', 'algorithm', [['', 'Best of all, compared'], ...CHOICES.map((a): [string, string] => [a, named(a)])], chosen, (v) =>
      change((d) => {
        if (v) d.action = { create: v };
        else delete d.action;
      }),
    ),
  );

  const tested = section('Tested on');
  const dates = columns.filter((c) => c.name !== definition.predict && (c.type === 'date' || c.type.startsWith('timestamp')));
  tested.append(
    select(
      'How the test rows are chosen',
      'split',
      [['', 'Rows held out at random'], ...dates.map((c): [string, string] => [c.name, `The newest, by ${c.name}`])],
      definition.split_by ?? '',
      (v) =>
        change((d) => {
          if (v) d.split_by = v;
          else delete d.split_by;
        }),
    ),
    select('Share held out', 'test', [['0.1', '10% held out'], ['0.2', '20% held out'], ['0.3', '30% held out']], String(definition.test ?? 0.2), (v) =>
      change((d) => {
        if (v === '0.2') delete d.test;
        else d.test = Number(v);
      }),
    ),
    select('Cross-validation folds', 'folds', [['3', '3-fold validation'], ['5', '5-fold validation'], ['10', '10-fold validation']], String(definition.folds ?? 5), (v) =>
      change((d) => {
        if (v === '5') delete d.folds;
        else d.folds = Number(v);
      }),
    ),
  );

  const learnFrom = section('Learns from');
  const list = element('div', 'features');
  const all = learnable(columns, definition.predict);
  const ticked = new Set(definition.features ?? all.map((c) => c.name));
  for (const column of all) {
    const row = element('div', 'feature');
    const label = element('label', '');
    const box = element('input', '') as HTMLInputElement;
    box.type = 'checkbox';
    box.name = column.name;
    box.checked = ticked.has(column.name);
    box.onchange = () =>
      change((d) => {
        const now = new Set(d.features ?? all.map((c) => c.name));
        if (box.checked) now.add(column.name);
        else now.delete(column.name);
        d.features = all.map((c) => c.name).filter((n) => now.has(n));
        if (!box.checked && d.transforms) delete d.transforms[column.name];
      });
    label.append(box, element('span', '', column.name));
    row.append(label);
    const choices = NUMBERS.test(column.type) ? NUMBER_CHOICES : column.type === 'text' ? TEXT_CHOICES : null;
    if (choices && box.checked) {
      const given = definition.transforms?.[column.name];
      row.append(
        select(`How ${column.name} is used`, `transform:${column.name}`, choices.map(([v, t]) => [v, t]), choiceOf(choices, given), (v) =>
          change((d) => {
            const t = choices.find(([key]) => key === v)?.[2];
            d.transforms = { ...(d.transforms ?? {}) };
            if (t) d.transforms[column.name] = t;
            else delete d.transforms[column.name];
            if (!Object.keys(d.transforms).length) delete d.transforms;
          }),
        ),
      );
    }
    list.append(row);
  }
  learnFrom.append(list, element('p', 'note', 'Calculated columns are features too: =MONTH([@due]) or =[@revenue]/[@employees].'));

  const busy = training(model);
  const train = element('button', 'train', busy ? 'Training…' : model.result ? 'Train again' : 'Train') as HTMLButtonElement;
  train.disabled = !model.augur || busy;
  train.title = model.augur ? 'pg_augur fits it on the rows, holds some out to measure it, and deploys it' : 'Needs pg_augur';
  train.onclick = events.train;
  box.replaceChildren(head, predict, rows, algorithm, tested, learnFrom, train);
}
