// Questions and reports. Text is never read as HTML.

interface Field {
  name: string;
  label: string;
  hint?: string;
  value?: string;
  options?: string[];
  optional?: boolean;
}

const dialog = document.getElementById('dialog') as HTMLDialogElement;
const form = dialog.querySelector('form')!;

function element(tag: string, text = '', attributes: Record<string, string> = {}): HTMLElement {
  const made = document.createElement(tag);
  made.textContent = text;
  for (const [name, value] of Object.entries(attributes)) made.setAttribute(name, value);
  return made;
}

/** Show the dialog. Resolves to whether the main button was used. */
function show(title: string, content: HTMLElement[], action: string, cancel: boolean) {
  const buttons = element('div', '', { class: 'buttons' });
  if (cancel) {
    buttons.append(element('button', 'Cancel', { value: '', type: 'submit', formnovalidate: '' }));
  }
  const main = element('button', action, { value: 'yes', type: 'submit', class: 'main' });
  buttons.append(main);
  form.replaceChildren(element('h3', title), ...content, buttons);
  // Enter uses the first submit button, which would be Cancel
  form.onkeydown = (event) => {
    if (event.key === 'Enter' && event.target instanceof HTMLInputElement) {
      event.preventDefault();
      main.click();
    }
  };
  dialog.returnValue = '';
  dialog.showModal();
  return new Promise<boolean>((resolve) => {
    dialog.onclose = () => resolve(dialog.returnValue === 'yes');
  });
}

export async function ask<const F extends Field>(
  title: string,
  action: string,
  fields: F[],
): Promise<Record<F['name'], string> | null> {
  const content = fields.map((field) => {
    const label = element('label', field.label);
    const input = field.options
      ? element('select', '', { name: field.name })
      : element('input', '', { name: field.name, value: field.value ?? '', autocomplete: 'off' });
    if (!field.optional) input.setAttribute('required', '');
    for (const option of field.options ?? []) input.append(element('option', option));
    label.append(input);
    if (field.hint) label.append(element('small', field.hint));
    return label;
  });
  if (!(await show(title, content, action, true))) return null;
  return Object.fromEntries(new FormData(form)) as Record<F['name'], string>;
}

export const choose = (title: string, text: string, action: string) =>
  show(title, [element('p', text)], action, true);

/** Which of these labels to keep. `null` if cancelled. */
export async function pickLabels(
  title: string,
  labels: [string | null, number][],
  chosen: (string | null)[] | null,
): Promise<(string | null)[] | null> {
  const boxes = labels.map(([label, count]) => {
    const line = element('label', '', { class: 'pick' });
    const box = element('input', '', { type: 'checkbox' }) as HTMLInputElement;
    box.checked = chosen === null || chosen.includes(label);
    line.append(box, element('span', label ?? '(empty)'), element('small', count.toLocaleString('en')));
    return { label, line, box };
  });
  const all = element('label', '', { class: 'pick all' });
  const every = element('input', '', { type: 'checkbox' }) as HTMLInputElement;
  const update = () => {
    const on = boxes.filter((b) => b.box.checked).length;
    every.checked = on === boxes.length;
    every.indeterminate = on > 0 && on < boxes.length;
  };
  every.onchange = () => boxes.forEach((b) => (b.box.checked = every.checked));
  boxes.forEach((b) => (b.box.onchange = update));
  update();
  all.append(every, element('span', 'All'));
  const list = element('div', '', { class: 'picks' });
  list.append(all, ...boxes.map((b) => b.line));
  if (!(await show(title, [list], 'Keep these', true))) return null;
  // Chosen before, but no longer in the data: still wanted if they come back
  const gone = (chosen ?? []).filter((c) => !labels.some(([label]) => label === c));
  return [...boxes.filter((b) => b.box.checked).map((b) => b.label), ...gone];
}

/** A table of rows to look at. */
export async function look(
  title: string,
  note: string,
  headers: string[],
  rows: string[][],
  numbers: boolean[],
): Promise<void> {
  const table = element('table');
  const line = (tag: string, texts: string[]) => {
    const made = element('tr');
    made.append(...texts.map((text, i) => element(tag, text, numbers[i] ? { class: 'number' } : {})));
    return made;
  };
  table.append(line('th', headers), ...rows.map((row) => line('td', row)));
  const box = element('div', '', { class: 'look' });
  box.append(table);
  dialog.classList.add('wide');
  await show(title, [element('p', note), box], 'Close', false);
  dialog.classList.remove('wide');
}

export async function tell(title: string, lines: string[]): Promise<void> {
  const list = element('ul');
  list.append(...lines.map((line) => element('li', line)));
  await show(title, [list], 'OK', false);
}
