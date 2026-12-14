// Line icons on a 24 by 24 grid.

const PATHS: Record<string, string> = {
  column: 'M4 5h6v14H4zM17 8v8M13 12h8',
  refresh: 'M20 11a8 8 0 1 0-2.3 6.3M20 5v6h-6',
  down: 'M12 4v11M7 11l5 5 5-5M5 20h14',
  up: 'M12 16V5M7 10l5-5 5 5M5 20h14',
  plus: 'M12 5v14M5 12h14',
  file: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12l5 5M15 12l-5 5',
  pivot: 'M4 4h16v16H4zM4 9h16M9 4v16M13 13l2 2 3-3',
  chart: 'M4 20h16M7 16v-5M12 16V6M17 16v-8',
  model: 'M5 5.5a1.5 1.5 0 1 0 0-.01M5 12a1.5 1.5 0 1 0 0-.01M5 18.5a1.5 1.5 0 1 0 0-.01M19 12a1.5 1.5 0 1 0 0-.01M6.5 5.8l11 5.6M6.5 12h11M6.5 18.2l11-5.6',
  filter: 'M4 5h16l-6 7.5V18l-4 2v-7.5z',
  simulation: 'M3 19h18M4 18c3 0 4-11 8-11s5 11 8 11M12 7v12',
  lock: 'M6 11h12v9H6zM9 11V8a3 3 0 0 1 6 0v3',
};

function draw(name: string): SVGElement {
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('aria-hidden', 'true');
  const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  path.setAttribute('d', PATHS[name]);
  svg.append(path);
  return svg;
}

export function icon(name: string): HTMLElement {
  const holder = document.createElement('i');
  holder.dataset.icon = name;
  holder.append(draw(name));
  return holder;
}

export function drawIcons(): void {
  for (const holder of document.querySelectorAll<HTMLElement>('i[data-icon]')) {
    holder.replaceChildren(draw(holder.dataset.icon!));
  }
}
