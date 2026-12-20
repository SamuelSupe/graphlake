export type Point = [number, number];
export type Curve = [Point, Point, Point, Point];
export type CanvasLayout = 'spread' | 'grid';

const horizontalInset = 84;
const verticalInset = 62;
const nodeRadius = 22;
const columnPitch = 176;
const clampUnit = (value: number) => Math.min(1, Math.max(0, value));

export function pinOf([x, y]: Point, width: number, height: number): Point {
  return [
    clampUnit((x - horizontalInset) / (width - 2 * horizontalInset)),
    clampUnit((y - verticalInset) / (height - 2 * verticalInset)),
  ];
}

export function pointOf([x, y]: Point, width: number, height: number): Point {
  return [
    horizontalInset + x * (width - 2 * horizontalInset),
    verticalInset + y * (height - 2 * verticalInset),
  ];
}

export function canvasColumns(width: number) {
  return Math.max(1, Math.min(7, 1 + Math.floor((width - 2 * horizontalInset) / columnPitch)));
}

// A narrow canvas routes more relationships through each gap between rows.
export function canvasRowPitch(columns: number) {
  return columns <= 3 ? 180 : 144;
}

export function connectedNodeOrder(names: string[], links: readonly { from: string; to: string }[]) {
  const neighbors = new Map(names.map(name => [name, [] as string[]]));
  for (const { from, to } of links) {
    const source = neighbors.get(from);
    const target = neighbors.get(to);
    if (!source || !target || from === to) continue;
    source.push(to);
    target.push(from);
  }
  const seen = new Set<string>();
  const ordered: string[] = [];
  for (const name of names) {
    if (seen.has(name)) continue;
    seen.add(name);
    const start = ordered.length;
    ordered.push(name);
    for (let index = start; index < ordered.length; index++) {
      for (const neighbor of neighbors.get(ordered[index])!) {
        if (seen.has(neighbor)) continue;
        seen.add(neighbor);
        ordered.push(neighbor);
      }
    }
  }
  return ordered;
}

export function placeNodes(names: string[], width: number, height: number, columns: number, layout: CanvasLayout) {
  const rows = Math.ceil(names.length / columns);
  if (layout === 'spread' && names.length <= 2) {
    const spanX = Math.min(width - 2 * horizontalInset, 380);
    const spanY = Math.min(height - 2 * verticalInset, 190);
    return new Map(names.map((name, index): [string, Point] => {
      const side = names.length === 1 ? 0 : index === 0 ? 0.5 : -0.5;
      return [name, [width / 2 + spanX * side, height / 2 - spanY * side]];
    }));
  }
  if (layout === 'spread' && names.length <= 10) {
    const radial = names.map((_, index): Point => {
      const angle = index * 2 * Math.PI / names.length - Math.PI / 2;
      const x = Math.min(width / 2 - horizontalInset, Math.max(145, names.length * 47));
      const y = Math.min(height / 2 - verticalInset, Math.max(118, names.length * 24));
      return [width / 2 + x * Math.cos(angle), height / 2 + y * Math.sin(angle)];
    });
    // Reserve space for the label and the node beneath it before choosing a ring.
    if (radial.every(([x, y], index) => radial.slice(0, index)
      .every(([otherX, otherY]) => Math.abs(x - otherX) >= 156 || Math.abs(y - otherY) >= 68))) {
      return new Map(names.map((name, index) => [name, radial[index]]));
    }
  }
  return new Map(names.map((name, index): [string, Point] => {
    const row = Math.floor(index / columns);
    const count = Math.min(columns, names.length - row * columns);
    const x = width / 2 + (index % columns - (count - 1) / 2) * columnPitch;
    return [name, [x, height / 2 + (row - (rows - 1) / 2) * canvasRowPitch(columns)]];
  }));
}

export function pointOn(points: Curve, t: number): Point {
  const u = 1 - t;
  return [0, 1].map(axis =>
    u ** 3 * points[0][axis] + 3 * u ** 2 * t * points[1][axis]
    + 3 * u * t ** 2 * points[2][axis] + t ** 3 * points[3][axis],
  ) as Point;
}

// Match the node, port and caption footprints without forcing DOM measurements
// during a drag. Try other positions on the same curve before accepting overlap.
function edgeLabelPlacer(nodes: Map<string, Point>, width: number, height: number, edgeCount: number) {
  const occupied: { x: number; y: number; w: number; h: number }[] = [];
  const widthOf = (text: string) => 18 + text.replace(/[^\x00-\x7f]/g, 'xx').length * 7.5;
  // Bound the extra work per pointer frame on large schemas.
  const avoidOverlap = nodes.size + edgeCount <= 160;
  if (avoidOverlap) {
    for (const [name, [x, y]] of nodes) {
      occupied.push({ x: x + 11, y, w: 76, h: 48 }, { x, y: y - 43, w: Math.min(156, widthOf(name)), h: 26 });
    }
  }
  return (name: string, curve: Curve, preferred: number, below: boolean) => {
    const w = Math.min(140, widthOf(name));
    const [x, y] = pointOn(curve, preferred);
    let best = { left: x, top: y + (below ? 6 : -6), labelBelow: below };
    let leastOverlap = Infinity;
    // The curve must still meet the caption even if the text needs to shift.
    candidates: for (const shift of [0, w / 3, -w / 3]) {
      for (const t of [preferred, .36, .62, .25, .75, .15, .85]) {
        const [anchor, line] = pointOn(curve, t);
        const left = Math.max(w / 2 + 2, Math.min(width - w / 2 - 2, anchor + shift));
        for (const offset of [6, -6, 29, -29]) {
          const labelBelow = below === (offset > 0);
          const top = line + (below ? offset : -offset);
          const center = top + (labelBelow ? 12 : -12);
          if (center < 13 || center > height - 13) continue;
          let overlap = 0;
          for (const box of occupied) {
            const dx = (box.w + w) / 2 + 3 - Math.abs(left - box.x);
            const dy = box.h / 2 + 15 - Math.abs(center - box.y);
            if (dx > 0 && dy > 0) overlap += dx * dy;
          }
          if (overlap < leastOverlap) {
            leastOverlap = overlap;
            best = { left, top, labelBelow };
          }
          if (!overlap) break candidates;
        }
      }
    }
    if (avoidOverlap) occupied.push({ x: best.left, y: best.top + (best.labelBelow ? 12 : -12), w, h: 24 });
    return best;
  };
}

export function edgeCurve(a: Point, b: Point, height: number, lane: number, loop: boolean, reverse = false, targetRadius = nodeRadius, bendOverride?: number): Curve {
  if (loop) {
    const [x, y] = a;
    const spread = 52 + Math.min(lane, 8) * 11;
    const side = y <= height / 2 ? 1 : -1;
    return [[x - 15, y + side * 18], [x - spread, y + side * spread], [x + spread, y + side * spread], [x + 15, y + side * 18]];
  }
  const dx = b[0] - a[0];
  const dy = b[1] - a[1];
  const length = Math.hypot(dx, dy) || 1;
  const unit: Point = [dx / length, dy / length];
  const bend = bendOverride ?? (lane === 0 ? 0 : Math.min(90, Math.ceil(lane / 2) * 33) * (lane % 2 === 0 ? -1 : 1) * (reverse ? -1 : 1));
  const normal: Point = [-unit[1] * bend, unit[0] * bend];
  const startRadius = Math.min(nodeRadius, length / 3);
  const endRadius = Math.min(targetRadius, length / 3);
  return [
    [a[0] + unit[0] * startRadius, a[1] + unit[1] * startRadius],
    [a[0] + dx / 3 + normal[0], a[1] + dy / 3 + normal[1]],
    [a[0] + 2 * dx / 3 + normal[0], a[1] + 2 * dy / 3 + normal[1]],
    [b[0] - unit[0] * endRadius, b[1] - unit[1] * endRadius],
  ];
}

export function modelEdges(links: { name: string; from: string; to: string }[], points: Map<string, Point>, width: number, height: number) {
  const pairTotals = new Map<string, number>();
  for (const { from, to } of links) {
    if (!points.has(from) || !points.has(to) || from === to) continue;
    const pair = JSON.stringify([from, to].sort());
    pairTotals.set(pair, (pairTotals.get(pair) ?? 0) + 1);
  }
  const lanes = new Map<string, number>();
  const placeLabel = edgeLabelPlacer(points, width, height, links.length);
  const curves: { name: string; from: string; to: string; points: Curve; labelBelow: boolean; style: { left: number; top: number } }[] = [];
  for (const { name, from, to } of links) {
    const a = points.get(from);
    const b = points.get(to);
    if (!a || !b) continue;
    const pair = JSON.stringify([from, to].sort());
    const lane = lanes.get(pair) ?? 0;
    lanes.set(pair, lane + 1);
    const loop = from === to;
    const total = loop ? 1 : pairTotals.get(pair) ?? 1;
    let bendOverride: number | undefined;
    let outward = 1;
    if (!loop && total > 1) {
      const dx = b[0] - a[0], dy = b[1] - a[1], len = Math.hypot(dx, dy) || 1;
      const midX = (a[0] + b[0]) / 2, midY = (a[1] + b[1]) / 2;
      outward = (-dy / len) * (midX - width / 2) + (dx / len) * (midY - height / 2) >= 0 ? 1 : -1;
      bendOverride = total === 2
        ? (lane === 0 ? 0 : outward * 90)
        : (lane === 0 ? 0 : Math.min(108, Math.ceil(lane / 2) * 68) * (lane % 2 === 1 ? outward : -outward));
    }
    const curve = edgeCurve(a, b, height, lane, loop, from > to, undefined, bendOverride);
    // A single-label schema should have room to show each self-link separately.
    if (loop && points.size === 1) {
      const [x, y] = a;
      const side = y <= height / 2 ? 1 : -1;
      const reach = Math.min(112 + lane * 44, Math.max(52, side === 1 ? height - y - 30 : y - 52));
      const spread = Math.min(114 + lane * 25, Math.min(x, width - x) * 1.1);
      curve[1] = [x - spread, y + side * reach];
      curve[2] = [x + spread, y + side * reach];
    }
    const chordMidY = (a[1] + b[1]) / 2;
    const curveMidY = pointOn(curve, .5)[1];
    let labelBelow = loop && a[1] <= height / 2;
    let pos = .47;
    if (!loop && total === 2) {
      pos = lane === 0 ? .33 : .54;
      if (Math.abs(b[0] - a[0]) > Math.abs(b[1] - a[1])) {
        const outer = edgeCurve(a, b, height, 1, false, from > to, undefined, outward * 90);
        const outerDown = pointOn(outer, .5)[1] > chordMidY;
        labelBelow = lane === 0 ? !outerDown : outerDown;
      } else {
        labelBelow = lane === 1;
      }
    } else if (!loop && total > 2) {
      pos = .32 + (lane / (total - 1)) * .28;
      labelBelow = curveMidY > chordMidY + 8;
    }
    const label = placeLabel(name, curve, pos, labelBelow);
    curves.push({ name, from, to, points: curve, labelBelow: label.labelBelow, style: { left: label.left, top: label.top } });
  }
  return { lanes, curves };
}
