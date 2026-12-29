import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { parse } from 'yaml';
import { edgeCurve, edgeLanes, packPaths, positions, scene } from '../src/graphLayout.ts';
import { canvasColumns, canvasRowPitch, connectedNodeOrder, modelEdges, placeNodes } from '../src/modelCanvasGeometry.ts';

test('the example model has separate clickable relationship captions and node ports in narrow panes', () => {
  const sample = parse(readFileSync(new URL('../../examples/security-tasks/model.yaml', import.meta.url), 'utf8'));
  const links = Object.entries(sample.edges).map(([name, edge]) => ({ name, from: edge.from.node, to: edge.to.node }));
  const order = connectedNodeOrder(Object.keys(sample.nodes), links);
  for (const width of [348, 390, 555, 768]) {
    const columns = canvasColumns(width);
    const height = Math.ceil(order.length / columns) * canvasRowPitch(columns) + 95;
    const nodes = placeNodes(order, width, height, columns, 'spread');
    const { curves } = modelEdges(links, nodes, width, height);
    assert.equal(curves.length, links.length);
    const occupied = [...nodes].map(([name, [x, y]]) => ({ name, x: x + 33, y, halfWidth: 12 }));
    for (const { name, style, labelBelow } of curves) {
      const x = style.left, y = style.top + (labelBelow ? 12 : -12);
      const halfWidth = 8 + name.length * 3.5;
      for (const other of occupied) {
        assert.ok(Math.abs(y - other.y) >= 24 || Math.abs(x - other.x) >= halfWidth + other.halfWidth,
          `${name} overlaps ${other.name} at ${width}px`);
      }
      occupied.push({ name, x, y, halfWidth });
    }
  }
});

test('model auto layout places connected node types together in the presence of cycles and isolated types', () => {
  const names = ['Account', 'Product', 'Invoice', 'Supplier', 'Region'];
  const links = [
    { from: 'Invoice', to: 'Account' }, { from: 'Account', to: 'Invoice' },
    { from: 'Product', to: 'Supplier' }, { from: 'Product', to: 'NotConfigured' },
  ];
  assert.deepEqual(connectedNodeOrder(names, links), ['Account', 'Invoice', 'Product', 'Supplier', 'Region']);
});

test('model canvas has room for long labels at phone, split pane, and desktop widths', () => {
  const names = Array.from({ length: 7 }, (_, index) => 'LongNodeTypeName' + index);
  for (const width of [264, 360, 500, 1000]) {
    const columns = canvasColumns(width);
    const height = Math.max(280, Math.ceil(names.length / columns) * canvasRowPitch(columns) + 95);
    for (const layout of ['spread', 'grid']) {
      const points = [...placeNodes(names, width, height, columns, layout).values()];
      points.forEach(([x, y], index) => {
        assert.ok(x >= 74 && x <= width - 74);
        for (const [previousX, previousY] of points.slice(0, index)) {
          assert.ok(Math.abs(x - previousX) >= 148 || Math.abs(y - previousY) >= 64);
        }
      });
    }
  }
});
import { appendGraph, focusNeighborhood, graphCaption, graphLabel, maxElements, mergePage, removeElement, visibleGraphElements } from '../src/graphExploration.ts';

test('path-only steps connect vertices and yield to a returned edge', () => {
  const from = { id: 'from', kind: 'node' };
  const to = { id: 'to', kind: 'node' };
  const edge = { id: 'payment', kind: 'edge', from: from.id, to: to.id };
  const steps = [[from.id, to.id]];
  const path = scene([from, to], steps);
  assert.equal(path.edges.length, 1);
  assert.equal(path.edges[0].element, undefined);
  const merged = scene([from, to, edge], steps);
  assert.deepEqual(merged.edges.map(link => link.element), [edge]);
  const layered = positions(merged, 'layered');
  assert.ok(layered.get(from.id).x < layered.get(to.id).x);
});

test('configured canvas limits preserve complete edges and select a lower-cost layout', () => {
  const a = { id: 'a', kind: 'node' }, b = { id: 'b', kind: 'node' }, c = { id: 'c', kind: 'node' };
  const link = { id: 'ab', kind: 'edge', from: 'a', to: 'b' };
  assert.equal(appendGraph([a, c], [b, link], 3), undefined);
  assert.equal(appendGraph([a], [a, b, link], 3).length, 3);
  const held = mergePage([a, c], a, [a, b, link], 3);
  assert.equal(held.added, 0);
  assert.equal(mergePage([a], a, held.remaining, 3).elements.length, 3);
  const graph = scene([a, b, c, link], []);
  assert.deepEqual(positions(graph, 'force', 2), positions(graph, 'radial'));
  assert.notDeepEqual(positions(graph, 'force', 3), positions(graph, 'radial'));
});

test('a full canvas holds the edge with its missing endpoint and resumes after pruning', () => {
  const from = { id: 'from', kind: 'node', properties: null };
  const to = { id: 'to', kind: 'node', properties: null };
  const edge = { id: 'payment', kind: 'edge', from: from.id, to: to.id };
  const fillers = Array.from({ length: maxElements - 2 }, (_, i) => ({ id: String(i), kind: 'node' }));
  const initial = [from, ...fillers];
  const blocked = mergePage(initial, from, [from, to, edge]);
  assert.equal(blocked.added, 0);
  assert.deepEqual(blocked.remaining, [from, to, edge]);
  const pruned = removeElement(blocked.elements, fillers[0].id);
  const resumed = mergePage(pruned, from, blocked.remaining);
  assert.equal(resumed.added, 2);
  assert.equal(resumed.remaining.length, 0);
  assert.deepEqual(focusNeighborhood(resumed.elements, [], from.id).map(item => item.id), ['from', 'to', 'payment']);
  assert.deepEqual(removeElement(resumed.elements, to.id).map(item => item.id), pruned.map(item => item.id));
});

test('a held page keeps only the suffix that still needs to join the canvas', () => {
  const from = { id: 'from', kind: 'node' };
  const to = { id: 'to', kind: 'node' };
  const other = { id: 'other', kind: 'node' };
  const first = { id: 'first', kind: 'edge', from: from.id, to: to.id };
  const second = { id: 'second', kind: 'edge', from: from.id, to: other.id };
  const fillers = Array.from({ length: maxElements - 3 }, (_, i) => ({ id: String(i), kind: 'node' }));
  const partial = mergePage([from, ...fillers], from, [to, other, first, second]);
  assert.deepEqual(partial.remaining, [other, second]);
  const focused = [from];
  const resumed = mergePage(focused, from, partial.remaining);
  assert.deepEqual(resumed.elements.map(item => item.id), ['from', 'other', 'second']);
});

test('type visibility hides incident edges and keeps entity identity independent from its business name', () => {
  const merchant = { id: 'm', kind: 'node', label: 'Merchant', properties: { name: 'Shop', title: '', code: '0001' } };
  const account = { id: 'a', kind: 'node', label: 'Account' };
  const payment = { id: 'p', kind: 'edge', label: 'Payment', from: 'a', to: 'm' };
  const orphan = { id: 'o', kind: 'edge', label: 'Payment', from: 'm', to: 'unknown' };
  const elements = [merchant, account, payment, orphan];
  assert.equal(graphLabel(merchant), 'Shop');
  assert.equal(graphLabel(merchant, 'code'), '0001');
  assert.equal(graphLabel(merchant, 'title'), 'Merchant');
  assert.equal(graphLabel(merchant, null), 'Merchant');
  assert.deepEqual(visibleGraphElements(elements, new Set(['edge:Payment'])), [merchant, account]);
  assert.deepEqual(visibleGraphElements(elements, new Set(['node:Merchant'])), [account]);
  assert.deepEqual(visibleGraphElements(elements, new Set(['edge:Merchant'])), elements);
});

test('a detail read hydrates an existing edge even when no neighbors are returned', () => {
  const edge = { id: 'p', kind: 'edge', label: 'Payment', from: 'a', to: 'm', directed: true, properties: null };
  const detail = { id: edge.id, kind: 'edge', label: edge.label, properties: { amount: '55.000' } };
  const merged = mergePage([edge], detail, []);
  assert.deepEqual(merged.elements, [{ ...edge, properties: detail.properties, property_preview: undefined }]);
  assert.equal(merged.added, 0);
});

test('unnamed canvas elements show business keys only for automatic captions', () => {
  const account = { kind: 'node', label: 'Account', key: ['1', '10'], properties: { alias: 'Household' } };
  assert.equal(graphCaption(account), 'Account [1,10]');
  assert.equal(graphCaption(account, null), 'Account');
  assert.equal(graphCaption(account, 'alias'), 'Household');
  assert.equal(graphCaption(account, 'missing'), 'Account');
  assert.equal(graphCaption({ ...account, properties: { name: 'Savings' } }), 'Savings');
  const edge = { kind: 'edge', label: 'Transfer', key: ['1', '2'], properties: null };
  assert.equal(graphCaption(edge), 'Transfer [1,2]');
  assert.equal(graphCaption({ ...edge, transient: true }), 'Transfer');
});

test('dense rendering retains each subpath and the search anchors of reversed parallel edges', () => {
  const a = { x: 0, y: 0 }, b = { x: 100, y: 0 };
  const edges = edgeLanes([{ id: 'first', from: 'a', to: 'b' }, { id: 'second', from: 'b', to: 'a' },
    { id: 'third', from: 'a', to: 'b' }]);
  const curves = edges.map(edge => edgeCurve(edge, edge.from === 'a' ? a : b, edge.to === 'a' ? a : b));
  const paths = curves.map(curve => curve.path);
  assert.equal(new Set(curves.map(curve => curve.label.y)).size, 3);
  const packed = packPaths(paths, 2);
  assert.equal(packed.length, 2);
  assert.equal(packed.join(' '), paths.join(' '));
});

test('parallel transfer labels have separate pointer targets in every orientation', () => {
  const start = { x: 0, y: 0 };
  const lanes = edgeLanes([{ id: '100', from: 'a', to: 'b' }, { id: '200', from: 'a', to: 'b' },
    { id: '300', from: 'b', to: 'a' }]);
  for (const end of [{ x: 160, y: 0 }, { x: 0, y: 160 }, { x: 130, y: -80 }]) {
    const labels = lanes.map(edge => edge.from === 'a' ? edgeCurve(edge, start, end).label : edgeCurve(edge, end, start).label);
    labels.forEach((label, i) => {
      for (const other of labels.slice(0, i)) {
        assert.ok(Math.abs(label.x - other.x) >= 120 || Math.abs(label.y - other.y) >= 24);
      }
    });
  }
});

test('a three-account transfer cycle leaves all three relationships visible in radial layout', () => {
  const vertices = ['a', 'b', 'c'].map(id => ({ id, kind: 'node' }));
  const edges = [['a', 'b'], ['b', 'c'], ['c', 'a']].map(([from, to]) => ({ id: from + to, from, to }));
  const points = positions({ vertices, edges }, 'radial');
  for (const [index, edge] of edges.entries()) {
    const a = points.get(edge.from), b = points.get(edge.to), c = points.get(vertices[(index + 2) % 3].id);
    const length = Math.hypot(b.x - a.x, b.y - a.y);
    const distance = Math.abs((b.x - a.x) * (a.y - c.y) - (a.x - c.x) * (b.y - a.y)) / length;
    assert.ok(distance > 15, 'an edge should pass clear of the unrelated account');
  }
});

test('parallel transfers leave node captions and other edge targets clear on small radial graphs', () => {
  const transfers = [['a', 'b'], ['a', 'b'], ['b', 'c'], ['c', 'a']].map(([from, to], id) => ({ id: String(id), from, to }));
  // A parallel pair can occur on any side of the triangle, depending on result order.
  for (const ids of ['ab', 'abc', 'bca', 'cab', 'bac', 'acb', 'cba']) {
    const vertices = [...ids].map(id => ({ id, kind: 'node' }));
    const edges = transfers.filter(({ from, to }) => ids.includes(from) && ids.includes(to));
    const points = positions({ vertices, edges }, 'radial');
    const labels = edgeLanes(edges).map(edge => edgeCurve(edge, points.get(edge.from), points.get(edge.to)).label);
    labels.forEach((label, index) => {
      for (const other of labels.slice(0, index)) {
        assert.ok(Math.abs(label.x - other.x) >= 120 || Math.abs(label.y - other.y) >= 24, 'overlapping transfers: ' + ids);
      }
      for (const node of points.values()) {
        // A 120 × 24 edge label must clear the node and its 136px-wide caption.
        assert.ok(Math.abs(label.x - node.x) >= 128 || Math.abs(label.y - node.y) >= 58, 'obscured account: ' + ids);
      }
    });
  }
});
