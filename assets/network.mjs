// Project a tilted lattice, then connect selected vertices above the surface.
// Paint once at display resolution; no continuous render loop on idle pages.
const canvas = document.querySelector(".graph-orbit canvas");
const ctx = canvas.getContext("2d");
const tau = Math.PI * 2;
const radius = 285;

function project(longitude, latitude, height = 1) {
  const r = Math.cos(latitude);
  const x = Math.sin(longitude) * r;
  const y = Math.sin(latitude);
  const z = Math.cos(longitude) * r;
  const tilted = .91 * y + .415 * z;
  const depth = .91 * z - .415 * y;
  const scale = radius * height * (1 + depth * .045);
  return [(x * .87 + tilted * .493) * scale, (tilted * .87 - x * .493) * scale, depth];
}

function paint() {
  const size = Math.min(2100, Math.ceil(canvas.clientWidth * Math.min(devicePixelRatio, 2)));
  if (!size || size === canvas.width) return;
  canvas.width = size;
  canvas.height = Math.round(size * .85);
  ctx.setTransform(size / 1000, 0, 0, size / 1000, size * .51, size * .422);
  let seed = 172;
  const random = () => (seed = Math.imul(seed, 16807) >>> 0) / 4294967296;
  function disc(x, y, r, color) {
    ctx.fillStyle = color;
    ctx.beginPath();
    ctx.arc(x, y, r, 0, tau);
    ctx.fill();
  }
  function bloom(x, y, size, color, opacity) {
    const fill = ctx.createRadialGradient(x, y, 0, x, y, size);
    fill.addColorStop(0, 'rgba(' + color + ',' + opacity + ')');
    fill.addColorStop(.35, 'rgba(' + color + ',' + opacity * .32 + ')');
    fill.addColorStop(1, 'rgba(' + color + ',0)');
    disc(x, y, size, fill);
  }
  function line(points, color, thickness) {
    ctx.beginPath();
    for (const [x, y] of points) ctx.lineTo(x, y);
    ctx.strokeStyle = color;
    ctx.lineWidth = thickness;
    ctx.stroke();
  }
  function beacon(x, y, size, mint) {
    const tint = mint ? '15,252,219' : '43,140,255';
    bloom(x, y, size * 7, tint, .68);
    bloom(x, y, size * 2.4, tint, .8);
    disc(x, y, size, mint ? '#5fffea' : '#80ccff');
    disc(x - size * .15, y - size * .18, size * .68, '#efffff');
  }
  ctx.globalCompositeOperation = 'lighter';
  bloom(-70, -90, 425, '0,75,251', .43);
  bloom(210, 50, 310, '0,141,205', .27);
  for (let i = 0; i < 1600; i++) {
    const a = random() * tau;
    const r = radius * (.9 + Math.pow(random(), 1.6) * .9);
    disc(Math.cos(a) * r, Math.sin(a) * r, random() * 1.25, 'rgba(80,180,255,' + random() * .63 + ')');
  }
  // A dense point field reveals the depth of the graph, including its far side.
  for (let row = -77; row <= 77; row++) {
    const lat = row / 78 * Math.PI / 2;
    const n = Math.ceil(296 * Math.cos(lat));
    for (let col = 0; col < n; col++) {
      const lon = col / n * tau;
      const twist = Math.sin(3 * lon + lat * 5) * .032 + Math.cos(5 * lon - lat * 7) * .026;
      const [x, y, z] = project(lon + row * .006, lat + twist, 1 + twist * .74);
      const light = Math.pow(1 - Math.abs(z), 2);
      const ridge = Math.pow(.5 + .5 * Math.sin(12 * lat + 3 * lon + Math.cos(5 * lon)), 2);
      const a = (z < 0 ? .06 : .24) + light * .48 + ridge * .22;
      const green = Math.round(111 + (x / 285 + 1) * 47 + ridge * 20);
      disc(x, y, .47 + .64 * random() + .38 * ridge, 'rgba(32,' + green + ',255,' + a + ')');
    }
  }
  const pts = [];
  for (let i = 0; i < 390; i++) {
    const p = project(random() * tau, Math.asin(random() * 2 - 1), 1 + random() * .12);
    if (p[2] < -.15) continue;
    const [x, y] = p;
    for (const [u, v] of pts) {
      const d = Math.hypot(u - x, v - y);
      if (d > 94 || d < 25) continue;
      line([[x,y],[u,v]], x > 30 ? '#22dbd84a' : '#419dff66', 1.06 - d * .004);
    }
    pts.push(p);
    disc(x, y, 1 + random() * 1.6, '#7cd8ff');
  }
  const hubs = [[-247,-87], [-86,-235], [67,-145], [205,-185], [270,17],
    [125,170], [-68,268], [-192,166], [-140,4], [42,39], [187,83], [-33,141]];
  const links = [[0,1,55],[0,8,54],[0,7,115],[1,2,75],[1,8,-40],[2,3,-38],
    [3,4,80],[4,5,58],[7,6,-72],[8,9,74],[8,7,-36],[8,2,26],[9,2,-58],
    [9,3,46],[9,10,38],[10,4,-18],[10,5,18],[11,9,23],[11,7,34],[11,6,29],[6,5,-84],[11,5,27]];
  for (const [a,b,arch] of links) {
    const [x,y] = hubs[a], [u,v] = hubs[b];
    const d = Math.hypot(x-u,y-v);
    const control = [(x+u)*.5 + (v-y)*arch/d, (y+v)*.5 + (x-u)*arch/d];
    ctx.beginPath();
    ctx.moveTo(x,y);
    ctx.quadraticCurveTo(...control,u,v);
    ctx.strokeStyle = x + u > 140 ? '#28e7e899' : '#57afffb0';
    ctx.lineWidth = 1.65;
    ctx.stroke();
  }
  // Orbit tracks cross behind the globe, growing brighter on the near side.
  for (const [rx,ry,angle,phase] of [[446,130,-.45,.38],[386,159,-.6,.87],[363,178,.54,.14]]) {
    const point = t => [rx*Math.cos(t)*Math.cos(angle)-ry*Math.sin(t)*Math.sin(angle),
      rx*Math.cos(t)*Math.sin(angle)+ry*Math.sin(t)*Math.cos(angle)];
    const grad = ctx.createLinearGradient(-rx, 0, rx, 0);
    grad.addColorStop(0, '#3089ff55'); grad.addColorStop(.48, '#218cffdd'); grad.addColorStop(1, '#36f1d880');
    for (let i = 0; i < 2; i++) {
      line(Array.from({length:161}, (_,j) => point((i + j/160) * Math.PI)), i ? '#549cff36' : grad, i ? .9 : 1.45);
    }
    for (let i=0; i<650; i++) {
      const [x,y] = point(random() * Math.PI);
      const spread = random() ** 3 * 29;
      disc(x+spread*(random()-.5),y+spread*(random()-.5),.3+random()*.95,'#64dfff95');
    }
    beacon(...point(phase * Math.PI),4.5,true);
  }
  hubs.forEach(([x,y],i) => beacon(x,y,[2,4,5,7,8,9].includes(i) ? 7.2 : 4.7, x > 90 || i === 7));
}
if (ctx) {
  canvas.width = 0;
  paint();
  new ResizeObserver(paint).observe(canvas);
}
