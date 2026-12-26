const $ = (q) => document.querySelector(q),
  calm = matchMedia('(prefers-reduced-motion:reduce)').matches;
const S = ['web', 'api', 'auth', 'billing'],
  on = new Set(['api', 'billing']);
const list = (a) => (a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' and ' + a.at(-1));

/* the scene: one button per service, with its staging block, its preview block and the empty slot */
const cols = [...S, 'postgres'].map((n, i) => {
  const pg = i === 4,
    e = document.createElement(pg ? 'div' : 'button'),
    k = pg ? 'drum' : 'cube';
  e.className = 'col';
  e.style.setProperty('--i', i);
  e.innerHTML = `<span class="sh"></span>${pg ? '' : `<span class="slot" aria-hidden="true">+ ${n}</span>`}<span class="bl stg" aria-hidden="true"><img src="home/${k}_i.webp" alt=""><span>${n}</span></span><span class="bl pre" aria-hidden="true"><img src="home/${k}_c.webp" alt=""><span>${n}</span></span>`;
  if (!pg) {
    e.setAttribute('aria-label', n + ' changed in pr-42');
    e.onclick = () => {
      if (on.has(n) && on.size === 1)
        return tell('A preview needs at least one changed service. Add another before you remove ' + n + '.');
      on.has(n) ? on.delete(n) : on.add(n);
      stop();
      draw(true);
    };
  }
  $('.cols').append(e);
  return e;
});
const mine = (i) => on.has(S[Math.min(i, 3)]); // Postgres is used by billing, so it branches when billing does
const tell = (h) => {
  $('#said').innerHTML = h;
};
function draw(fresh) {
  cols.forEach((c, i) => {
    const was = c.classList.contains('on');
    c.classList.toggle('on', mine(i));
    c.classList.toggle('new', !!fresh && !was && mine(i));
    if (i < 4) c.setAttribute('aria-pressed', mine(i));
  });
  const y = S.filter((n) => on.has(n)),
    n = S.filter((n) => !on.has(n)),
    pg = on.has('billing');
  tell(
    `<b>pr-42</b> runs its own ${list(pg ? [...y, 'Postgres branch'] : y)}. ${n.length ? `Staging answers for ${list(n)}.` : 'It shares no services with staging, because all four changed.'}${pg ? '' : ' Nothing that changed uses the database, so there is no Postgres branch.'}`,
  );
  $('#cmd').textContent = [
    'klados up pr-42 -n staging',
    ...y.map((s) => `  --swap ${s}=acme/${s}:pr-42,${s === 'web' ? 'route=web-route' : 'mesh=true'}`),
    '  --base-domain staging.acme.dev',
    '  --redis-mode ephemeral',
    ...(pg ? ['  --pg-cluster staging-pg'] : []),
    '  --wait',
  ].join(' \\\n');
}

/* a request: a ball that bounces on whichever block answers, and leaves its route behind */
let run = 0,
  timer;
const svg = $('.trail'),
  bead = $('.bead');
function stop() {
  run++;
  clearTimeout(timer);
  svg.replaceChildren();
  bead.style.opacity = 0;
  cols.forEach((c) => {
    c.classList.remove('hit');
    c.querySelectorAll('.now').forEach((b) => b.classList.remove('now'));
  });
}
function route() {
  const box = $('#playground').getBoundingClientRect(),
    u = cols[0].querySelector('.stg').getBoundingClientRect().width / 1.2;
  const at = (i) => {
    const r = cols[i].getBoundingClientRect(),
      z = (mine(i) ? 1.924 : 0) + 1.06;
    return { x: r.left - box.left + r.width / 2, y: box.height - (0.48 + z) * u };
  };
  const p = [0, 1, 2, 3, 4].map(at);
  return { u, p: [{ x: p[0].x - 1.1 * u, y: p[0].y - 0.1 * u }, ...p] };
}
const hop = (a, b, u, t) => {
  const top = Math.min(a.y, b.y) - 0.12 * u,
    h1 = a.y - top,
    h2 = b.y - top,
    k = Math.sqrt(h1) / (Math.sqrt(h1) + Math.sqrt(h2)),
    y = t < k ? top + h1 * (1 - t / k) ** 2 : top + h2 * ((t - k) / (1 - k)) ** 2;
  return { x: a.x + (b.x - a.x) * t, y: y - 0.1 * u };
};
function dot(q, u) {
  const c = document.createElementNS('http://www.w3.org/2000/svg', 'circle');
  c.setAttribute('cx', q.x);
  c.setAttribute('cy', q.y);
  c.setAttribute('r', Math.max(1.4, 0.022 * u));
  svg.append(c);
}
function trail(a, b, u, from, to) {
  let L = 0,
    p = hop(a, b, u, 0);
  const gap = Math.max(7, 0.1 * u);
  for (let i = 1; i <= 80; i++) {
    const t = i / 80,
      q = hop(a, b, u, t);
    L += Math.hypot(q.x - p.x, q.y - p.y);
    if (L >= gap) {
      L = 0;
      if (t > from && t <= to) dot(q, u);
    }
    p = q;
  }
}
function done() {
  const y = S.filter((n) => on.has(n)),
    n = S.filter((n) => !on.has(n));
  tell(
    `The request reached <b>pr-42</b> for ${list(y)}${n.length ? `, and staging for ${list(n)}` : ''}. ${on.has('billing') ? 'billing used the Postgres branch.' : 'The data came from staging’s Postgres.'}`,
  );
}
function send() {
  stop();
  const me = run,
    { u, p } = route();
  if (calm) {
    for (let i = 0; i < 5; i++) trail(p[i], p[i + 1], u, 0, 1);
    return done();
  }
  let i = 0,
    t0 = performance.now(),
    last = 0;
  const D = 480;
  bead.style.opacity = 1;
  const f = (now) => {
    if (me !== run) return;
    const t = Math.min(1, Math.max(0, (now - t0) / D)),
      q = hop(p[i], p[i + 1], u, t);
    bead.style.transform = `translate(${q.x}px,${q.y}px)`;
    trail(p[i], p[i + 1], u, last, t);
    last = t;
    if (t === 1) {
      const c = cols[i],
        b = c.querySelector(mine(i) ? '.pre' : '.stg');
      c.classList.add('hit');
      b.classList.add('now');
      i++;
      last = 0;
      t0 += D;
      if (now - t0 > D) t0 = now;
      if (i === 5) {
        done();
        smile('#k1');
        smile('#k2');
        return;
      }
    }
    requestAnimationFrame(f);
  };
  requestAnimationFrame(f);
}
$('#send').onclick = () => {
  send();
  const r = $('#playground').getBoundingClientRect();
  if (r.top < 0) scrollBy({ top: r.top - 70, behavior: calm ? 'auto' : 'smooth' });
};

/* Klad */
const smile = (q) => {
  const k = $(q),
    im = k.querySelector('.happy');
  if (!im.naturalWidth) return;
  k.classList.remove('h');
  void k.offsetWidth;
  k.classList.add('h');
  clearTimeout(k.t);
  k.t = setTimeout(() => k.classList.remove('h'), 1500);
};
if (!calm)
  (function blink() {
    setTimeout(
      () => {
        if (!document.hidden)
          document.querySelectorAll('.klad').forEach((k) => {
            k.classList.add('b');
            setTimeout(() => k.classList.remove('b'), 130);
          });
        blink();
      },
      2600 + Math.random() * 3200,
    );
  })();

/* what eight pull requests run */
const PR = [
  ['web'],
  ['api', 'billing'],
  ['auth'],
  ['web', 'api'],
  ['billing'],
  ['api'],
  ['web', 'auth', 'billing'],
  ['api', 'auth'],
];
$('.field thead').innerHTML =
  `<tr><td></td><th class="st" scope="col">staging</th>${PR.map((_, i) => `<th scope="col"><span class="opt">pr-</span>${41 + i}</th>`).join('')}</tr>`;
const cube = (k, a) =>
  `<i><img src="home/cube_${k}_s.webp" alt="${a}" loading="lazy" width="122" height="134"></i>`;
$('.field tbody').innerHTML = S.map(
  (s) =>
    `<tr><th scope="row">${s}</th><td class="st">${cube('i', 'runs')}</td>${PR.map((p) => (p.includes(s) ? `<td>${cube('c', 'own pod')}</td>` : '<td class="no"><i><span class="sr">shared with staging</span></i></td>')).join('')}</tr>`,
).join('');

/* the database */
const ok = 'select count(*)\n  from invoices;\n\n count\n-------\n 48210',
  gone =
    'drop table invoices;\nDROP TABLE\n\nselect count(*)\n  from invoices;\n<span class="er">ERROR: relation "invoices"\ndoes not exist</span>';
const db = (x) => {
  $('#q1').innerHTML = '<b>pr-42</b>\n' + (x ? gone : ok);
  $('#q2').innerHTML = '<b>staging</b>\n' + ok;
  $('#drop').textContent = x ? 'Put the table back' : 'Drop a table in pr-42';
  $('#drop').setAttribute('aria-pressed', x);
  $('#dbc').classList.toggle('gone', x);
};
$('#drop').onclick = () => db($('#drop').getAttribute('aria-pressed') !== 'true');

/* install methods */
const cli = 'curl -fsSL https://klados.io/install.sh | sh',
  M = {
    sh: [
      'curl -fsSL https://klados.io/install.sh \\\n  | sh -s -- --operator',
      'Works on macOS and Linux. It installs the CLI on your machine and the operator in the cluster your kubectl context points to.',
    ],
    helm: [
      'helm install klados \\\n  oci://ghcr.io/spichen/charts/klados \\\n  --namespace klados-system \\\n  --create-namespace\n\n' +
        cli,
      'The first command installs the operator. The second installs the CLI.',
    ],
    kube: [
      'kubectl apply \\\n  -f https://klados.io/install.yaml\n\n' + cli,
      'The first command installs the operator. The second installs the CLI.',
    ],
  };
const pick = (m) => {
  $('#c1').textContent = M[m][0];
  $('#mnote').textContent = M[m][1];
  document.querySelectorAll('[data-m]').forEach((b) => b.setAttribute('aria-pressed', b.dataset.m === m));
};
document.querySelectorAll('[data-m]').forEach((b) => (b.onclick = () => pick(b.dataset.m)));

document.querySelectorAll('[data-copy]').forEach(
  (b) =>
    (b.onclick = async () => {
      const t = $(b.dataset.copy).textContent.trim();
      let good = true;
      try {
        await navigator.clipboard.writeText(t);
      } catch {
        const a = document.createElement('textarea');
        a.value = t;
        a.style.cssText = 'position:fixed;opacity:0';
        document.body.append(a);
        a.select();
        good = document.execCommand('copy');
        a.remove();
      }
      b.textContent = good ? 'Copied' : 'Select it';
      $('#live').textContent = good ? 'Command copied' : 'Copy failed, select the text instead';
      if (good) smile(b.closest('#install') ? '#k3' : innerWidth < 820 ? '#k2' : '#k1');
      clearTimeout(b.t);
      b.t = setTimeout(() => {
        b.textContent = 'Copy';
        $('#live').textContent = '';
      }, 1700);
    }),
);

draw();
db(false);
pick('sh');
addEventListener('load', () => {
  timer = setTimeout(send, 700);
  (self.requestIdleCallback || setTimeout)(() =>
    document.querySelectorAll('.happy').forEach((i) => {
      if (i.closest('.klad').offsetWidth) i.src = i.dataset.src;
    }),
  );
});
let W = innerWidth;
addEventListener('resize', () => {
  if (innerWidth !== W) {
    W = innerWidth;
    stop();
  }
});
