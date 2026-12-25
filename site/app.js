/* ==========================================================================
   Klados — Interactive Mascot, Live Cluster Branch Simulator & Docs UX
   ========================================================================== */

(function () {
  'use strict';

  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  /* ------------------------------------------------------------------------
     1. Interactive Mascot: subtle cursor eye tracking + joyful click wiggle
     ------------------------------------------------------------------------ */
  const mascot = document.getElementById('klados-mascot');
  const pupils = document.getElementById('klad-pupils');

  if (mascot && pupils && !prefersReducedMotion) {
    let rafId = null;
    let targetX = 0;
    let targetY = 0;
    let currentX = 0;
    let currentY = 0;

    function animateEyes() {
      currentX += (targetX - currentX) * 0.14;
      currentY += (targetY - currentY) * 0.14;
      pupils.setAttribute('transform', `translate(${currentX.toFixed(2)}, ${currentY.toFixed(2)})`);
      if (Math.abs(targetX - currentX) > 0.04 || Math.abs(targetY - currentY) > 0.04) {
        rafId = requestAnimationFrame(animateEyes);
      } else {
        rafId = null;
      }
    }

    window.addEventListener('pointermove', (e) => {
      const rect = mascot.getBoundingClientRect();
      const cx = rect.left + rect.width * 0.48;
      const cy = rect.top + rect.height * 0.43;
      const dx = e.clientX - cx;
      const dy = e.clientY - cy;
      const dist = Math.hypot(dx, dy) || 1;
      const maxOffset = 4.2;
      const scale = Math.min(dist / 260, 1);
      targetX = (dx / dist) * maxOffset * scale;
      targetY = (dy / dist) * maxOffset * scale;
      if (!rafId) rafId = requestAnimationFrame(animateEyes);
    }, { passive: true });

    mascot.addEventListener('click', () => {
      mascot.classList.remove('wiggle');
      void mascot.offsetWidth;
      mascot.classList.add('wiggle');
      setTimeout(() => mascot.classList.remove('wiggle'), 1200);
    });
  }

  /* ------------------------------------------------------------------------
     2. Copy buttons (Hero inline command + Terminals)
     ------------------------------------------------------------------------ */
  document.querySelectorAll('.copy-inline').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const box = btn.closest('[data-copy-text]');
      const text = box ? box.getAttribute('data-copy-text') : '';
      if (!text) return;
      try {
        await navigator.clipboard.writeText(text);
        const orig = btn.textContent;
        btn.textContent = 'Copied!';
        setTimeout(() => { btn.textContent = orig; }, 1500);
      } catch {
        btn.textContent = 'Failed';
      }
    });
  });

  document.querySelectorAll('.copy-btn').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const terminal = btn.closest('.terminal');
      if (!terminal) return;
      const activePanel = terminal.querySelector('.term-panel.active') || terminal;
      const pre = activePanel.querySelector('pre');
      if (!pre) return;
      const raw = activePanel.getAttribute('data-copy') || pre.textContent.trim().replace(/^\$\s+/gm, '');
      try {
        await navigator.clipboard.writeText(raw);
        const orig = btn.textContent;
        btn.textContent = 'Copied!';
        setTimeout(() => { btn.textContent = orig; }, 1600);
      } catch {
        btn.textContent = 'Copy failed';
      }
    });
  });

  /* ------------------------------------------------------------------------
     3. Terminal CLI / Agent JSON switcher
     ------------------------------------------------------------------------ */
  document.querySelectorAll('[data-term-tabs]').forEach((wrap) => {
    const tabs = wrap.querySelectorAll('.term-tab');
    const panels = wrap.querySelectorAll('.term-panel');
    tabs.forEach((tab) => {
      tab.addEventListener('click', () => {
        const key = tab.getAttribute('data-term');
        tabs.forEach((t) => t.classList.toggle('active', t === tab));
        panels.forEach((p) => p.classList.toggle('active', p.getAttribute('data-term-panel') === key));
      });
    });
  });

  /* ------------------------------------------------------------------------
     4. Live Interactive Cluster Branch Simulator
     ------------------------------------------------------------------------ */
  const simRoot = document.getElementById('branch-sim');
  if (simRoot) {
    const state = {
      swapped: { api: true, billing: true, worker: false },
      mode: 'preview', // 'preview' | 'staging'
      pruned: false,
      animating: false
    };

    const TOTAL_SERVICES = 5; // api, billing, worker, auth, web
    const chips = simRoot.querySelectorAll('.svc-chip');
    const modeBtns = simRoot.querySelectorAll('.mode-btn');
    const sendBtn = document.getElementById('sim-send-btn');
    const pruneBtn = document.getElementById('sim-prune-btn');
    const traceOut = document.getElementById('sim-trace-output');
    const metricSwapped = document.getElementById('metric-swapped');
    const metricSaved = document.getElementById('metric-saved');
    const clientHdrLabel = document.getElementById('client-hdr-label');
    const packet = document.getElementById('sim-packet');

    const el = (id) => document.getElementById(id);

    function renderSim() {
      const activeCount = state.pruned
        ? 0
        : Object.values(state.swapped).filter(Boolean).length;
      const hasBranch = !state.pruned && activeCount > 0;

      // Update service chip aria states
      chips.forEach((chip) => {
        const svc = chip.getAttribute('data-svc');
        chip.setAttribute('aria-pressed', String(!state.pruned && !!state.swapped[svc]));
      });

      // Update mode buttons & client header label
      modeBtns.forEach((b) => {
        b.classList.toggle('active', b.getAttribute('data-mode') === state.mode);
      });
      clientHdrLabel.textContent = state.mode === 'preview' && hasBranch ? 'pr-42' : 'baseline';
      clientHdrLabel.setAttribute('fill', state.mode === 'preview' && hasBranch ? '#FF8E82' : '#98A3B6');

      // Show/hide preview branch zone & nodes
      const branchZone = el('sim-branch-zone');
      branchZone.style.opacity = hasBranch ? '1' : '0.18';

      el('node-api-prev').classList.toggle('pruned', !hasBranch || !state.swapped.api);
      el('node-billing-prev').classList.toggle('pruned', !hasBranch || !state.swapped.billing);
      el('node-worker-prev').classList.toggle('pruned', !hasBranch || !state.swapped.worker);
      el('node-db-prev').classList.toggle('pruned', !hasBranch);
      el('node-redis-prev').classList.toggle('pruned', !hasBranch);

      // Update wires visibility
      const isPrev = state.mode === 'preview' && hasBranch;
      const apiSwap = hasBranch && state.swapped.api;
      const billSwap = hasBranch && state.swapped.billing;
      const workerSwap = hasBranch && state.swapped.worker;

      el('wire-gw-api-prev').style.opacity = apiSwap ? (isPrev ? '1' : '0.3') : '0';
      el('wire-gw-api-base').style.opacity = (!isPrev || !apiSwap) ? '1' : '0.28';

      el('wire-api-bill-prev').style.opacity = (apiSwap && billSwap) ? (isPrev ? '1' : '0.28') : '0';
      el('wire-api-prev-bill-base').style.opacity = (apiSwap && !billSwap) ? (isPrev ? '0.95' : '0.2') : '0';
      el('wire-api-base-bill-prev').style.opacity = (!apiSwap && billSwap) ? (isPrev ? '0.95' : '0.2') : '0';
      el('wire-api-bill-base').style.opacity = (!isPrev || (!apiSwap && !billSwap)) ? '1' : '0.25';

      el('wire-bill-prev-auth').style.opacity = billSwap ? (isPrev ? '1' : '0.25') : '0';
      el('wire-bill-base-auth').style.opacity = (!isPrev || !billSwap) ? '1' : '0.28';
      el('wire-prev-state').style.opacity = (apiSwap || billSwap) ? (isPrev ? '1' : '0.25') : '0';
      el('wire-worker-redis').style.opacity = workerSwap ? '0.95' : '0';

      // Prune button label
      pruneBtn.textContent = state.pruned ? 'Sprout PR #42' : 'Merge & prune';

      // Metrics
      const savedPct = Math.round(((TOTAL_SERVICES - activeCount) / TOTAL_SERVICES) * 100);
      metricSwapped.textContent = `${activeCount} / ${TOTAL_SERVICES} services`;
      metricSaved.textContent = hasBranch ? `${savedPct}%` : '100% (pruned)';

      // Live trace summary
      if (state.pruned) {
        traceOut.innerHTML =
          '<span class="trace-pill trace-pill-neutral">pr-42 pruned</span>' +
          '<span>Preview pods, Postgres branch &amp; ephemeral Redis cleanly removed.</span>';
      } else if (!hasBranch || state.mode === 'staging') {
        traceOut.innerHTML =
          '<span class="trace-pill trace-pill-neutral">baseline cluster</span>' +
          '<span>Gateway → api → billing → auth → baseline-pg (untouched)</span>';
      } else {
        const hops = [];
        hops.push(apiSwap ? 'api-pr-42' : 'api (shared)');
        hops.push(billSwap ? 'billing-pr-42' : 'billing (shared)');
        hops.push('auth (shared)');
        hops.push('pg:prev_pr_42');
        traceOut.innerHTML =
          '<span class="trace-pill trace-pill-coral">x-preview-id: pr-42</span>' +
          `<span>${hops.join(' → ')}</span>`;
      }
    }

    function flashNode(id, coral) {
      const node = el(id);
      if (!node) return;
      const cls = coral ? 'pulse-hit-coral' : 'pulse-hit';
      node.classList.add(cls);
      setTimeout(() => node.classList.remove(cls), 480);
    }

    function animatePacketAlong(points, isPreview) {
      if (prefersReducedMotion) {
        points.forEach((pt) => { if (pt.hit) flashNode(pt.hit, !isPreview); });
        return;
      }
      state.animating = true;
      packet.setAttribute('fill', isPreview ? '#2DD4A0' : '#94A3B8');
      packet.setAttribute('filter', isPreview ? 'url(#glow-jade)' : 'none');
      packet.setAttribute('opacity', '1');

      let seg = 0;
      let segStart = performance.now();
      const segDuration = 290;

      function step(now) {
        if (seg >= points.length - 1) {
          packet.setAttribute('opacity', '0');
          state.animating = false;
          return;
        }
        const t = Math.min((now - segStart) / segDuration, 1);
        const eased = t < 0.5 ? 2 * t * t : 1 - Math.pow(-2 * t + 2, 2) / 2;
        const a = points[seg];
        const b = points[seg + 1];
        const x = a.x + (b.x - a.x) * eased;
        const y = a.y + (b.y - a.y) * eased;
        packet.setAttribute('cx', x.toFixed(1));
        packet.setAttribute('cy', y.toFixed(1));

        if (t >= 1) {
          if (b.hit) flashNode(b.hit, b.coral);
          seg += 1;
          segStart = now;
        }
        requestAnimationFrame(step);
      }

      if (points[0].hit) flashNode(points[0].hit, isPreview);
      requestAnimationFrame(step);
    }

    function fireRequest() {
      if (state.animating) return;
      const activeCount = state.pruned ? 0 : Object.values(state.swapped).filter(Boolean).length;
      const isPrev = state.mode === 'preview' && activeCount > 0;
      const apiSwap = isPrev && state.swapped.api;
      const billSwap = isPrev && state.swapped.billing;

      const path = [
        { x: 68, y: 156, hit: 'node-client', coral: isPrev },
        { x: 207, y: 156, hit: 'node-gw' },
        apiSwap
          ? { x: 370, y: 242, hit: 'node-api-prev' }
          : { x: 370, y: 90, hit: 'node-api-base' },
        billSwap
          ? { x: 547, y: 242, hit: 'node-billing-prev' }
          : { x: 547, y: 90, hit: 'node-billing-base' },
        { x: 717, y: 90, hit: 'node-auth-base', coral: isPrev },
        isPrev && (apiSwap || billSwap)
          ? { x: 880, y: 226, hit: 'node-db-prev' }
          : { x: 880, y: 90, hit: 'node-db-base' }
      ];

      animatePacketAlong(path, isPrev);
    }

    chips.forEach((chip) => {
      chip.addEventListener('click', () => {
        const svc = chip.getAttribute('data-svc');
        if (state.pruned) {
          state.pruned = false;
          state.swapped = { api: false, billing: false, worker: false };
          state.swapped[svc] = true;
        } else {
          state.swapped[svc] = !state.swapped[svc];
        }
        renderSim();
      });
    });

    modeBtns.forEach((btn) => {
      btn.addEventListener('click', () => {
        state.mode = btn.getAttribute('data-mode');
        renderSim();
        fireRequest();
      });
    });

    sendBtn.addEventListener('click', fireRequest);

    pruneBtn.addEventListener('click', () => {
      state.pruned = !state.pruned;
      if (!state.pruned && !Object.values(state.swapped).some(Boolean)) {
        state.swapped = { api: true, billing: true, worker: false };
      }
      renderSim();
    });

    renderSim();

    // Gentle auto-demonstration once simulator scrolls into view
    if ('IntersectionObserver' in window && !prefersReducedMotion) {
      let playedOnce = false;
      const obs = new IntersectionObserver((entries) => {
        if (entries[0].isIntersecting && !playedOnce) {
          playedOnce = true;
          setTimeout(fireRequest, 500);
          obs.disconnect();
        }
      }, { threshold: 0.45 });
      obs.observe(simRoot);
    }
  }

  /* ------------------------------------------------------------------------
     5. Docs page search filter & active sidebar section tracking
     ------------------------------------------------------------------------ */
  const searchInput = document.getElementById('docs-search');
  if (searchInput) {
    const sections = Array.from(document.querySelectorAll('.docs-section'));
    const links = Array.from(document.querySelectorAll('.sidebar-link'));

    searchInput.addEventListener('input', () => {
      const q = searchInput.value.trim().toLowerCase();
      sections.forEach((sec) => {
        const match = !q || sec.textContent.toLowerCase().includes(q);
        sec.classList.toggle('hidden', !match);
      });
    });

    if ('IntersectionObserver' in window) {
      const observer = new IntersectionObserver(
        (entries) => {
          entries.forEach((entry) => {
            if (entry.isIntersecting) {
              const id = entry.target.getAttribute('id');
              links.forEach((l) => l.classList.toggle('active', l.getAttribute('href') === '#' + id));
            }
          });
        },
        { rootMargin: '-20% 0px -70% 0px' }
      );
      sections.forEach((s) => observer.observe(s));
    }
  }
})();
