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
      mode: 'preview', // 'preview' | 'baseline'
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
      pruneBtn.textContent = state.pruned ? 'Restore PR #42' : 'Merge and prune';

      // Metrics
      const savedPct = Math.round(((TOTAL_SERVICES - activeCount) / TOTAL_SERVICES) * 100);
      metricSwapped.textContent = `${activeCount} / ${TOTAL_SERVICES} services`;
      metricSaved.textContent = hasBranch ? `${savedPct}%` : '100% (pruned)';

      // Live trace summary
      if (state.pruned) {
        traceOut.innerHTML =
          '<span class="trace-pill trace-pill-neutral">pr-42 pruned</span>' +
          '<span>Preview pods, PostgreSQL branch, and ephemeral Redis removed.</span>';
      } else if (!hasBranch || state.mode === 'baseline') {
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
     5. Multi-page Docs: Cross-page search, On-page TOC, and mobile sidebar
     ------------------------------------------------------------------------ */
  const DOCS_INDEX = [
    { title: 'Overview & installation', page: 'Getting started', href: 'index.html', keywords: 'install kubectl helm cli quickstart overview first preview' },
    { title: 'Install klados-operator', page: 'Getting started', href: 'index.html#install', keywords: 'kubectl apply install.yaml helm oci ghcr klados-system crds' },
    { title: 'Install the klados CLI', page: 'Getting started', href: 'index.html#install-cli', keywords: 'install.sh curl macos linux binary --operator' },
    { title: 'Quickstart: first preview', page: 'Getting started', href: 'index.html#quickstart', keywords: 'klados up swap wait json down lifecycle' },
    { title: 'Proxy, ServiceProfiles, and Policies', page: 'Architecture & routing', href: 'architecture.html#proxy-profiles', keywords: 'klados-proxy serviceprofile kladospolicy kladosclusterpolicy cel validatingadmissionpolicy hooks idleSleepAfter' },
    { title: 'GAMMA service mesh and W3C baggage', page: 'Architecture & routing', href: 'architecture.html#mesh-requirements', keywords: 'gamma istio cilium linkerd httproute meshRouting baggage rewriteServiceUrls east-west' },
    { title: 'Why PostgreSQL and Redis use env injection', page: 'Architecture & routing', href: 'architecture.html#db-redis-why', keywords: 'database_url redis_url wire protocol tcp connection pool bullmq background worker' },
    { title: 'Safety, background sweeps & RBAC', page: 'Architecture & routing', href: 'architecture.html#safety', keywords: 'cloneable unsafe-to-clone background sweepers cronjob rbac same-namespace' },
    { title: 'Comparison with mirrord', page: 'Architecture & routing', href: 'architecture.html#vs-mirrord', keywords: 'mirrord preview environments db_branches mirrord-agent license apache-2.0' },
    { title: 'Stateful services overview', page: 'Stateful services', href: 'stateful-services.html', keywords: 'stateful services databases caches queues storage secrets hooks volumeOverrides ephemeralServices externalSecrets secretOverrides' },
    { title: 'Composable stateful primitives', page: 'Stateful services', href: 'stateful-services.html#extensibility', keywords: 's3 minio kafka redpanda vault openbao eso opensearch mongodb mysql hooks preProvision postTeardown ephemeralPVC ephemeralServices externalSecrets secretOverrides' },
    { title: 'PostgreSQL branching modes', page: 'Stateful services · PostgreSQL', href: 'postgres.html#modes', keywords: 'postgres postgresql ephemeral-schema pg18-reflink snapshot-clone shared cnpg cloudnativepg barman rds' },
    { title: 'PostgreSQL ephemeral-schema mode', page: 'Stateful services · PostgreSQL', href: 'postgres.html#ephemeral-schema', keywords: 'copyMode empty schema data seedTables migrationTables prisma drizzle' },
    { title: 'PostgreSQL pg18-reflink & lock-free template', page: 'Stateful services · PostgreSQL', href: 'postgres.html#pg18-reflink', keywords: 'file_copy_method clone xfs btrfs zfs templateDatabase cronjob least-privilege role' },
    { title: 'PostgreSQL snapshot-clone & autoLatestSnapshot', page: 'Stateful services · PostgreSQL', href: 'postgres.html#snapshot-clone', keywords: 'volumesnapshot csi scheduledbackup recovery walStorage' },
    { title: 'PostgreSQL multi-DB & split env vars', page: 'Stateful services · PostgreSQL', href: 'postgres.html#multi-db', keywords: 'databases multi-cluster splitEnv hostEnv portEnv shared' },
    { title: 'Redis isolation modes', page: 'Stateful services · Redis', href: 'redis.html#modes', keywords: 'redis ephemeral logical-db bullmq streams pubsub' },
    { title: 'Redis ephemeral mode', page: 'Stateful services · Redis', href: 'redis.html#ephemeral', keywords: 'redis-prev networkPolicy auth maxMemory noeviction bullmq pubsub' },
    { title: 'Redis logical-db mode (shared standalone)', page: 'Stateful services · Redis', href: 'redis.html#logical-db', keywords: 'logical-db klados-redis-leases authSecretRef tls rediss flushdb' },
    { title: 'Redis Cluster note', page: 'Stateful services · Redis', href: 'redis.html#limitations', keywords: 'redis cluster select topology standalone' },
    { title: 'Vault, OpenBao & External Secrets Operator', page: 'Stateful services · Vault & OpenBao', href: 'vault.html', keywords: 'vault openbao hashicorp eso external-secrets secretstore externalsecret kv transit pki database' },
    { title: 'Ephemeral OpenBao with Declarative Self-Init', page: 'Stateful services · Vault & OpenBao', href: 'vault.html#openbao-ephemeral', keywords: 'openbao self-init initialize hcl kv transit pki database postgres generatedSecrets configFiles' },
    { title: 'Ephemeral HashiCorp Vault OSS & shared namespaces', page: 'Stateful services · Vault & OpenBao', href: 'vault.html#vault-oss', keywords: 'hashicorp vault oss enterprise namespace preProvision postTeardown bao' },
    { title: 'ESO cloning & secretOverrides', page: 'Stateful services · Vault & OpenBao', href: 'vault.html#eso-and-secret-overrides', keywords: 'externalSecrets autoDiscover secretStoreRef clusterSecretStore secretOverrides rewire' },
    { title: 'MinIO & S3 object storage isolation', page: 'Stateful services · MinIO & S3', href: 'minio.html', keywords: 'minio s3 object storage buckets mc ephemeralServices aws r2' },
    { title: 'Ephemeral MinIO pod per preview', page: 'Stateful services · MinIO & S3', href: 'minio.html#ephemeral-minio', keywords: 'minio ephemeral root_password s3_endpoint console 9000 9001 mc mb mirror' },
    { title: 'Shared MinIO / AWS S3 bucket hooks', page: 'Stateful services · MinIO & S3', href: 'minio.html#shared-s3', keywords: 'shared minio aws s3 bucket preProvision postTeardown klados_output_file' },
    { title: 'Cloning Kubernetes StatefulSets', page: 'Stateful services · StatefulSets & Ephemeral', href: 'statefulsets.html#statefulset-cloning', keywords: 'statefulset workloadKind headless service volumeClaimTemplates statefulset-pvc volumeOverrides ephemeralPVC sharedName subPath' },
    { title: 'Kafka/Redpanda, MongoDB, MySQL & OpenSearch blueprints', page: 'Stateful services · StatefulSets & Ephemeral', href: 'statefulsets.html#blueprints', keywords: 'ephemeralServices kafka redpanda mongodb mysql mariadb opensearch elasticsearch generic branch' },
    { title: 'Template placeholder reference', page: 'Stateful services · StatefulSets & Ephemeral', href: 'statefulsets.html#placeholders', keywords: 'placeholders template previewName serviceURL generatedSecret postgresHost hookOutput ephemeralService' },
    { title: 'Custom DB & Redis environment variables', page: 'Zero-code integration', href: 'zero-code.html#custom-env', keywords: 'envVarName envVarNames splitEnv DB_HOST init containers migrations' },
    { title: 'W3C baggage & OpenTelemetry propagation', page: 'Zero-code integration', href: 'zero-code.html#header-propagation', keywords: 'opentelemetry otel_propagators tracecontext baggage auto-instrumentation' },
    { title: 'Node.js NODE_OPTIONS preload script', page: 'Zero-code integration', href: 'zero-code.html#node-preload', keywords: 'asynclocalstorage propagate.cjs node_options configmap http' },
    { title: 'Helm chart & manifest diffs', page: 'Core concepts · Helm & manifest diffs', href: 'helm-and-manifests.html', keywords: 'helm chart manifest diff podSpecPatch createIfMissing httpRouteOverrides kustomize yaml klados diff' },
    { title: 'klados diff & up Helm flags', page: 'Core concepts · Helm & manifest diffs', href: 'helm-and-manifests.html#cli-workflow', keywords: 'klados diff --helm-chart --helm-base-ref --manifests --base-manifests --on-unsupported-diff' },
    { title: 'Manifest override security & KladosPolicy', page: 'Core concepts · Helm & manifest diffs', href: 'helm-and-manifests.html#security', keywords: 'blockManifestOverrides blockNewWorkloads securityContext serviceAccountName hostPath pvc' },
    { title: 'Local hot-reload development (klados dev)', page: 'Core concepts · Local hot-reload', href: 'local-dev.html', keywords: 'local dev hot reload klados dev tunnel sync yamux port-forward klados-tunnel monorepo' },
    { title: 'Monorepo klados.yaml & multi-service dev', page: 'Core concepts · Local hot-reload', href: 'local-dev.html#klados-yaml', keywords: 'klados.yaml monorepo mixed workload web api worker sync air vite nextjs ide env-file' },
    { title: 'Multi-developer concurrency & dev security policies', page: 'Core concepts · Local hot-reload', href: 'local-dev.html#multi-dev', keywords: 'multi developer shared cluster conflict allowDevMode blockDevSyncMode blockDevFileExport redactDevEnvKeys' },
    { title: 'CI/CD overview & RBAC setup', page: 'CI/CD', href: 'ci.html', keywords: 'ci cd pipeline automation kubeconfig klados-agent role serviceaccount' },
    { title: 'Least-privilege klados-agent RBAC', page: 'CI/CD', href: 'ci.html#rbac', keywords: 'serviceaccount role rolebinding kubeconfig preview_kubeconfig secret token' },
    { title: 'CI policy guardrails', page: 'CI/CD', href: 'ci.html#guardrails', keywords: 'kladospolicy allowedImageRegistries maxPreviewsPerNamespace maxTtl requireServiceProfile' },
    { title: 'Structured JSON output for CI', page: 'CI/CD', href: 'ci.html#json-output', keywords: 'json jq previewUrl routingHeader curlExample postgresDatabase redisService' },
    { title: 'GitHub Actions integration', page: 'CI/CD · GitHub Actions', href: 'ci-github.html', keywords: 'github actions workflow pull_request ghcr comment environment teardown' },
    { title: 'GitHub Actions complete PR workflow', page: 'CI/CD · GitHub Actions', href: 'ci-github.html#workflow', keywords: 'pull_request opened synchronize closed deploy-preview teardown-preview sticky comment' },
    { title: 'GitHub Actions container image & security', page: 'CI/CD · GitHub Actions', href: 'ci-github.html#pr-comment', keywords: 'github-script updateComment environment url concurrency fork pull_request_target' },
    { title: 'GitLab CI integration', page: 'CI/CD · GitLab CI', href: 'ci-gitlab.html', keywords: 'gitlab ci merge_request_event environments on_stop auto_stop_in dotenv' },
    { title: 'GitLab CI complete MR pipeline', page: 'CI/CD · GitLab CI', href: 'ci-gitlab.html#pipeline', keywords: 'gitlab-ci.yml docker build push deploy_preview stop_preview klados-proxy gateway' },
    { title: 'GitLab Dynamic Environments & auto teardown', page: 'CI/CD · GitLab CI', href: 'ci-gitlab.html#environments', keywords: 'dotenv preview_url on_stop auto_stop_in allow_failure git_strategy none' },
    { title: 'Monorepo previews overview', page: 'Monorepo', href: 'monorepo.html', keywords: 'monorepo multi-service swap affected changed apps serviceprofile' },
    { title: 'Monorepo path filtering (GitHub Actions)', page: 'Monorepo', href: 'monorepo.html#path-filter', keywords: 'paths-filter dorny multi-service swap github actions' },
    { title: 'Nx monorepo integration', page: 'Monorepo · Nx', href: 'monorepo-nx.html', keywords: 'nx monorepo affected projects show app_deployments_map' },
    { title: 'Nx GitLab CI drop-in template', page: 'Monorepo · Nx', href: 'monorepo-nx.html#gitlab-template', keywords: 'gitlab-ci.preview.yml nx show projects affected app_deployments_map include' },
    { title: 'Nx with GitHub Actions', page: 'Monorepo · Nx', href: 'monorepo-nx.html#github-nx', keywords: 'nx github actions affected fetch-depth swap' },
    { title: 'Runtimes & CRDs overview', page: 'Runtimes & CRDs', href: 'runtimes.html', keywords: 'runtimes crds operators control plane hooks configMapOverrides fqdn baseline image inheritance' },
    { title: 'Cross-namespace runtime checklist', page: 'Runtimes & CRDs', href: 'runtimes.html#cross-namespace', keywords: 'cross-namespace fqdn svc.cluster.local networkpolicy idleSleepAfter callbacks' },
    { title: 'Agent Substrate integration', page: 'Runtimes & CRDs · Agent Substrate', href: 'agent-substrate.html', keywords: 'agent substrate actor actortemplate in-cluster routing hooks serviceprofile' },
    { title: 'Agent Substrate three-leg routing model', page: 'Runtimes & CRDs · Agent Substrate', href: 'agent-substrate.html#routing-model', keywords: 'agent substrate routing proxy baggage fqdn callbacks rewriteServiceUrls' },
    { title: 'Actor & ActorTemplate-only PRs (baseline image)', page: 'Runtimes & CRDs · Agent Substrate', href: 'agent-substrate.html#actor-only-prs', keywords: 'actor actortemplate baseline image inheritance swap without image' },
    { title: 'PreviewEnvironment CRD reference', page: 'Reference', href: 'reference.html#previewenvironment', keywords: 'crd previewenvironment prev baseNamespace services routing postgres redis hooks ttl' },
    { title: 'ServiceProfile CRD reference', page: 'Reference', href: 'reference.html#serviceprofile', keywords: 'serviceprofile sp lockOverrides volumeOverrides configMapOverrides preProvision postTeardown' },
    { title: 'KladosPolicy & KladosClusterPolicy reference', page: 'Reference', href: 'reference.html#kladospolicy', keywords: 'kladospolicy kpol kcpol requireServiceProfile blockCustomHooks allowedPostgresModes' },
    { title: 'klados CLI reference', page: 'Reference', href: 'reference.html#cli', keywords: 'klados up status renew list logs down version swap flags' }
  ];

  const searchInput = document.getElementById('docs-search');
  const searchResults = document.getElementById('docs-search-results');

  if (searchInput && searchResults) {
    function renderSearchResults(query) {
      const q = query.trim().toLowerCase();
      if (!q) {
        searchResults.classList.remove('open');
        searchResults.innerHTML = '';
        return;
      }
      const tokens = q.split(/\s+/).filter(Boolean);
      const matches = DOCS_INDEX.filter((item) => {
        const haystack = `${item.title} ${item.page} ${item.keywords}`.toLowerCase();
        return tokens.every((t) => haystack.includes(t));
      }).slice(0, 8);

      if (matches.length === 0) {
        searchResults.innerHTML = '<div class="docs-search-empty">No matching docs found.</div>';
      } else {
        searchResults.innerHTML = matches
          .map(
            (m) =>
              `<a class="docs-search-item" href="${m.href}">` +
              `<span class="docs-search-item-title">${m.title}</span>` +
              `<span class="docs-search-item-meta">${m.page}</span>` +
              `</a>`
          )
          .join('');
      }
      searchResults.classList.add('open');
    }

    searchInput.addEventListener('input', () => renderSearchResults(searchInput.value));
    searchInput.addEventListener('focus', () => {
      if (searchInput.value.trim()) renderSearchResults(searchInput.value);
    });

    document.addEventListener('click', (e) => {
      if (!e.target.closest('.docs-search-wrap')) {
        searchResults.classList.remove('open');
      }
    });

    document.addEventListener('keydown', (e) => {
      if (e.key === '/' && document.activeElement !== searchInput && !/INPUT|TEXTAREA/.test(document.activeElement.tagName)) {
        e.preventDefault();
        searchInput.focus();
      } else if (e.key === 'Escape' && document.activeElement === searchInput) {
        searchResults.classList.remove('open');
        searchInput.blur();
      }
    });
  }

  // Mobile sidebar toggle
  const sidebarToggle = document.getElementById('docs-sidebar-toggle');
  const sidebarNav = document.getElementById('docs-sidebar-nav');
  if (sidebarToggle && sidebarNav) {
    sidebarToggle.addEventListener('click', () => {
      const open = sidebarNav.classList.toggle('open');
      sidebarToggle.setAttribute('aria-expanded', String(open));
    });
  }

  // On-page Table of Contents scroll spy
  const tocLinks = Array.from(document.querySelectorAll('.docs-toc-link'));
  const docSections = Array.from(document.querySelectorAll('.docs-section[id]'));
  if (tocLinks.length > 0 && docSections.length > 0 && 'IntersectionObserver' in window) {
    const tocObserver = new IntersectionObserver(
      (entries) => {
        entries.forEach((entry) => {
          if (entry.isIntersecting) {
            const id = entry.target.getAttribute('id');
            tocLinks.forEach((l) => l.classList.toggle('active', l.getAttribute('href') === '#' + id));
          }
        });
      },
      { rootMargin: '-18% 0px -70% 0px' }
    );
    docSections.forEach((s) => tocObserver.observe(s));
  }
})();
