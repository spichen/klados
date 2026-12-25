// Tab switching for code examples
document.querySelectorAll('[data-tabs]').forEach((group) => {
  const buttons = group.querySelectorAll('.tab-btn');
  const panels = group.querySelectorAll('.tab-panel');
  buttons.forEach((btn) => {
    btn.addEventListener('click', () => {
      const target = btn.getAttribute('data-tab');
      buttons.forEach((b) => b.classList.toggle('active', b === btn));
      panels.forEach((p) => p.classList.toggle('active', p.getAttribute('data-panel') === target));
    });
  });
});

// Copy-to-clipboard buttons
document.querySelectorAll('.copy-btn').forEach((btn) => {
  btn.addEventListener('click', async () => {
    const terminal = btn.closest('.terminal');
    const pre = terminal && terminal.querySelector('pre');
    if (!pre) return;
    try {
      await navigator.clipboard.writeText(pre.textContent.trim());
      const prev = btn.textContent;
      btn.textContent = 'Copied!';
      setTimeout(() => { btn.textContent = prev; }, 1600);
    } catch {
      btn.textContent = 'Copy failed';
    }
  });
});

// Client-side docs search & active sidebar link tracking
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
