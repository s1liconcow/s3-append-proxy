// Search, copy buttons, the table of contents and links to source files.
{
  const make = (tag, props = {}, ...kids) => {
    const node = Object.assign(document.createElement(tag), props);
    node.append(...kids);
    return node;
  };

  // Copy buttons
  for (const pre of document.querySelectorAll("pre")) {
    if (pre.dataset.copy === "off") continue;
    const frame = make("div", { className: "copyable" });
    (pre.closest(".highlighter-rouge") || pre).before(frame);
    const button = make("button", { type: "button", className: "copy", textContent: "Copy" });
    button.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(pre.innerText.trimEnd());
        button.textContent = "Copied";
      } catch {
        button.textContent = "Select and copy";
      }
      setTimeout(() => { button.textContent = "Copy"; }, 1600);
    });
    frame.append(pre.closest(".highlighter-rouge") || pre, button);
    pre.tabIndex = 0;
  }

  const docs = document.querySelector(".docs");
  if (docs) {
    for (const table of docs.querySelectorAll(".prose table")) {
      const frame = make("div", { className: "scroll" });
      table.before(frame);
      frame.append(table);
    }

    // The site also holds the repository's files. Show source files on GitHub instead of downloading them.
    const { root, repo } = docs.dataset;
    for (const link of docs.querySelectorAll(".prose a[href]")) {
      const url = new URL(link.href);
      if (url.origin !== location.origin || !url.pathname.startsWith(root)) continue;
      const page = /(\/|\.html)$/.test(url.pathname) && !url.pathname.includes("/verification/evidence/");
      if (page || url.pathname === location.pathname) continue;
      link.href = repo + url.pathname.slice(root.length) + url.hash;
    }

    const heads = [...docs.querySelectorAll(".prose h2[id]")];
    if (heads.length > 1) {
      const toc = docs.querySelector(".toc");
      toc.append(make("p", { textContent: "On this page" }),
        make("ul", {}, ...heads.map((h) => make("li", {}, make("a", { href: `#${h.id}`, textContent: h.textContent })))));
      toc.hidden = false;
    }
    const side = docs.querySelector(".side");
    const narrow = matchMedia("(max-width: 900px)");
    const fold = () => { side.open = !narrow.matches; };
    narrow.addEventListener("change", fold);
    fold();
    const current = side.querySelector("[aria-current]");
    if (current && !narrow.matches) side.scrollTop = current.offsetTop - side.clientHeight / 2;
  }

  // Search
  const input = document.getElementById("search");
  const found = document.getElementById("found");
  let pages;
  const load = () => (pages ??= fetch(input.dataset.index).then((reply) => {
    if (!reply.ok) throw new Error(`HTTP ${reply.status}`);
    return reply.json();
  }).catch((error) => { pages = undefined; throw error; }));

  const show = (items) => { found.replaceChildren(...items); found.hidden = items.length === 0; };
  const run = async () => {
    const query = input.value.trim().toLowerCase();
    if (query.length < 2) return show([]);
    let all;
    try {
      all = await load();
    } catch {
      return show([make("li", { className: "none", textContent: "Search could not load. Try again." })]);
    }
    if (query !== input.value.trim().toLowerCase()) return;
    const words = query.split(/\s+/);
    const hits = all.map((page) => {
      const title = page.title.toLowerCase();
      const text = page.text.toLowerCase();
      if (!words.every((w) => title.includes(w) || text.includes(w))) return null;
      const phrase = text.indexOf(query);
      const at = phrase >= 0 ? phrase : Math.max(0, text.indexOf(words[0]));
      const score = words.reduce((sum, w) => sum + (title.includes(w) ? 50 : 0) + Math.min(10, text.split(w).length - 1), 0)
        + (phrase >= 0 ? 20 : 0) + (page.url.includes("/guide/") ? 15 : 0);
      return { page, at, score };
    }).filter(Boolean).sort((a, b) => b.score - a.score).slice(0, 8);
    show(hits.length === 0 ? [make("li", { className: "none", textContent: "Nothing found" })] : hits.map(({ page, at }) => {
      const from = Math.max(0, at - 40);
      return make("li", {}, make("a", { href: page.url }, make("strong", { textContent: page.title }),
        make("small", { textContent: page.group }),
        make("span", { textContent: `${from ? "…" : ""}${page.text.slice(from, at + 90)}…` })));
    }));
  };
  input.addEventListener("focus", () => load().catch(() => {}), { once: true });
  input.addEventListener("input", run);
  document.addEventListener("click", (event) => { if (!event.target.closest(".search")) show([]); });
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape") { show([]); return; }
    if (event.key === "/" && !/^(INPUT|TEXTAREA|SELECT)$/.test(document.activeElement.tagName)) {
      event.preventDefault();
      input.focus();
    }
    if ((event.key === "ArrowDown" || event.key === "ArrowUp") && event.target.closest?.(".search") && !found.hidden) {
      const links = [...found.querySelectorAll("a")];
      const next = links.indexOf(document.activeElement) + (event.key === "ArrowDown" ? 1 : -1);
      event.preventDefault();
      (links[next] || input).focus();
    }
  });
}
