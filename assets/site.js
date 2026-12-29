function responsiveMenu(id, query) {
  const menu = document.getElementById(id);
  if (!menu || !("showPopover" in HTMLElement.prototype)) return;
  const toggle = document.querySelector(`[popovertarget="${id}"]`);
  const narrow = matchMedia(query);
  function resize() {
    if (menu.matches(":popover-open")) menu.hidePopover();
    menu.toggleAttribute("popover", narrow.matches);
    toggle.hidden = !narrow.matches;
  }
  narrow.addEventListener("change", resize);
  resize();
}

responsiveMenu("primary-links", "(max-width: 980px)");
responsiveMenu("guide-menu", "(max-width: 760px)");

const activeGuide = document.querySelector(".guide-menu a[aria-current]");
if (activeGuide) {
  const menu = activeGuide.closest("nav");
  function revealGuide() {
    const bounds = menu.getBoundingClientRect();
    const selected = activeGuide.getBoundingClientRect();
    if (selected.bottom > bounds.bottom) menu.scrollTop += selected.top - bounds.top - bounds.height / 2;
  }
  menu.addEventListener("toggle", revealGuide);
  window.addEventListener("load", revealGuide);
  revealGuide();
}

const outlineLinks = Array.from(document.querySelectorAll(".outline a"));
if (outlineLinks.length) {
  const sections = outlineLinks.map(link => document.getElementById(link.hash.slice(1)));
  const header = document.querySelector(".site-header");
  let active;
  let frame;
  function markSection() {
    frame = undefined;
    if (!outlineLinks[0].getClientRects().length) return;
    const top = header.getBoundingClientRect().bottom + 32;
    const atEnd = window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1;
    const index = Math.max(0, sections.findLastIndex(section => section.getClientRects().length &&
      (atEnd || section.getBoundingClientRect().top <= top)));
    const next = outlineLinks[index];
    if (next === active) return;
    active?.removeAttribute("aria-current");
    next.setAttribute("aria-current", "location");
    active = next;
  }
  function schedule() {
    if (frame === undefined) frame = requestAnimationFrame(markSection);
  }
  window.addEventListener("scroll", schedule, { passive: true });
  window.addEventListener("resize", schedule);
  window.addEventListener("load", schedule);
  document.querySelector(".catalog-search input")?.addEventListener("input", schedule);
  schedule();
}

const catalogSearch = document.querySelector(".catalog-search");
if (catalogSearch) {
  const input = catalogSearch.querySelector("input");
  const count = catalogSearch.querySelector("[role=status]");
  const clear = catalogSearch.querySelector("button");
  const groups = Array.from(document.querySelectorAll(".datasource-grid"), grid => {
    const section = grid.closest("section");
    const id = section.querySelector("h2").id;
    return {
      section,
      links: document.querySelectorAll(`.outline a[href="#${id}"], .inline-outline a[href="#${id}"]`),
      sources: Array.from(grid.children, item => ({
        item, text: [item.querySelector("h3").textContent, item.querySelector("code").textContent, item.id.slice(7)].join(" ").toLocaleLowerCase(),
      })),
    };
  });

  function filterSources() {
    const query = input.value.trim().toLocaleLowerCase();
    let total = 0;
    for (const { section, links, sources } of groups) {
      let matches = 0;
      for (const { item, text } of sources) {
        item.hidden = !text.includes(query);
        if (!item.hidden) matches++;
      }
      section.hidden = !matches;
      for (const link of links) link.parentElement.hidden = !matches;
      total += matches;
    }
    count.textContent = total ? count.dataset.count.replace("{count}", total) : count.dataset.empty;
    clear.hidden = !query;
  }

  function resetSources() {
    input.value = "";
    input.dispatchEvent(new Event("input"));
  }
  input.addEventListener("input", filterSources);
  clear.addEventListener("click", () => {
    resetSources();
    input.focus();
  });
  // A result in the global docs search can point into a filtered-out category.
  window.addEventListener("hashchange", () => {
    const target = document.getElementById(location.hash.slice(1));
    if (target?.closest("[hidden]")) {
      resetSources();
      target.scrollIntoView();
    }
  });
  catalogSearch.hidden = false;
  filterSources();
}

if (navigator.clipboard) {
  for (const button of document.querySelectorAll(".copy")) {
    const caption = button.querySelector("span");
    const label = caption.textContent;
    const code = button.closest(".code-block").querySelector("code");
    const status = button.nextElementSibling;
    let reset;
    button.hidden = false;
    button.addEventListener("click", async () => {
      clearTimeout(reset);
      button.classList.remove("copied");
      try {
        await navigator.clipboard.writeText(code.textContent);
        caption.textContent = button.dataset.copied;
        button.classList.add("copied");
      } catch {
        caption.textContent = button.dataset.error;
        const selection = getSelection();
        const range = document.createRange();
        range.selectNodeContents(code);
        selection.removeAllRanges();
        selection.addRange(range);
      }
      status.textContent = caption.textContent;
      reset = setTimeout(() => {
        caption.textContent = label;
        button.classList.remove("copied");
        status.textContent = "";
      }, 2000);
    });
  }
}

const languageLink = document.querySelector("[data-language]");
function updateLanguageLink() {
  languageLink.hash = location.hash;
}
window.addEventListener("hashchange", updateLanguageLink);
updateLanguageLink();

const docSearch = document.querySelector(".doc-search");
if (docSearch) {
  const searchLink = document.querySelector("[data-search-link]");
  const dialog = docSearch.closest("dialog");
  const form = docSearch.querySelector("form");
  const input = form.elements.q;
  const status = docSearch.querySelector(".search-status");
  const results = docSearch.querySelector(".search-results");
  const suggestions = docSearch.querySelector(".search-suggestions");
  const indexURL = new URL(form.dataset.index, document.baseURI);
  let pendingIndex;
  docSearch.hidden = false;

  function openSearch() {
    if (dialog) {
      dialog.showModal();
      if (input.value && !pendingIndex) search();
    } else input.scrollIntoView({ block: "center" });
    input.focus();
    input.select();
  }

  searchLink.addEventListener("click", event => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    openSearch();
  });
  document.addEventListener("keydown", event => {
    if (event.ctrlKey || event.metaKey || event.altKey || event.isComposing) return;
    if (event.key === "/" && !event.target.matches("input, textarea, [contenteditable]")) {
      event.preventDefault();
      openSearch();
    }
  });
  if (dialog) {
    dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
    dialog.addEventListener("click", event => {
      if (event.target === dialog || event.target.closest("a")) dialog.close();
    });
  } else if (location.hash === "#guide-query") {
    requestAnimationFrame(openSearch);
  }

  function clearSearch() {
    status.textContent = "";
    results.replaceChildren();
    results.hidden = true;
  }

  function rank(index, query) {
    const terms = query.split(/\s+/);
    const matches = [];
    for (const entry of index) {
      const title = entry.title.toLocaleLowerCase();
      const section = entry.section.toLocaleLowerCase();
      const text = entry.text.toLocaleLowerCase();
      if (!terms.every(term => title.includes(term) || section.includes(term) || text.includes(term))) continue;
      const score = 6 * Number(section === query) + 4 * Number(section.includes(query)) + 3 * Number(title.includes(query))
        + terms.filter(term => section.includes(term) || title.includes(term)).length;
      matches.push({ entry, score });
    }
    matches.sort((a, b) => b.score - a.score);
    const guides = new Map();
    for (const { entry } of matches) {
      if (!guides.has(entry.title)) guides.set(entry.title, entry);
    }
    return guides;
  }

  async function search() {
    clearSearch();
    const query = input.value.trim().toLocaleLowerCase();
    if (suggestions) suggestions.hidden = !!query;
    if (!query) return;
    pendingIndex ??= fetch(indexURL, { cache: "no-cache" }).then(response => {
      if (!response.ok) throw new Error(response.statusText);
      return response.json();
    });
    let index;
    try {
      index = await pendingIndex;
    } catch {
      pendingIndex = null;
      if (input.value.trim()) status.textContent = form.dataset.error;
      return;
    }
    if (query !== input.value.trim().toLocaleLowerCase()) return;
    const guides = rank(index, query);
    const items = [];
    for (const entry of guides.values()) {
      const item = document.createElement("li");
      const link = document.createElement("a");
      const section = document.createElement("span");
      link.href = new URL(entry.url, indexURL);
      link.textContent = entry.title;
      section.textContent = entry.section;
      link.append(section);
      item.append(link);
      items.push(item);
    }
    results.replaceChildren(...items);
    results.hidden = !guides.size;
    status.textContent = guides.size
      ? form.dataset.matches.replace("{count}", guides.size)
      : form.dataset.empty;
  }

  form.addEventListener("submit", event => {
    event.preventDefault();
    const first = results.querySelector("a");
    if (first) first.focus();
    else search();
  });
  input.addEventListener("input", search);
  docSearch.addEventListener("keydown", event => {
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    const list = suggestions && !suggestions.hidden ? suggestions : results;
    const options = [input, ...list.querySelectorAll("a")];
    if (options.length === 1) return;
    event.preventDefault();
    const delta = event.key === "ArrowDown" ? 1 : -1;
    options[(options.indexOf(event.target) + delta + options.length) % options.length].focus();
  });
}

const languages = document.querySelector(".languages");
if (languages) {
  const buttons = languages.querySelectorAll("button");
  function selectExample(selected) {
    for (const button of buttons) {
      button.setAttribute("aria-pressed", String(selected === button));
      document.getElementById(button.getAttribute("aria-controls")).hidden = selected !== button;
    }
  }
  for (const button of buttons) button.addEventListener("click", () => selectExample(button));
  selectExample(buttons[0]);
  languages.hidden = false;
}

const themeToggle = document.querySelector(".theme-toggle");
const themeRoot = document.documentElement;
const themeMeta = document.querySelector('meta[name="color-scheme"]');
const themeKey = "graphlake:theme";

function applyTheme(theme) {
  themeRoot.dataset.theme = theme;
  themeMeta.content = theme;
  themeToggle.setAttribute("aria-pressed", String(theme === "dark"));
}

applyTheme(themeRoot.dataset.theme === "dark" ? "dark" : "light");
themeToggle.hidden = false;
themeToggle.addEventListener("click", () => {
  const theme = themeRoot.dataset.theme === "dark" ? "light" : "dark";
  applyTheme(theme);
  try {
    localStorage.setItem(themeKey, theme);
  } catch {
    // The current page still honors the user's choice.
  }
});
window.addEventListener("storage", (event) => {
  if (event.key === themeKey || event.key === null) {
    applyTheme(event.newValue === "dark" ? "dark" : "light");
  }
});
