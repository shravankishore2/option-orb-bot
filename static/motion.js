// Shared motion for the live pages. One rule: things move only to show what changed, once,
// and nothing waits for them. With "reduce motion" on, only the colour fades stay.
window.Motion = (function () {
  "use strict";
  const EASE = "cubic-bezier(0.2, 0.8, 0.2, 1)";              // same curve as --ease in style.css
  const reduce = window.matchMedia("(prefers-reduced-motion: reduce)");
  const calm = () => reduce.matches;
  const TINT = { go: "rgba(32, 228, 134, 0.34)", good: "rgba(32, 228, 134, 0.26)", bad: "rgba(255, 77, 94, 0.26)",
                 warn: "rgba(246, 185, 59, 0.26)", info: "rgba(92, 200, 255, 0.20)" };

  // A tint that fades back to whatever colour the element already has.
  function flash(el, tone, ms) {
    if (el) el.animate([{ backgroundColor: TINT[tone] || TINT.info, offset: 0 }], { duration: ms || 1600, easing: "ease-out" });
  }

  // The innermost element that holds all of el's text (<strong><em>+0.14%</em></strong> -> the em).
  function leaf(el) {
    while (el.children.length === 1 && el.firstElementChild.textContent === el.textContent) el = el.firstElementChild;
    return el;
  }

  // Odometer: only the characters that changed roll, up for a rise and down for a fall.
  function roll(el, before) {
    el = leaf(el);
    const after = el.textContent;
    if (before === after || !before || calm()) return;
    const n = Math.max(before.length, after.length), a = before.padStart(n), b = after.padStart(n);
    const from = (parseFloat(after) || 0) >= (parseFloat(before) || 0) ? 100 : -100;
    const parts = [], moves = [];
    for (let i = n - after.length; i < n; i++) {
      if (a[i] === b[i]) { parts.push(b[i]); continue; }
      const [cell, now, old] = [1, 2, 3].map(() => document.createElement("i"));
      cell.className = "roll"; now.textContent = b[i]; old.textContent = a[i]; old.setAttribute("aria-hidden", "true");
      cell.append(now, old); parts.push(cell);
      const t = { duration: 380, easing: EASE, fill: "both" };
      moves.push(now.animate([{ transform: `translateY(${from}%)` }, { transform: "none" }], t),
                 old.animate([{ transform: "none" }, { transform: `translateY(${-from}%)` }], t));
    }
    el.replaceChildren(...parts);
    Promise.all(moves.map((m) => m.finished)).then(() => { el.textContent = after; }, () => {});
  }

  function glide(bar, from) {                                 // a bar grows from its old width
    if (bar && !calm() && from !== bar.style.width) {
      bar.animate([{ width: from }, { width: bar.style.width }], { duration: 420, easing: EASE });
    }
  }

  // Run `change`, then let the rows that stay on screen slide from where they were (matched by
  // data-id) and the ones that just arrived fade in. Rows off screen are left alone.
  function flow(rows, change) {
    if (calm()) { change(); return; }
    const was = new Map();
    rows().forEach((r) => { if (!r.hidden) was.set(r.dataset.id, r.getBoundingClientRect().top); });
    rows().forEach((r) => r.getAnimations().forEach((m) => { if (m.id === "flow") m.cancel(); }));
    change();
    const jobs = [];
    rows().forEach((r) => {
      if (r.hidden) return;
      const box = r.getBoundingClientRect();
      if (box.bottom < 0 || box.top > window.innerHeight) return;
      const old = was.get(r.dataset.id), by = old - box.top;
      if (old === undefined || Math.abs(by) > window.innerHeight) jobs.push([r, [{ opacity: 0 }, { opacity: 1 }]]);
      else if (Math.abs(by) > 0.5) jobs.push([r, [{ transform: `translateY(${by}px)` }, { transform: "none" }]]);
    });
    jobs.forEach(([r, frames]) => r.animate(frames, { id: "flow", duration: 220, easing: EASE }));
  }

  // A new sort order: rows cross each other, so sliding them is noise. One quick fade instead.
  function settle(rows) {
    if (calm()) return;
    rows.filter((r) => !r.hidden && r.getBoundingClientRect().top < window.innerHeight)
      .forEach((r) => r.animate([{ opacity: 0.35 }, { opacity: 1 }], { duration: 160, easing: "ease-out" }));
  }

  // Open or close a row's details from its current height, so a quick second click just reverses it.
  function fold(row, box, open) {
    const from = row.hidden ? 0 : box.getBoundingClientRect().height;
    box.getAnimations().forEach((m) => m.cancel());
    row.hidden = false;
    if (calm()) { row.hidden = !open; return; }
    const to = open ? box.scrollHeight : 0;
    const m = box.animate([{ height: from + "px", opacity: from ? 1 : 0 }, { height: to + "px", opacity: open ? 1 : 0 }],
                          { duration: open ? 220 : 160, easing: EASE, fill: "forwards" });
    m.onfinish = () => { row.hidden = !open; m.cancel(); };
  }

  // The top bar follows the data: the status dot beats once per update that really arrived,
  // and a new bot cycle tints its card.
  function header(h) {
    if (!h) return;
    const $ = (id) => document.getElementById(id);
    const pill = $("hdr-status"), beat = $("hdr-beat"), upd = $("hdr-updated"), banner = $("stale-banner");
    pill.className = "meta-pill status-" + h.status_css;
    pill.querySelector(".label").textContent = h.status;
    const text = (h.heartbeat || "—") + (h.heartbeat_stale ? " ⚠" : ""), cell = beat.querySelector("strong");
    if (cell.textContent.trim() !== text) { cell.textContent = text; flash(beat, h.heartbeat_stale ? "warn" : "info"); }
    beat.classList.toggle("warn", h.heartbeat_stale);
    if (banner) banner.hidden = !h.heartbeat_stale;
    $("hdr-date").querySelector("strong").textContent = h.today;
    upd.querySelector("strong").textContent = h.updated_at;
    upd.classList.remove("warn"); upd.removeAttribute("title");
    if (!calm() && h.status_css === "open") {
      pill.querySelector(".dot").animate([{ boxShadow: "0 0 0 0 rgba(32, 228, 134, 0.55)" }, { boxShadow: "0 0 0 10px rgba(32, 228, 134, 0)" }],
                                         { duration: 900, easing: "ease-out" });
    }
  }

  function headerFailed() {                                   // the page is showing old data: say so
    const upd = document.getElementById("hdr-updated"), cell = upd.querySelector("strong");
    if (upd.classList.contains("warn")) return;
    upd.classList.add("warn"); upd.title = "Couldn't refresh. Trying again every 30 seconds.";
    cell.textContent += " ⚠";
  }

  const STATUS_TONE = { target: "good", stopped: "bad", trailed: "warn", eod: "info", open: "info" };
  return { flash, roll, glide, flow, settle, fold, header, headerFailed, STATUS_TONE };
})();
