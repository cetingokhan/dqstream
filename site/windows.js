// Licensed under the Apache License, Version 2.0. See LICENSE.

// The window lab: one stream of records, cut by the three keys of `processing`.
"use strict";

(() => {
  const root = document.getElementById("window-lab");
  if (!root) {
    return;
  }
  const SPAN = 60; // seconds shown
  const CYCLE_MS = 12000;
  const HOLD_MS = 2500;
  // Seconds at which records arrive: a steady run, a gap, a burst, then a slow trickle.
  const RECORDS = [1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 30, 31, 32, 33, 37, 43, 49, 55, 56, 57, 58, 59];

  const $ = (id) => document.getElementById(id);
  const timeline = $("timeline");
  const bands = timeline.querySelector(".bands");
  const axis = timeline.querySelector(".axis");
  const playhead = timeline.querySelector(".playhead");
  const controls = {
    size: $("size"), dur: $("dur"), durOn: $("dur-on"), idle: $("idle"), idleOn: $("idle-on"),
  };
  const calm = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  // The rules of the documentation, on the records above.
  function cut({ size, duration, idle }) {
    const windows = [];
    let open = [];
    const close = (end, reason) => {
      windows.push({ start: open[0], end, reason, count: open.length });
      open = [];
    };
    for (const t of RECORDS) {
      if (idle && open.length && t - open[open.length - 1] >= idle) {
        close(open[open.length - 1] + idle, "idle");
      }
      if (duration && open.length && t - open[0] >= duration) {
        close(t, "duration");
      }
      open.push(t);
      if (open.length === size) {
        close(t, "count");
      }
    }
    if (idle && open.length && open[open.length - 1] + idle <= SPAN) {
      close(open[open.length - 1] + idle, "idle");
    }
    return { windows, openCount: open.length, openStart: open[0] };
  }

  const pct = (t) => `${(t / SPAN) * 100}%`;
  let reveal = [];

  function draw() {
    const size = Number(controls.size.value);
    const duration = controls.durOn.checked ? Number(controls.dur.value) : 0;
    const idle = controls.idleOn.checked ? Number(controls.idle.value) : 0;
    $("size-out").textContent = size;
    $("dur-out").textContent = controls.dur.value;
    $("idle-out").textContent = controls.idle.value;
    controls.dur.disabled = !controls.durOn.checked;
    controls.idle.disabled = !controls.idleOn.checked;

    const { windows, openCount, openStart } = cut({ size, duration, idle });
    reveal = [];
    axis.replaceChildren();
    bands.replaceChildren();
    for (const t of RECORDS) {
      const dot = document.createElement("i");
      dot.style.left = pct(t);
      axis.append(dot);
      reveal.push([dot, t]);
    }
    for (let s = 0; s <= SPAN; s += 10) {
      const tick = document.createElement("span");
      tick.style.left = pct(s);
      tick.textContent = `${s}s`;
      axis.append(tick);
    }
    windows.forEach((w, index) => {
      const band = document.createElement("div");
      band.className = `band ${w.reason}`;
      band.style.left = pct(w.start);
      band.style.width = `max(${((w.end - w.start) / SPAN) * 100}%, 6px)`;
      band.style.top = `${(index % 2) * 34}px`;
      band.title = `${w.count} records, closed by ${w.reason}`;
      band.textContent = `${w.count}`;
      bands.append(band);
      reveal.push([band, w.end]);
    });
    if (openCount) {
      const band = document.createElement("div");
      band.className = "band open";
      band.style.left = pct(openStart);
      band.style.width = `${((SPAN - openStart) / SPAN) * 100}%`;
      band.style.top = `${(windows.length % 2) * 34}px`;
      band.title = `${openCount} records, still open`;
      band.textContent = `${openCount} open`;
      bands.append(band);
      reveal.push([band, SPAN]);
    }
    const reasons = windows.reduce((sum, w) => ({ ...sum, [w.reason]: (sum[w.reason] || 0) + 1 }), {});
    $("windows-text").textContent = `${windows.length} windows closed: ${Object.entries(reasons)
      .map(([reason, n]) => `${n} by ${reason}`).join(", ") || "none"}; ${openCount} records still open.`;
    started = performance.now();
    show(calm ? SPAN : 0);
  }

  function show(now) {
    for (const [element, t] of reveal) {
      element.classList.toggle("later", t > now);
    }
    playhead.style.left = pct(Math.min(now, SPAN));
    playhead.hidden = calm;
  }

  let started = performance.now();
  function frame(time) {
    const elapsed = (time - started) % (CYCLE_MS + HOLD_MS);
    show(Math.min(elapsed / CYCLE_MS, 1) * SPAN);
    requestAnimationFrame(frame);
  }

  root.addEventListener("input", draw);
  draw();
  if (!calm) {
    requestAnimationFrame(frame);
  }
})();
