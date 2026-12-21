// Licensed under the Apache License, Version 2.0. See LICENSE.

// The illustration on the landing page: rows of records filling up and being judged.
"use strict";

const SIZE = 20;
const MAX_ISSUE_RATIO = 0.05;
const TICK_MS = 140;
const HOLD_TICKS = 12;

const lanes = [...document.querySelectorAll("#lanes .lane")].map((element, index) => {
  const list = element.querySelector("ol");
  list.style.setProperty("--size", SIZE);
  const cells = Array.from({ length: SIZE }, () => list.appendChild(document.createElement("li")));
  return { list, cells, result: element.querySelector("output"), filled: 0, issues: 0, hold: 0, windows: index };
});

// Every third window of a lane has a burst of problems, so failures are seen but stay the exception.
function hasIssue(lane) {
  return Math.random() < (lane.windows % 3 === 1 ? 0.22 : 0.03);
}

function push(lane, issue = hasIssue(lane)) {
  lane.cells[lane.filled].className = issue ? "issue" : "ok";
  lane.filled += 1;
  lane.issues += issue ? 1 : 0;
  if (lane.filled === SIZE) {
    close(lane);
  }
}

function close(lane) {
  const ratio = lane.issues / SIZE;
  const status = ratio > MAX_ISSUE_RATIO ? "failed" : "passed";
  lane.list.className = status;
  lane.result.className = status;
  lane.result.textContent = status;
  lane.hold = HOLD_TICKS;
}

// The last result stays visible while the next window fills.
function reset(lane) {
  lane.cells.forEach((cell) => cell.removeAttribute("class"));
  lane.list.removeAttribute("class");
  lane.filled = 0;
  lane.issues = 0;
  lane.windows += 1;
}

function step(lane) {
  if (lane.hold > 0) {
    lane.hold -= 1;
    if (lane.hold === 0) {
      reset(lane);
    }
  } else if (Math.random() < 0.8) {
    push(lane);
  }
}

// The still picture: one closed, failed window between two half-filled ones.
const START = [
  { filled: 8, issues: [] },
  { filled: SIZE, issues: [4, 11, 17] },
  { filled: 13, issues: [6] },
];
lanes.forEach((lane, index) => {
  const { filled, issues } = START[index];
  for (let i = 0; i < filled; i += 1) {
    push(lane, issues.includes(i));
  }
});

// The drift panel: the amounts of a window fill bins next to the shares of a baseline, and the
// population stability index (PSI) of the window decides, as the psi_drift check does.
const BINS = ["<50", "50+", "100+", "200+", "500+"];
const BASELINE = [0.3, 0.4, 0.2, 0.08, 0.02];
const MAX_PSI = 0.1;
const CRITICAL_PSI = 0.25;
const EMPTY_SHARE = 1e-4;
// The share drawn as a full bar, and the index drawn as a full meter.
const FULL_SHARE = 0.65;
const FULL_PSI = 0.5;
// Values per bin of each window in turn: normal, a moderate shift, normal, amounts ten times too
// large. Fixed counts in a random order, so the verdicts are the same on every visit.
const WINDOWS = [
  [14, 21, 10, 4, 1],
  [10, 17, 13, 7, 3],
  [15, 20, 10, 4, 1],
  [0, 1, 4, 15, 30],
];

const driftPanel = document.getElementById("drift");
const drift = {
  panel: driftPanel,
  bars: BINS.map((label, bin) => {
    const item = driftPanel.querySelector(".bins").appendChild(document.createElement("li"));
    const bar = item.appendChild(document.createElement("span"));
    bar.className = "bar";
    bar.style.setProperty("--expected", `${(BASELINE[bin] / FULL_SHARE) * 100}%`);
    item.append(label);
    return bar;
  }),
  meter: driftPanel.querySelector(".psi-meter i"),
  result: driftPanel.querySelector(".psi output"),
  counts: BINS.map(() => 0),
  total: 0,
  queue: [],
  hold: 0,
  windows: 0,
};

function psi(counts, total) {
  return counts.reduce((sum, count, bin) => {
    const actual = Math.max(count / total, EMPTY_SHARE);
    const expected = Math.max(BASELINE[bin], EMPTY_SHARE);
    return sum + (actual - expected) * Math.log(actual / expected);
  }, 0);
}

// The values of the next window, one bin number each, in a random order.
function driftOpen() {
  const queue = WINDOWS[drift.windows % WINDOWS.length].flatMap((n, bin) => Array(n).fill(bin));
  for (let i = queue.length - 1; i > 0; i -= 1) {
    const j = Math.floor(Math.random() * (i + 1));
    [queue[i], queue[j]] = [queue[j], queue[i]];
  }
  drift.queue = queue;
  drift.counts.fill(0);
  drift.total = 0;
  drift.panel.removeAttribute("data-status");
  drift.result.removeAttribute("class");
  driftDraw();
}

// Like the check, the panel gives the index only when the window closes: on a few values it means
// nothing yet. Bars grow by the window's size, so that they reach their share as it closes.
function driftDraw() {
  const size = drift.total + drift.queue.length;
  drift.bars.forEach((bar, bin) => {
    bar.style.setProperty("--actual", `${Math.min(drift.counts[bin] / size / FULL_SHARE, 1) * 100}%`);
  });
  drift.meter.style.width = "0";
  drift.result.textContent = `${drift.total}/${size} values`;
}

function driftPush() {
  drift.counts[drift.queue.pop()] += 1;
  drift.total += 1;
  driftDraw();
  if (drift.queue.length === 0) {
    const index = psi(drift.counts, drift.total);
    const status = index <= MAX_PSI ? "passed" : index > CRITICAL_PSI ? "critical" : "warning";
    drift.panel.dataset.status = status;
    drift.meter.style.width = `${Math.min(index / FULL_PSI, 1) * 100}%`;
    drift.result.className = status;
    drift.result.textContent = `PSI ${index.toFixed(3)} ${status}`;
    drift.hold = HOLD_TICKS;
    drift.windows += 1;
  }
}

function driftStep() {
  if (drift.hold > 0) {
    drift.hold -= 1;
    if (drift.hold === 0) {
      driftOpen();
    }
  } else {
    driftPush();
  }
}

// The still picture: a closed window with a moderate shift.
drift.windows = 1;
driftOpen();
while (drift.queue.length > 0) {
  driftPush();
}

if (!window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
  setInterval(() => {
    lanes.forEach(step);
    driftStep();
  }, TICK_MS);
}
