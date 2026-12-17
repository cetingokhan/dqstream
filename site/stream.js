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

if (!window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
  setInterval(() => lanes.forEach(step), TICK_MS);
}
