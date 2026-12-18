// Licensed under the Apache License, Version 2.0. See LICENSE.

// The alert lab: windows of one partition, and when `alert_after` makes a check alert.
"use strict";

(() => {
  const list = document.getElementById("rows");
  if (!list) {
    return;
  }
  const slider = document.getElementById("n");
  const NEXT = { passed: "failed", failed: "error", error: "passed" };
  const MARK = { passed: "✓", failed: "✕", error: "?" };
  const windows = ["passed", "failed", "passed", "failed", "failed", "failed", "error", "failed", "passed", "passed", "failed", "failed"];

  // Passed starts over, failed adds one, an error leaves the count and the alert as they were.
  function evaluate(threshold) {
    let count = 0;
    let firing = false;
    return windows.map((status) => {
      if (status === "passed") {
        count = 0;
        firing = false;
      } else if (status === "failed") {
        count += 1;
        firing = count >= threshold;
      }
      return { status, count, firing };
    });
  }

  function draw() {
    const threshold = Number(slider.value);
    document.getElementById("n-out").textContent = threshold;
    const rows = evaluate(threshold);
    list.replaceChildren(...rows.map((row, index) => {
      const item = document.createElement("li");
      const button = document.createElement("button");
      button.type = "button";
      button.className = `${row.status}${row.firing ? " firing" : ""}`;
      button.textContent = MARK[row.status];
      button.setAttribute("aria-label", `Window ${index + 1}: ${row.status}, ${row.count} failing in a row${row.firing ? ", alert firing" : ""}. Click to change.`);
      button.addEventListener("click", () => {
        windows[index] = NEXT[windows[index]];
        draw();
        list.children[index].querySelector("button").focus();
      });
      const count = document.createElement("span");
      count.textContent = row.count;
      const bell = document.createElement("small");
      bell.textContent = row.firing ? "alert" : "";
      item.append(button, count, bell);
      return item;
    }));
    const firing = rows.flatMap((row, index) => (row.firing ? [index + 1] : []));
    document.getElementById("alert-text").textContent = firing.length
      ? `Alerting in windows ${firing.join(", ")}. Without alert_after, ${windows.filter((s) => s === "failed").length} of ${windows.length} windows would have failed.`
      : `Never alerting: no ${threshold} failing windows in a row.`;
  }

  slider.addEventListener("input", draw);
  draw();
})();
