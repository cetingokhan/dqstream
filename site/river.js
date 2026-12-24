// Licensed under the Apache License, Version 2.0. See LICENSE.

// The scene at the top of the landing page: records flow by as a river, and the kingfishers of the
// logo touch every red one. No red strand passes without a bird of its own. Every frame is a
// function of the time and the width alone, so nothing drifts.
"use strict";

(() => {
  const svg = document.getElementById("river");
  const NS = "http://www.w3.org/2000/svg";
  const add = (parent, name, attributes) => {
    const element = parent.appendChild(document.createElementNS(NS, name));
    Object.entries(attributes).forEach(([key, value]) => element.setAttribute(key, value));
    return element;
  };

  // The red strands of one cycle. There are never more than two in the picture, and never none for
  // longer than PAUSE seconds. `enter` counts in passes, the time a strand needs to cross the
  // picture, and `pauses` the pauses before it. A bird touches the strand at `place`, a share of the
  // width, soon after it came in; `way` is where the bird flies (1 to the right, -1 to the left).
  const PAUSE = 1.2;
  const VISITS = [
    // Two at once, touched at the same moment by birds from both sides.
    { enter: 0, pauses: 0, place: 0.38, lane: 0.65, way: -1 },
    { enter: 0.18, pauses: 0, place: 0.2, lane: 0.15, way: 1 },
    // Then one after the other: the second joins the first, and the third follows when that is gone.
    { enter: 1.18, pauses: 1, place: 0.22, lane: 0.4, way: 1 },
    { enter: 1.68, pauses: 1, place: 0.4, lane: 0.8, way: -1 },
    { enter: 2.23, pauses: 1, place: 0.25, lane: 0.2, way: 1 },
  ];
  const CYCLE = { enter: 3.23, pauses: 2 };

  // The logo's head turns around this point; the tip of the beak and the shoulder relative to it.
  const HEAD = [46, 31];
  const BEAK = [53, 5];
  const SHOULDER = [-10, 22];
  // How far the head bends down for the touch, in degrees.
  const BOW = 50;

  const clamp = (value) => Math.min(Math.max(value, 0), 1);
  const smooth = (value) => clamp(value) ** 2 * (3 - 2 * clamp(value));
  const mix = (from, to, share) => from + (to - from) * share;
  const turn = ([x, y], degrees) => {
    const angle = (degrees * Math.PI) / 180;
    return [x * Math.cos(angle) - y * Math.sin(angle), x * Math.sin(angle) + y * Math.cos(angle)];
  };
  // Eases through [time, value] pairs.
  const ease = (keys, time) => {
    const next = keys.findIndex(([at]) => at > time);
    if (next === 0) return keys[0][1];
    if (next < 0) return keys[keys.length - 1][1];
    const [[t0, from], [t1, to]] = [keys[next - 1], keys[next]];
    return mix(from, to, smooth((time - t0) / (t1 - t0)));
  };
  // From one [time, value, speed] to another (cubic Hermite).
  const glide = ([t0, p0, v0], [t1, p1, v1], time) => {
    const span = t1 - t0;
    const u = clamp((time - t0) / span);
    return (
      (1 + 2 * u) * (1 - u) ** 2 * p0 + u * (1 - u) ** 2 * span * v0 +
      u * u * (3 - 2 * u) * p1 + u * u * (u - 1) * span * v1
    );
  };

  const line = (points) => `M${points.map(([x, y]) => `${x.toFixed(1)} ${y.toFixed(1)}`).join("L")}`;
  const show = (element, visible) => element.setAttribute("display", visible ? "inline" : "none");

  const bed = Array.from({ length: 6 }, (_, index) => ({
    lane: index / 5,
    path: add(svg, "path", { class: "bed" }),
  }));
  // Fixed random numbers (a Lehmer generator), so the river looks the same on every visit.
  let seed = 20;
  const random = () => {
    seed = (seed * 48271) % 2147483647;
    return seed / 2147483647;
  };
  const COUNT = 64;
  const strands = Array.from({ length: COUNT }, (_, index) => ({
    lane: ((index * 17) % COUNT) / (COUNT - 1),
    start: random(),
    length: 50 + 110 * random(),
    pace: 0.85 + 0.35 * random(),
    path: add(svg, "path", { class: `strand ${index % 12 === 4 ? "warn" : `calm${index % 3}`}` }),
  }));

  const WING = "M12 4C10 -22 -8 -50 -40 -62C-38 -52 -40 -46 -46 -42C-40 -38 -40 -32 -44 -27C-37 -24 -35 -18 -37 -12C-30 -9 -24 -2 -20 6Z";
  function addBird() {
    const bird = add(svg, "g", {});
    const farWing = add(bird, "path", { class: "wing far", d: WING });
    const body = add(bird, "g", {});
    add(body, "path", { class: "belly", d: "M44 40H63C74 60 58 83 30 85Z" });
    add(body, "path", { class: "back", d: "M24 40C22 22 32 11 46 11C58 11 66 19 67 30V37C60 42 52 42 46 45C48 61 42 74 32 84L20 97C15 78 17 56 24 40Z" });
    const head = add(bird, "g", {});
    add(head, "path", { class: "cheek", d: "M45 36H66C68 45 60 52 46 50Z" });
    add(head, "path", { class: "back", d: "M26 31C26 19 34 11 46 11C58 11 66 19 67 30V37C60 42 52 42 46 45C34 48 26 42 26 31Z" });
    add(head, "path", { class: "beak", d: "M66 25L99 36L66 38Z" });
    add(head, "path", { class: "beak-tip", d: "M84 31L99 36L84 36.9Z" });
    add(head, "circle", { class: "cheek", cx: 54, cy: 27, r: 4.5 });
    add(head, "circle", { class: "pupil", cx: 55, cy: 27, r: 2.4 });
    const nearWing = add(bird, "path", { class: "wing", d: WING });
    return { bird, farWing, body, head, nearWing };
  }

  const slots = VISITS.map(() => ({
    red: add(svg, "path", { class: "strand bad" }),
    ring: add(svg, "ellipse", { class: "ring" }),
  }));
  // Birds come last, so that they fly in front of all the water.
  slots.forEach((slot) => Object.assign(slot, addBird()));

  let width = 0;
  let height = 0;
  let small = false;
  // Pixels per second of the river and of a bird.
  let flow = 0;
  let cruise = 0;
  // The length of a red strand, and the seconds it needs to cross the picture.
  let redLength = 0;
  let pass = 0;

  // The height of the water at a place; lane 0 is the far bank and lane 1 the near one.
  function water(x, lane, time) {
    const wave = 6 * Math.sin(x / 170 - time * 0.7 + lane * 1.2) + 2.5 * Math.sin(x / 61 - time * 1.3 + lane * 4);
    return height * (0.6 + 0.33 * lane) + wave;
  }

  // The points of a strand; `stir` moves each, given its distance from the center.
  function strandLine(center, length, lane, time, stir = () => 0) {
    const steps = 18;
    return line(Array.from({ length: steps + 1 }, (_, i) => {
      const offset = (i / steps - 0.5) * length;
      return [center + offset, water(center + offset, lane, time) + stir(offset)];
    }));
  }

  function drawWater(time) {
    bed.forEach(({ lane, path }) => {
      const points = [];
      for (let x = -10; x <= width + 24; x += 24) {
        points.push([x, water(x, lane, time)]);
      }
      path.setAttribute("d", line(points));
    });
    strands.forEach(({ lane, start, length: full, pace, path }) => {
      const length = full * (small ? 0.55 : 1);
      const run = width + length * 2;
      const center = ((start * run + time * flow * pace) % run) - length;
      path.setAttribute("d", strandLine(center, length, lane, time));
    });
  }

  // A touched strand quivers from the place of the touch outwards, and calms down.
  function drawRed(red, { place, lane }, since, clock) {
    const length = redLength;
    const center = place * width + since * flow;
    const visible = Math.abs(center - width / 2) < (width + length) / 2;
    show(red, visible);
    if (visible) {
      const stir = (offset) => {
        const late = since - Math.abs(offset) / 260;
        return late < 0 ? 0 : 5 * Math.exp(-2.1 * late) * Math.sin(late * 15) * (1 - Math.abs(offset) / length);
      };
      red.setAttribute("d", strandLine(center, length, lane, clock, stir));
    }
  }

  function drawRing(ring, { place, lane }, since, clock) {
    const grown = since / 1.1;
    const visible = grown > 0 && grown < 1;
    show(ring, visible);
    if (visible) {
      const x = place * width + since * flow;
      ring.setAttribute("cx", x.toFixed(1));
      ring.setAttribute("cy", water(x, lane, clock).toFixed(1));
      ring.setAttribute("rx", (3 + 30 * grown).toFixed(1));
      ring.setAttribute("ry", (1 + 7 * grown).toFixed(1));
      ring.setAttribute("opacity", (0.8 * (1 - grown)).toFixed(2));
    }
  }

  function drawBird(slot, { place, lane, way }, index, since, clock) {
    const scale = (small ? 0.35 : 0.45) * (0.92 + 0.16 * lane);
    const margin = 90 * scale;
    const beak = turn(BEAK, BOW).map((value) => value * scale);
    // Where the head is when the beak touches the middle of the strand.
    const touch = [place * width - way * beak[0], water(place * width, lane, clock - since) - beak[1]];
    const from = way > 0 ? -margin : width + margin;
    const to = way > 0 ? width + margin : -margin;
    const enter = -Math.max(Math.abs(touch[0] - from) / cruise, 1.1);
    const gone = Math.max(Math.abs(to - touch[0]) / cruise, 1.1);
    const visible = since > enter && since < gone;
    show(slot.bird, visible);
    if (!visible) return;

    const slow = way * cruise * 0.55;
    const x = since < 0
      ? glide([enter, from, way * cruise], [0, touch[0], slow], since)
      : glide([0, touch[0], slow], [gone, to, way * cruise], since);
    // The dive and the climb, in a time of their own.
    const move = since * 1.35;
    // Birds that cross keep to heights of their own.
    const high = height * (index % 2 ? 0.3 : 0.12);
    const y = since < 0
      ? glide([-1.15, high, 0], [0, touch[1], 0], move)
      : glide([0, touch[1], 0], [1.3, height * (index % 2 ? 0.26 : 0.08), 0], move);

    const headTurn = ease([[-1.3, 4], [-0.15, BOW], [0.1, BOW], [0.7, -6], [1.4, 2]], move);
    const bodyTurn = ease([[-1.3, 60], [-0.1, 86], [0.5, 42], [1.5, 58]], move);
    // Wings beat in flight and fold back for the dive.
    const fold = ease([[-1.1, 0], [-0.6, 1], [-0.05, 1], [0.15, 0]], move);
    const beat = Math.sin(clock * (move > 0 && move < 1.2 ? 30 : 23) + index * 2);

    slot.bird.setAttribute("transform", `translate(${x.toFixed(1)} ${y.toFixed(1)}) scale(${(way * scale).toFixed(3)} ${scale.toFixed(3)})`);
    const pivot = (degrees) => `rotate(${degrees.toFixed(1)}) translate(${-HEAD[0]} ${-HEAD[1]})`;
    slot.body.setAttribute("transform", pivot(bodyTurn));
    slot.head.setAttribute("transform", pivot(headTurn));
    const shoulder = turn(SHOULDER, bodyTurn);
    const wing = (element, stroke, dx) => {
      const spread = mix(0.25 + 0.75 * stroke, 0.42, fold);
      const sweep = bodyTurn - mix(58, 82, fold);
      element.setAttribute(
        "transform",
        `translate(${(shoulder[0] + dx).toFixed(1)} ${shoulder[1].toFixed(1)}) rotate(${sweep.toFixed(1)}) scale(1 ${spread.toFixed(3)})`,
      );
    };
    wing(slot.nearWing, beat, 0);
    wing(slot.farWing, beat * 0.9 + 0.1, 9);
  }

  const seconds = ({ enter, pauses }) => enter * pass + pauses * PAUSE;
  const touchTime = (visit) => seconds(visit) + (visit.place * width + redLength / 2) / flow;

  function draw(clock) {
    drawWater(clock);
    // Each slot shows the round of its visit whose touch is nearest in time.
    const cycle = seconds(CYCLE);
    slots.forEach((slot, index) => {
      const visit = VISITS[index];
      const first = touchTime(visit);
      const touched = first + Math.max(Math.round((clock - first) / cycle), 0) * cycle;
      const since = clock - touched;
      drawRed(slot.red, visit, since, clock);
      drawRing(slot.ring, visit, since, clock);
      drawBird(slot, visit, index, since, clock);
    });
  }

  function measure() {
    width = svg.clientWidth;
    height = svg.clientHeight;
    small = width < 640;
    flow = 40 + width * 0.095;
    cruise = 210 + width * 0.18;
    redLength = small ? 64 : 104;
    pass = (width + redLength) / flow;
  }

  measure();
  if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
    // The still picture: two birds at two red strands.
    const still = () => draw(touchTime(VISITS[0]));
    still();
    window.addEventListener("resize", () => {
      measure();
      still();
    });
    return;
  }

  let clock = 0;
  let last = null;
  let frame = 0;
  const tick = (now) => {
    // After a pause the scene goes on where it was.
    clock += last === null ? 0 : Math.min((now - last) / 1000, 0.1);
    last = now;
    draw(clock);
    frame = requestAnimationFrame(tick);
  };
  window.addEventListener("resize", measure);
  // It rests while it is scrolled out of view.
  new IntersectionObserver(([entry]) => {
    cancelAnimationFrame(frame);
    last = null;
    if (entry.isIntersecting) {
      frame = requestAnimationFrame(tick);
    }
  }).observe(svg);
  draw(clock);
})();
