// User interface for the in-browser NGB converter. Does nothing on pages
// without a #ngb-converter element, and loads Python only once a file is chosen.
(() => {
  const base = document.currentScript.src;
  const SVG = "http://www.w3.org/2000/svg";

  // File names, sample names and column names are untrusted: they only ever
  // reach the page as text, never as HTML.
  function el(tag, props = {}, ...children) {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(props)) {
      if (key in node) node[key] = value;
      else node.setAttribute(key, value);
    }
    node.append(...children.filter((c) => c != null));
    return node;
  }
  function svg(tag, attributes = {}, text) {
    const node = document.createElementNS(SVG, tag);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
    if (text != null) node.textContent = text;
    return node;
  }

  let worker = null;
  let nextId = 0;
  let onProgress = () => {};
  const waiting = new Map();

  function call(op, args, transfer = []) {
    if (!worker) {
      worker = new Worker(new URL("worker.js", base), { type: "module" });
      worker.onmessage = ({ data }) => {
        if (data.type === "progress") return onProgress(data.text);
        const { resolve, reject } = waiting.get(data.id);
        waiting.delete(data.id);
        if (data.type === "result") resolve(data.result);
        else reject(new Error(data.error));
      };
      worker.onerror = () => {
        for (const { reject } of waiting.values()) reject(new Error("The converter could not start. Reload the page and try again."));
        waiting.clear();
        worker.terminate();
        worker = null;
      };
    }
    return new Promise((resolve, reject) => {
      const id = nextId++;
      waiting.set(id, { resolve, reject });
      worker.postMessage({ id, op, args }, transfer);
    });
  }

  function save(data, name, type) {
    const url = URL.createObjectURL(new Blob([data], { type }));
    el("a", { href: url, download: name }).click();
    setTimeout(() => URL.revokeObjectURL(url), 10000);
  }

  const TYPES = {
    csv: "text/csv",
    xlsx: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    parquet: "application/vnd.apache.parquet",
    json: "application/json",
  };

  // --- Preview plot -------------------------------------------------------

  // Round steps, as fine as possible with at most this many intervals.
  function ticks(low, high, most) {
    const raw = (high - low) / most;
    const power = 10 ** Math.floor(Math.log10(raw));
    const step = power * ([1, 2, 2.5, 5].find((m) => m * power >= raw) || 10);
    const out = [];
    for (let i = Math.ceil(low / step); i * step <= high; i++) out.push(+(i * step).toPrecision(12));
    return out;
  }
  const show = (v) => (v == null ? "n/a" : Number(v.toPrecision(5)).toLocaleString("en-US", { maximumFractionDigits: 6 }));

  // The points of one file as a list per segment, keyed by segment number.
  function split(columns, xName, yName) {
    const parts = new Map();
    columns.segment.forEach((segment, i) => {
      const x = columns[xName][i], y = columns[yName][i];
      if (x == null || y == null) return;
      if (!parts.has(segment)) parts.set(segment, []);
      parts.get(segment).push([x, y]);
    });
    return parts;
  }

  // A place for a plot. It draws at its real width and again when that
  // changes, so the text stays readable on a narrow screen.
  let lastWidth = 720;
  function figure() {
    const node = el("div", { className: "ngb-plot" });
    let drawn = 0;
    let content = () => [];
    const draw = (width) => {
      drawn = lastWidth = width;
      // Leaves room in the window for the choices above the plot, and in the
      // expanded view for the segments and downloads below it.
      const share = node.closest("dialog") ? 0.62 : 0.55;
      const height = Math.round(Math.max(260, Math.min(width * 0.5, innerHeight * share)));
      node.replaceChildren(...content(width, height));
    };
    new ResizeObserver(() => requestAnimationFrame(() => {
      const width = node.clientWidth;
      if (width && width !== drawn) draw(width);
    })).observe(node);
    const show = (next) => { content = next; draw(node.clientWidth || lastWidth); };
    return { node, plot: (...args) => show((...size) => plot(size, ...args)), say: (text) => show(() => [el("p", {}, text)]) };
  }

  // Each line is { color, label, points: [[x, y], …] }.
  function plot([W, H], xName, yName, lines) {
    const points = lines.flatMap((line) => line.points.map(([x, y]) => [x, y, line]));
    if (points.length < 2) return [el("p", {}, "Nothing to plot for this column.")];
    const left = 64, right = 16, top = 34, bottom = 46;
    let [x0, x1, y0, y1] = [Infinity, -Infinity, Infinity, -Infinity];
    for (const [x, y] of points) {
      x0 = Math.min(x0, x); x1 = Math.max(x1, x);
      y0 = Math.min(y0, y); y1 = Math.max(y1, y);
    }
    if (x0 === x1) { x0 -= 1; x1 += 1; }
    const pad = (y1 - y0) * 0.05 || Math.abs(y0) * 0.05 || 1;
    y0 -= pad; y1 += pad;
    const px = (x) => left + ((x - x0) / (x1 - x0)) * (W - left - right);
    const py = (y) => H - bottom - ((y - y0) / (y1 - y0)) * (H - top - bottom);

    const root = svg("svg", {
      viewBox: `0 0 ${W} ${H}`, role: "img", tabindex: "0",
      "aria-label": `Line plot of ${yName} against ${xName}. Use the arrow keys to read values.`,
    });
    root.append(svg("text", { x: 0, y: 14 }, yName));
    for (const t of ticks(y0, y1, 8)) {
      root.append(
        svg("line", { x1: left, x2: W - right, y1: py(t), y2: py(t), class: "grid" }),
        svg("text", { x: left - 8, y: py(t) + 4, "text-anchor": "end" }, show(t)),
      );
    }
    for (const t of ticks(x0, x1, Math.max(4, Math.min(10, Math.floor((W - left) / 60))))) {
      root.append(svg("text", { x: px(t), y: H - bottom + 18, "text-anchor": "middle" }, show(t)));
    }
    root.append(svg("text", { x: (left + W - right) / 2, y: H - 6, "text-anchor": "middle" }, xName));
    for (const line of lines) {
      const d = "M" + line.points.map(([x, y]) => `${px(x).toFixed(1)},${py(y).toFixed(1)}`).join("L");
      const path = svg("path", { class: "line", d });
      path.style.stroke = line.color;
      root.append(path);
    }
    const cross = svg("line", { y1: top, y2: H - bottom, class: "cross", visibility: "hidden" });
    const dot = svg("circle", { r: 4.5, class: "dot", visibility: "hidden" });
    root.append(cross, dot);

    const value = el("strong");
    const where = el("span");
    const which = el("span");
    const tip = el("div", { className: "ngb-tip", hidden: true }, value, where, which);
    // Read out for the arrow keys only: following the pointer would never stop.
    const spoken = el("p", { className: "ngb-hidden", role: "status" });
    const speak = () => { spoken.textContent = [value, where, which].map((part) => part.textContent).join(", "); };
    let current = 0;
    function mark(index) {
      current = Math.max(0, Math.min(points.length - 1, index));
      const [x, y, line] = points[current];
      dot.style.fill = line.color;
      which.textContent = line.label;
      for (const [k, v] of Object.entries({ x1: px(x), x2: px(x), visibility: "visible" })) cross.setAttribute(k, v);
      for (const [k, v] of Object.entries({ cx: px(x), cy: py(y), visibility: "visible" })) dot.setAttribute(k, v);
      value.textContent = `${yName}: ${show(y)}`;
      where.textContent = `${xName}: ${show(x)}`;
      tip.hidden = false;
      tip.style.left = `${(px(x) / W) * 100}%`;
      tip.style.top = `${(py(y) / H) * 100}%`;
      tip.classList.toggle("flip", px(x) > W / 2);
    }
    function hide() {
      tip.hidden = true;
      cross.setAttribute("visibility", "hidden");
      dot.setAttribute("visibility", "hidden");
    }
    root.addEventListener("pointermove", (event) => {
      const area = root.getBoundingClientRect();
      const mx = ((event.clientX - area.left) / area.width) * W;
      const my = ((event.clientY - area.top) / area.height) * H;
      // Mostly nearest in x; y breaks ties when a run revisits a temperature.
      let best = 0, distance = Infinity;
      points.forEach(([x, y], i) => {
        const d = (px(x) - mx) ** 2 + 0.05 * (py(y) - my) ** 2;
        if (d < distance) { distance = d; best = i; }
      });
      mark(best);
    });
    root.addEventListener("pointerleave", hide);
    root.addEventListener("focus", () => { mark(current); speak(); });
    root.addEventListener("blur", hide);
    root.addEventListener("keydown", (event) => {
      const step = { ArrowLeft: -10, ArrowRight: 10, Home: -Infinity, End: Infinity }[event.key];
      if (step === undefined) return;
      event.preventDefault();
      mark(current + step);
      speak();
    });
    return [root, tip, spoken];
  }

  function pick(columns, wanted) {
    return wanted.map((w) => columns.find((c) => c.startsWith(w))).find(Boolean) || columns[0];
  }
  const SHOWN_FIRST = ["mass_percent", "dL/L0", "dsc [", "dsc_inverted [", "dtg", "dsc_signal", "mass", "length_change"];
  const xColumns = (columns) => ["time", "sample_temperature", "furnace_temperature"]
    .map((name) => columns.find((c) => c.startsWith(name))).filter(Boolean);
  // The usual ones first, then the rest as recorded.
  const yColumns = (columns) => {
    const rank = (c) => (SHOWN_FIRST.findIndex((w) => c.startsWith(w)) + 1) || SHOWN_FIRST.length + 1;
    return columns.filter((c) => c !== "segment" && !c.startsWith("time")).sort((a, b) => rank(a) - rank(b));
  };
  // Finds an earlier choice again after its unit or DSC sign changed.
  const plain = (column) => column && column.split(" [")[0].replace("_inverted", "");
  const again = (columns, wanted) => columns.find((c) => plain(c) === plain(wanted));

  // An entry takes the first free color when it is ticked and keeps it until
  // it is unticked. Past the eighth, entries share a neutral color.
  function colors() {
    const slots = new Map();
    return {
      keep(ids) {
        for (const id of [...slots.keys()]) if (!ids.includes(id)) slots.delete(id);
        for (const id of ids) {
          const free = [1, 2, 3, 4, 5, 6, 7, 8].find((slot) => ![...slots.values()].includes(slot));
          if (!slots.has(id) && free) slots.set(id, free);
        }
      },
      of: (id) => (slots.has(id) ? `var(--ngb-${slots.get(id)})` : "var(--ngb-other)"),
    };
  }

  // A list of tick boxes whose color marks double as the plot's legend.
  function tickList(entries, onTick) {
    const rows = entries.map(([id, text]) => {
      const tick = el("input", { type: "checkbox", onchange: () => onTick(id, tick.checked) });
      const swatch = el("i");
      const note = el("em");
      return { id, tick, swatch, note, node: el("label", {}, tick, swatch, el("span", {}, text, note)) };
    });
    return {
      node: el("div", { className: "ngb-list" }, ...rows.map((r) => r.node)),
      // "why" says why an entry can't be ticked, "extra" describes one that can.
      paint(isOn, color, why = () => "", extra = () => "") {
        for (const { id, tick, swatch, note } of rows) {
          tick.disabled = Boolean(why(id));
          const text = why(id) || extra(id);
          note.textContent = text ? ` (${text})` : "";
          tick.checked = isOn(id) && !tick.disabled;
          swatch.style.background = tick.checked ? color(id) : "transparent";
        }
      },
    };
  }
  const KINDS = [["heating", "Heating"], ["cooling", "Cooling"], ["isothermal", "Isothermal"]];
  const quickButtons = (options, onPick) => el("div", { className: "ngb-quick" }, ...options.map(([value, text]) =>
    el("button", { type: "button", onclick: () => onPick(value) }, text)));

  // "help" is the id of a heading further down the page.
  let fields = 0;
  function field(label, input, help) {
    input.id = `ngb-field-${++fields}`;
    return el("div", { className: "ngb-field" },
      el("span", {}, el("label", { htmlFor: input.id }, label),
        help && el("a", { href: `#${help}`, title: `About ${label}`, "aria-label": `About ${label}` }, "?")),
      input);
  }
  const select = (label, options, chosen, help) => {
    const input = el("select", {}, ...options.map(([value, text]) =>
      el("option", { value, selected: value === chosen }, text)));
    return [field(label, input, help), input];
  };

  // --- Page ---------------------------------------------------------------

  function init(root) {
    root.dataset.ready = "true";
    let files = []; // { key, file }
    let nextKey = 0;
    let turn = 0;
    // What was chosen on each card, kept when the files are read again.
    const choices = new Map();

    const input = el("input", { type: "file", multiple: true, className: "ngb-hidden", id: "ngb-files" });
    const invite = el("strong", {}, "Choose NGB files");
    const drop = el("label", { className: "ngb-drop", htmlFor: "ngb-files" },
      invite, " or drop them here",
      el("small", {}, "Open a run together with its correction file to subtract it."),
      el("small", {}, "Your files stay on your computer. Nothing is uploaded."),
      el("small", {}, "The first conversion downloads about 37 MB, which your browser then keeps."));
    const baseline = el("input", { type: "file" });
    const without = el("button", { type: "button", hidden: true, onclick: () => { baseline.value = ""; corrected(); } }, "Remove");
    const [runLabel, run] = select("Data to export", [
      ["auto", "Corrected (when possible)"],
      ["sample", "Raw sample run"],
      ["correction", "Built-in correction run"],
    ], "auto");
    const [axisLabel, axis] = select("Subtraction axis", [
      ["time", "Time"],
      ["sample_temperature", "Sample temperature"],
      ["furnace_temperature", "Furnace temperature"],
    ], "time", "choose-the-subtraction-axis");
    const [signLabel, sign] = select("DSC sign", [["recorded", "As recorded"], ["inverted", "Inverted"]], "recorded", "dsc-sign");
    const [smoothLabel, smooth] = select("DTG smoothing", [
      ["strict", "Light"], ["medium", "Medium"], ["loose", "Strong"],
    ], "medium", "dtg-smoothing");
    const [unitLabel, unit] = select("Time unit", [["min", "Minutes"], ["s", "Seconds"]], "min");
    const status = el("p", { role: "status" });
    const clear = el("button", { type: "button", hidden: true, onclick: () => remove(files) }, "Remove all files");
    const statusRow = el("div", { className: "ngb-status" }, status, clear);
    const all = el("button", { type: "button", className: "md-button md-button--primary" }, "All files as CSV (.zip)");
    const allSaved = el("p", { role: "status" });
    const results = el("div");

    const correctionField = field("Correction file (optional)", baseline);
    correctionField.append(without);
    root.replaceChildren(
      input, drop, statusRow,
      el("div", { className: "ngb-options" }, runLabel, correctionField, axisLabel),
      el("div", { className: "ngb-options" }, signLabel, smoothLabel, unitLabel),
      results,
    );

    const tell = (line) => (text, busy = false) => {
      line.textContent = text;
      line.classList.toggle("busy", busy);
    };
    const say = tell(status);

    // Joins the number format to a CSV button. It is one setting, so every
    // copy on the page follows the last one changed.
    let decimals = "point";
    const decimalComma = () => decimals === "comma";
    function withNumbers(button) {
      const [, input] = select("", [["point", "1234.5"], ["comma", "1234,5"]], decimals);
      input.className = "ngb-decimals";
      input.title = "Decimal point (comma separated) or decimal comma (semicolon separated)";
      input.setAttribute("aria-label", "Number format in CSV files");
      input.onchange = () => {
        decimals = input.value;
        for (const other of root.querySelectorAll(".ngb-decimals")) other.value = decimals;
      };
      return el("span", { className: "ngb-joined" }, button, input);
    }
    const downloads = (line, ...buttons) => el("fieldset", { className: "ngb-segments" }, el("legend", {}, "Download"),
      el("div", { className: "ngb-buttons" }, ...buttons), line);

    // Progress goes on a line next to the button.
    async function download(button, line, work) {
      const report = tell(line);
      button.disabled = true;
      onProgress = (text) => report(text, true);
      try { report(`Saved ${await work()}`); }
      catch (error) { report(`Could not create the file: ${error.message}`); }
      button.disabled = false;
    }

    // Shows one card over the whole window. The dialog brings closing with Esc
    // and keeps the keyboard inside; the card goes back to its place after.
    const large = el("dialog", { className: "ngb-large" });
    root.append(large);
    let putBack = () => {};
    large.onclose = () => putBack();
    function heading(title, ...buttons) {
      const expand = el("button", { type: "button", className: "ngb-expand", onclick: () => {
        if (large.open) return large.close();
        const box = expand.closest(".ngb-card"), place = document.createComment("");
        box.replaceWith(place);
        large.replaceChildren(box);
        large.showModal();
        expand.textContent = "Close";
        putBack = () => { place.replaceWith(box); expand.textContent = "Expand"; expand.focus(); };
      } }, "Expand");
      return el("div", { className: "ngb-head" }, el("h2", {}, title), el("span", {}, expand, ...buttons));
    }

    // Segment numbers to send to Python: undefined means the whole run.
    const partial = ({ chosen, total }) => (chosen.size === total ? undefined : [...chosen].sort((a, b) => a - b));
    // Says in the file name what was done, so two exports of a run differ.
    const stem = (result) => {
      const segments = partial(choices.get(result.key));
      return result.name + (result.state === "corrected" ? ".corrected" : "")
        + (run.value === "correction" && result.state === "correction run" ? ".correction" : "")
        + (segments ? `.segments-${segments.join("-")}` : "");
    };

    function card(result) {
      const box = el("section", { className: "ngb-card" });
      const gone = el("button", { type: "button", "aria-label": `Remove ${result.name}`, onclick: () => remove([result]) }, "Remove");
      box.append(result.error ? el("div", { className: "ngb-head" }, el("h2", {}, result.name), gone) : heading(result.name, gone));
      if (result.error) {
        box.append(el("p", { className: "ngb-error" }, `Could not read this file. ${result.error}`));
        return box;
      }
      const { Data: data, ...about } = result.summary;
      box.append(el("p", { className: "ngb-data" }, data[0].toUpperCase() + data.slice(1)));
      if (result.hint) box.append(el("p", { className: "ngb-hint" }, result.hint));
      for (const warning of result.warnings) box.append(el("p", { className: "ngb-warning" }, `Note: ${warning}`));
      const total = result.segments.length;
      const before = choices.get(result.key);
      const choice = before && before.total === total ? before
        : { total, chosen: new Set(result.segments.map((s) => s.number)), colors: colors() };
      choice.preview = null; // an earlier one may have other column names
      choices.set(result.key, choice);

      const saved = el("p", { role: "status" });
      const buttons = [
        ["csv", "CSV"], ["xlsx", "Excel"], ["parquet", "Parquet"], ["json", "Metadata (JSON)"],
      ].map(([format, text]) => {
        const button = el("button", { type: "button", className: "md-button md-button--primary" }, text);
        button.onclick = () => download(button, saved, async () => {
          const name = `${stem(result)}.${format}`;
          const segments = partial(choice);
          save(await call("export", { key: result.key, format, decimalComma: decimalComma(), segments }), name, TYPES[format]);
          return name;
        });
        return button;
      });

      const xs = xColumns(result.columns), ys = yColumns(result.columns);
      const [yLabel, y] = select("Plot", ys.map((c) => [c, c]), again(ys, choice.y) || pick(ys, SHOWN_FIRST));
      const [xLabel, x] = select("against", xs.map((c) => [c, c]), again(xs, choice.x));
      const label = (n) => `${n}. ${result.segments[n - 1].label}`;
      const list = tickList(result.segments.map((s) => [s.number, label(s.number)]), (number, on) => {
        if (on) choice.chosen.add(number);
        else choice.chosen.delete(number);
        update();
      });
      const kinds = KINDS.filter(([kind]) => result.segments.some((s) => s.kind === kind));
      const count = el("p", { role: "status" });
      const holder = figure();
      const table = el("tbody");
      let asked = 0;

      const draw = () => {
        if (!choice.preview.count) return holder.say("Choose at least one segment.");
        holder.plot(x.value, y.value, [...split(choice.preview.points, x.value, y.value)].map(([n, points]) =>
          ({ color: choice.colors.of(n), label: label(n), points })));
      };
      choice.choose = (kind) => {
        choice.chosen = new Set(result.segments.filter((s) => kind === "all" || s.kind === kind).map((s) => s.number));
        update();
      };
      async function update() {
        const mine = ++asked;
        choice.colors.keep([...choice.chosen].sort((a, b) => a - b));
        list.paint((n) => choice.chosen.has(n), choice.colors.of);
        for (const button of buttons) button.disabled = !choice.chosen.size;

        const segments = partial(choice);
        const next = segments ? await call("preview", { key: result.key, segments }) : result.preview;
        if (mine !== asked) return;
        choice.preview = next;
        count.textContent = `${choice.chosen.size} of ${total} segments, ${next.count.toLocaleString("en-US")} rows`;
        choice.held = result.segments.every((s) => s.kind === "isothermal" || !choice.chosen.has(s.number));
        if (!choice.x) x.value = usualX(xs, choice.held);
        draw();
        table.replaceChildren(...next.rows.map((row) => el("tr", {}, ...row.map((v) =>
          el("td", {}, typeof v === "number" ? show(v) : String(v ?? ""))))));
        refresh();
      }
      x.onchange = () => { choice.x = x.value; draw(); };
      y.onchange = () => { choice.y = y.value; draw(); };

      box.append(
        el("div", { className: "ngb-axes" }, yLabel, xLabel), holder.node,
        el("fieldset", { className: "ngb-segments" }, el("legend", {}, "Segments to plot and download"),
          quickButtons([["all", "All"], ...kinds, ["none", "None"]], choice.choose), list.node, count),
        downloads(saved, withNumbers(buttons[0]), ...buttons.slice(1)),
        el("dl", {}, ...Object.entries(about).map(([k, v]) => el("div", {}, el("dt", {}, k), el("dd", {}, v)))),
        el("details", {}, el("summary", {}, "First rows"),
          el("div", { className: "ngb-scroll" }, el("table", {},
            el("thead", {}, el("tr", {}, ...result.columns.map((c) => el("th", {}, c)))), table))),
      );
      update();
      return box;
    }

    // Temperature barely moves in a hold, so those are plotted against time.
    const usualX = (xs, held) => (held ? xs[0] : xs[1] || xs[0]);

    // Every file on one plot, using the segments chosen on each file's card.
    let refresh = () => {};
    function overlay(list) {
      const choice = choices.get("overlay") || { off: new Set(), colors: colors() };
      choices.set("overlay", choice);
      allSaved.textContent = "";
      const every = (columns) => columns.filter((c) => list.every((r) => r.columns.includes(c)));
      const xs = xColumns(every(list[0].columns));
      const ys = [...new Set(list.flatMap((r) => yColumns(r.columns)))];
      const [yLabel, y] = select("Plot", ys.map((c) => [c, c]),
        again(ys, choice.y) || pick([...every(ys), ...ys], SHOWN_FIRST));
      const [xLabel, x] = select("against", xs.map((c) => [c, c]), again(xs, choice.x));
      const title = (r) => (r.summary.Sample ? `${r.name} (${r.summary.Sample})` : r.name);
      const ticks = tickList(list.map((r) => [r.key, title(r)]), (key, on) => {
        if (on) choice.off.delete(key);
        else choice.off.add(key);
        refresh();
      });
      const holder = figure();
      const mixed = el("p", { className: "ngb-warning", hidden: true },
        "Note: some of these runs are corrected and others are not, so their curves can't be compared directly.");
      const count = el("p", { role: "status" });

      refresh = () => {
        const kept = list.filter((r) => choices.get(r.key).chosen.size);
        all.disabled = !kept.length;
        const usable = kept.filter((r) => r.columns.includes(y.value));
        const ticked = usable.filter((r) => !choice.off.has(r.key));
        choice.colors.keep(ticked.map((r) => r.key));
        const states = new Set(ticked.map((r) => r.state));
        mixed.hidden = !(states.has("corrected") && states.has("not corrected"));
        ticks.paint((key) => ticked.some((r) => r.key === key), choice.colors.of,
          (key) => (usable.some((r) => r.key === key) ? ""
            : kept.some((r) => r.key === key) ? `no ${plain(y.value)}` : "no segments chosen"),
          (key) => (mixed.hidden ? "" : list.find((r) => r.key === key).state));
        const sum = (values) => values.reduce((a, b) => a + b, 0);
        const chosen = list.map((r) => choices.get(r.key));
        count.textContent = `${sum(chosen.map((c) => c.chosen.size))} of ${sum(chosen.map((c) => c.total))} segments, `
          + `${sum(chosen.map((c) => (c.preview ? c.preview.count : 0))).toLocaleString("en-US")} rows in ${kept.length} of ${list.length} files`;
        // A card still waiting for its rows calls this again when it has them.
        const drawn = ticked.filter((r) => choices.get(r.key).preview);
        if (!choice.x) x.value = usualX(xs, drawn.length && drawn.every((r) => choices.get(r.key).held));
        if (!drawn.length) return holder.say(ticked.length ? "" : "Choose at least one file that has this column.");
        const state = (r) => (mixed.hidden ? "" : ` (${r.state})`);
        holder.plot(x.value, y.value, drawn.flatMap((r) =>
          [...split(choices.get(r.key).preview.points, x.value, y.value).entries()].map(([n, points]) =>
            ({ color: choice.colors.of(r.key), label: `${r.name}${state(r)}, segment ${n}`, points }))));
      };
      x.onchange = () => { choice.x = x.value; refresh(); };
      y.onchange = () => { choice.y = y.value; refresh(); };
      const box = el("section", { className: "ngb-card" }, heading("All files"), mixed,
        el("div", { className: "ngb-axes" }, yLabel, xLabel), holder.node,
        el("fieldset", { className: "ngb-segments" }, el("legend", {}, "Files to plot"), ticks.node),
        el("fieldset", { className: "ngb-segments" }, el("legend", {}, "Segments in every file"),
          quickButtons([["all", "All"], ...KINDS], (kind) => { for (const { key } of list) choices.get(key).choose(kind); }), count),
        downloads(allSaved, withNumbers(all)));
      refresh();
      return box;
    }

    // Options that change nothing for these files are switched off.
    function relevant() {
      const have = (start) => shown.some((r) => r.columns.some((c) => c.startsWith(start)));
      for (const [option, matters, why] of [
        [axis, shown.some((r) => r.state === "corrected"), "No correction is being subtracted."],
        [sign, have("dsc"), "None of these files has a DSC signal."],
        [smooth, have("dtg"), "None of these files has DTG."],
      ]) {
        option.disabled = shown.length > 0 && !matters;
        option.title = option.disabled ? why : "";
      }
    }

    let shown = []; // every file that could be read
    let together = []; // those on the "All files" card
    async function convert({ fresh = false } = {}) {
      const mine = ++turn;
      if (large.open) large.close();
      invite.textContent = files.length ? "Add more NGB files" : "Choose NGB files";
      clear.hidden = files.length < 2;
      if (!files.length) {
        shown = [];
        results.replaceChildren();
        relevant();
        return say("");
      }
      onProgress = (text) => { if (mine === turn) say(text, true); };
      say("Reading your files…", true);
      try {
        const read = async ({ key, file }) => ({ key, name: file.name, data: await file.arrayBuffer() });
        const unreadable = [];
        const inputs = (await Promise.all(files.map((entry) => read(entry).catch(() => {
          unreadable.push({ key: entry.key, name: entry.file.name, error: "It has changed or moved since you opened it. Remove it here and open it again." });
        })))).filter(Boolean);
        const correction = baseline.files[0] ? await read({ file: baseline.files[0] }) : null;
        const output = await call("load", { files: inputs, baseline: correction, options: {
          run: run.value, axis: axis.value, smoothing: smooth.value, minutes: unit.value === "min", invert_dsc: sign.value === "inverted",
        } },
          [...inputs, correction].filter(Boolean).map((f) => f.data));
        if (mine !== turn) return;
        output.push(...unreadable);
        shown = output.filter((r) => !r.error);
        // A file that corrects another one goes last, and not with "All files".
        const partners = new Set(shown.map((r) => r.paired));
        together = shown.filter((r) => !partners.has(r.key));
        refresh = () => {};
        relevant();
        const cards = [...together, ...shown.filter((r) => partners.has(r.key))].map(card);
        const failed = output.filter((r) => r.error);
        results.replaceChildren(...failed.map(card), ...(together.length > 1 ? [overlay(together)] : []), ...cards);
        const names = failed.slice(0, 3).map((r) => r.name).join(", ") + (failed.length > 3 ? ` and ${failed.length - 3} more` : "");
        say(`Done: ${shown.length} of ${output.length} ${output.length === 1 ? "file" : "files"} read.${failed.length ? ` Could not read ${names}.` : ""}`);
        // Brings the first plot into view, unless the reader has moved on.
        if (fresh && drop.getBoundingClientRect().bottom > 0 && results.getBoundingClientRect().top > innerHeight / 2) {
          statusRow.scrollIntoView({ block: "start", behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" });
        }
      } catch (error) {
        if (mine !== turn) return;
        say(`The converter could not run: ${error.message} Check your connection and try again, or use "pip install pyngb".`);
      }
    }

    function open(list) {
      if (!list.length) return;
      const same = (a, b) => ["name", "size", "lastModified"].every((what) => a[what] === b[what]);
      for (const file of list) {
        if (!files.some((entry) => same(entry.file, file))) files.push({ key: String(nextKey++), file });
      }
      convert({ fresh: true });
    }
    function remove(gone) {
      const keys = new Set(gone.map(({ key }) => key));
      files = files.filter(({ key }) => !keys.has(key));
      for (const key of keys) choices.delete(key);
      convert();
    }
    function corrected() {
      without.hidden = !baseline.files.length;
      baseline.title = baseline.files.length ? baseline.files[0].name : "";
      convert();
    }
    input.onchange = () => { open(input.files); input.value = ""; };
    baseline.onchange = corrected;
    for (const option of [run, axis, sign, smooth, unit]) option.onchange = () => convert();
    all.onclick = () => download(all, allSaved, async () => {
      const kept = together.filter((r) => choices.get(r.key).chosen.size);
      const names = Object.fromEntries(kept.map((r) => [r.key, stem(r)]));
      const segments = Object.fromEntries(kept.map((r) => [r.key, partial(choices.get(r.key))]).filter(([, s]) => s));
      save(await call("exportAll", { names, decimalComma: decimalComma(), segments }), "ngb-files.zip", "application/zip");
      const left = together.length - kept.length;
      return `ngb-files.zip${left ? `, without ${left} ${left === 1 ? "file" : "files"} that had no segments chosen` : ""}`;
    });

    // The whole page takes files: a drop that misses the box would otherwise
    // make the browser leave the page to open the file. The correction file's
    // own input still takes drops itself.
    const listeners = new AbortController();
    const onPage = (name, act) => window.addEventListener(name, (event) => {
      if (!root.isConnected) return listeners.abort();
      if (event.target === baseline || !event.dataTransfer.types.includes("Files")) return;
      event.preventDefault();
      act(event);
    }, { signal: listeners.signal });
    const lit = (on) => drop.classList.toggle("over", on);
    onPage("dragover", () => lit(true));
    onPage("dragleave", (event) => { if (!event.relatedTarget) lit(false); });
    onPage("drop", (event) => { lit(false); open(event.dataTransfer.files); });
  }

  function start() {
    const root = document.getElementById("ngb-converter");
    if (root && !root.dataset.ready) init(root);
  }
  // The theme swaps pages in place, so a load event alone is not enough.
  if (window.document$) window.document$.subscribe(start);
  else if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
