// Runs pyngb under Pyodide, off the main thread. Files stay in this worker's
// memory; the only network requests are for Python itself and its packages.
const PYODIDE = "https://cdn.jsdelivr.net/pyodide/v314.0.8/full/";
const XLSXWRITER = "xlsxwriter==3.2.9";

let ready = null;
let excelReady = null;

const progress = (text) => postMessage({ type: "progress", text });

async function boot() {
  progress("Starting Python in your browser…");
  const [{ loadPyodide }, lock] = await Promise.all([
    import(PYODIDE + "pyodide.mjs"),
    fetch(PYODIDE + "pyodide-lock.json").then((response) => response.json()),
  ]);
  // pyarrow lists pandas as a dependency, but only its pandas conversions use
  // it. pyngb's SciPy use is one validation check the converter never runs.
  // Leaving both out saves about 19 MB.
  lock.packages.pyarrow.depends = lock.packages.pyarrow.depends.filter((name) => name !== "pandas");
  const py = await loadPyodide({ indexURL: PYODIDE, packageBaseUrl: PYODIDE, lockFileContents: lock });
  progress("Downloading the parser (about 37 MB the first time, then cached)…");
  await py.loadPackage(["numpy", "polars", "pyarrow"]);

  // Published docs ship a wheel built from the same commit. A local
  // `zensical serve` has none, so fall back to the released package.
  const manifest = await fetch(new URL("wheel.json", import.meta.url)).catch(() => null);
  if (manifest && manifest.ok) {
    const { wheel } = await manifest.json();
    await py.loadPackage(new URL(wheel, import.meta.url).href);
  } else {
    await py.loadPackage("micropip");
    await py.pyimport("micropip").install("pyngb");
  }

  const source = await fetch(new URL("ngb_web.py", import.meta.url));
  if (!source.ok) throw new Error("Could not load the converter script.");
  py.FS.mkdirTree("/work");
  py.FS.writeFile("/work/ngb_web.py", await source.text());
  py.runPython("import sys; sys.path.insert(0, '/work')");
  return { py, web: py.pyimport("ngb_web") };
}

function start() {
  // A failed download should not poison later attempts.
  ready ??= boot().catch((error) => { ready = null; throw error; });
  return ready;
}

// Uploaded names only ever become the last part of a path we choose.
const safeName = (name) => name.replace(/[/\\\0]/g, "_") || "file";

function reason(error) {
  const lines = String(error && error.message ? error.message : error).trim().split("\n");
  const last = lines[lines.length - 1];
  if (/BadZipFile/.test(last)) {
    return "This isn't an NGB measurement file. The converter reads NETZSCH files with extensions like .ngb-ss3, .ngb-ds3, .ngb-sd7, .ngb-st9 and .ngb-dla.";
  }
  return last.replace(/^[\w.]*?(\w+(?:Error|Exception)): /, "");
}

const operations = {
  // "options" are keyword arguments of load() in ngb_web.py. Each file has the
  // "key" its result is kept under. All are written before any is read, since
  // one may be another's correction file.
  async load({ files, baseline, options }) {
    const { py, web } = await start();
    web.clear();
    py.runPython("import shutil; shutil.rmtree('/work/in', ignore_errors=True)");
    py.FS.mkdirTree("/work/in/baseline");
    let baselinePath;
    if (baseline) {
      baselinePath = "/work/in/baseline/" + safeName(baseline.name);
      py.FS.writeFile(baselinePath, new Uint8Array(baseline.data));
    }
    const paths = files.map(({ key, name, data }) => {
      const folder = `/work/in/${key}`;
      py.FS.mkdirTree(folder);
      const path = `${folder}/${safeName(name)}`;
      py.FS.writeFile(path, new Uint8Array(data));
      return path;
    });
    const opened = py.toPy(new Map(files.map(({ name }, index) => [name, paths[index]])));
    const results = files.map(({ key, name }, index) => {
      progress(`Reading ${name} (${index + 1} of ${files.length})…`);
      try {
        const json = web.load.callKwargs(paths[index], key, { ...options, baseline: baselinePath, opened });
        const result = JSON.parse(json);
        const partner = files[paths.indexOf(result.paired)];
        return { key, name, ...result, paired: partner && partner.key };
      } catch (error) {
        return { key, name, error: reason(error) };
      }
    });
    opened.destroy();
    py.runPython("shutil.rmtree('/work/in', ignore_errors=True)");
    return results;
  },

  async preview({ key, segments }) {
    const { py, web } = await start();
    return JSON.parse(web.preview(key, py.toPy(segments)));
  },

  // "segments" is a list of segment numbers, or undefined for the whole run.
  async export({ key, format, decimalComma, segments }) {
    const { py, web } = await start();
    if (format === "xlsx") {
      excelReady ??= (async () => {
        await py.loadPackage("micropip");
        await py.pyimport("micropip").install(XLSXWRITER);
      })().catch((error) => { excelReady = null; throw error; });
      progress("Building the Excel file…");
      await excelReady;
    }
    return bytes(web.export(key, format, decimalComma, py.toPy(segments)));
  },

  async exportAll({ names, decimalComma, segments }) {
    const { py, web } = await start();
    return bytes(web.export_all(py.toPy(names), decimalComma, py.toPy(segments)));
  },
};

function bytes(proxy) {
  const data = proxy.toJs();
  proxy.destroy();
  return data;
}

onmessage = async ({ data: { id, op, args } }) => {
  try {
    const result = await operations[op](args);
    postMessage({ type: "result", id, result });
  } catch (error) {
    postMessage({ type: "error", id, error: reason(error) });
  }
};
