---
description: Complete API reference for pyngb — read_ngb, read_ngb_metadata, the document layer, BatchProcessor, the CLI subcommands, and utilities for parsing NETZSCH NGB files (STA and dilatometer).
---

# API Reference

Complete reference for all pyngb functions and classes. Everything documented
here is importable from the package root (`from pyngb import ...`) unless
noted otherwise.

## Loading Functions

### read_ngb()

Main function for loading NGB files with optional baseline subtraction.

```python
def read_ngb(
    path: str | Path,
    *,
    return_metadata: bool = False,
    run: Literal["sample", "correction", "corrected"] = "sample",
    baseline_file: str | Path | None = None,
    dynamic_axis: str = "time",
    limits: ParsingConfig | None = None,
) -> pa.Table | tuple[FileMetadata, pa.Table]
```

**Parameters:**

- `path`: Path to NGB file — STA (`.ngb-ss3`, `.ngb-bs3`, `.ngb-ds3`),
  DSC (`.ngb-sd7`), TGA (`.ngb-st9`) or dilatometer (`.ngb-dla`, `.ngb-cla`)
- `return_metadata`: If True, return a `(metadata, table)` tuple instead of a
  table with embedded metadata
- `run`: What to return — `"sample"` (default) or, for "Sample +
  Correction" files (`.ngb-ds3`, `.ngb-dla`), `"correction"` for the
  embedded correction run or `"corrected"` for the sample with the embedded
  correction subtracted; non-default values cannot be combined with
  `baseline_file`. The selected run is recorded in the table's schema
  metadata under `run`
- `baseline_file`: Path to a file providing correction curves; a `.ngb-bs3`
  or `.ngb-cla` contributes its only run, a `.ngb-ds3` or `.ngb-dla`
  (typically the sample file itself) its embedded correction run. The mass,
  DSC and `length_change` columns present are baseline-subtracted and
  marked in column metadata. On dilatometer data the reference standard's
  expansion is then restored (see
  [the dilatometer correction](#apply_expansion_standard)); the correction
  must have been measured blank
- `dynamic_axis`: Axis for dynamic-segment alignment during baseline
  subtraction — `"time"` (default), `"sample_temperature"`, or
  `"furnace_temperature"`. See
  [which axis to use](user-guide.md#which-axis-to-use)
- `limits`: Optional `ParsingConfig` overriding the default resource limits

**Returns:** a PyArrow table with metadata embedded in the schema (default),
or `(FileMetadata, pa.Table)` when `return_metadata=True`. The metadata
includes a BLAKE2b `file_hash` of the source file and always describes the
sample measurement. The schema metadata also carries `type`, the instrument
family read from the file (`"STA"` or `"DIL"`), `run`, `segments` (see
[`get_segments`](#get_segments)) and, after baseline subtraction,
`dynamic_axis`.

**Raises:** `ValueError` (bad `dynamic_axis`/`run`, a non-`"sample"` run on
a file with no embedded correction, or a dilatometer correction that cannot
be completed), `FileNotFoundError`,
`zipfile.BadZipFile`, `NGBStreamNotFoundError` (streams 1/2 required; 3
optional), `NGBCorruptedFileError`, `NGBResourceLimitError`.

```python
# Basic loading
table = read_ngb("sample.ngb-ss3")

# With metadata separated
metadata, table = read_ngb("sample.ngb-ss3", return_metadata=True)

# With baseline subtraction
corrected = read_ngb("sample.ngb-ss3", baseline_file="baseline.ngb-bs3")

# Sample + Correction (.ngb-ds3) files
raw = read_ngb("run.ngb-ds3")                      # raw sample run
corr = read_ngb("run.ngb-ds3", run="correction")   # embedded correction
corrected = read_ngb("run.ngb-ds3", run="corrected")  # as Proteus displays

# Dilatometer: corrected dL, then dL/L0 as Proteus exports it
dl = read_ngb("run.ngb-dla", run="corrected")
dl_l0 = normalize_to_initial_length(dl)
```

### read_ngb_metadata()

Metadata-only fast path: reads and extracts stream 1 only (roughly half the
time of a full parse; no data assembly, no `file_hash`).

```python
def read_ngb_metadata(
    path: str | Path,
    *,
    limits: ParsingConfig | None = None,
) -> FileMetadata
```

A parity test guarantees this never drifts from the metadata returned by
`read_ngb(..., return_metadata=True)` (apart from `file_hash`).

```python
meta = read_ngb_metadata("sample.ngb-ss3")
print(meta["sample_name"], meta["sample_mass"])
```

## Document Layer

For programmatic exploration below the metadata/data level — every table and
field of every stream, including the streams `read_ngb` does not consume.
See [Binary Format](binary-format.md) for the underlying model.

### load_document()

```python
def load_document(
    path: str | Path,
    *,
    streams: Iterable[int] | None = None,   # default: all streams present
    limits: ParsingConfig | None = None,
) -> NGBDocument
```

### NGBDocument

Immutable snapshot of a parsed file.

**Attributes:** `streams` (raw `StreamData` per stream), `tables`
(`dict[int, tuple[Table, ...]]`), `spans` (unknown spans per stream),
`orphans` (fields outside any table).

**Methods:**

- `tables_of(stream_id) -> tuple[Table, ...]`
- `by_category(stream_id, category) -> Iterator[Table]`
- `find(stream_id, *, category=None, type_ref=None, with_fields=()) -> Iterator[Table]`
- `first(stream_id, *, category=None, type_ref=None, with_fields=()) -> Table | None`
- `has_defect(stream_id) -> bool` / `defects(stream_id) -> list[UnknownSpan]` —
  malformed/truncated spans
- `unknown_fields() -> dict[int, list[tuple[int, int, int]]]` — the
  `(category, field_id, dtype)` triples not yet mapped by pyngb, per stream

### Table

One serialized object: `stream_id`, `index` (position in stream order —
semantically meaningful), `category`, `type_ref`, `class_name`,
`fields: dict[int, Field]`, `preamble`, `span`.

**Methods:** `get(field_id) -> Field | None`, `value(field_id)`,
`has_fields(*field_ids) -> bool`, `strings() -> list[str]`.

### Field

One record: `field_id`, `dtype`, `mode`, `value` (eagerly decoded scalar),
`element_count`, `raw` (zero-copy payload view), `span`. Arrays decode
lazily via `.array()` (f64 NumPy array, or `bytes` for dtype-`0x10`).

```python
from pyngb import load_document

doc = load_document("sample.ngb-ss3")

# Read the sample name straight off the document (category 0x7530, field 0x0840)
sample_table = doc.first(1, category=0x7530, with_fields=(0x0840,))
print(sample_table.value(0x0840))

# What hasn't pyngb mapped yet?
print(doc.unknown_fields()[1][:10])
```

## Analysis Functions

### add_dtg()

Add a DTG (derivative thermogravimetry) column to a PyArrow table.

```python
def add_dtg(
    table: pa.Table,
    method: str = "savgol",
    smooth: str = "medium",
    column_name: str = "dtg",
) -> pa.Table
```

**Parameters:**

- `table`: Table with `time` and `mass` columns
- `method`: `"savgol"` or `"gradient"`
- `smooth`: `"strict"`, `"medium"`, or `"loose"`
- `column_name`: Name for the DTG column

### dtg() / dtg_custom() / calculate_table_dtg()

Array-level DTG calculation (mg/min):

```python
def dtg(time: np.ndarray, mass: np.ndarray,
        method: str = "savgol", smooth: str = "medium") -> np.ndarray

def calculate_table_dtg(table: pa.Table,
                        method: str = "savgol", smooth: str = "medium") -> np.ndarray
```

**Smoothing options:** `"strict"` (minimal, preserves all features),
`"medium"` (balanced, recommended), `"loose"` (heavy, for noisy data).
`dtg_custom()` accepts explicit Savitzky-Golay window/polyorder parameters.

### normalize_to_initial_mass()

```python
def normalize_to_initial_mass(
    table: pa.Table,
    columns: list[str] | None = None,
) -> pa.Table
```

Divides the given columns (default: `["mass", "dsc_signal"]` where present)
by the initial sample mass from the embedded metadata, **in place** — the
column names do not change; units gain a `/mg` suffix and `"normalized"` is
appended to their processing history.

### normalize_to_initial_length()

```python
def normalize_to_initial_length(
    table: pa.Table,
    columns: list[str] | None = None,
) -> pa.Table
```

The dilatometer counterpart: divides `length_change` (default) by the
initial sample length `sample_length` from the embedded metadata (mm,
converted to µm), **in place**, giving the relative length change dL/L0.
Units become `µm/µm` and `"normalized"` is appended to the processing
history. Raises `ValueError` when the metadata has no positive
`sample_length` (STA files, blank corrections).

### apply_expansion_standard()

```python
def apply_expansion_standard(
    df: pl.DataFrame,
    metadata: FileMetadata,
    baseline_metadata: FileMetadata | None = None,
) -> pl.DataFrame
```

The second half of the dilatometer correction, applied by `read_ngb` after
subtracting the blank correction run. A push-rod dilatometer measures the
sample against its own holder; the blank run removes the holder's expansion
along the sample too, which this adds back from the reference standard's
literature curve:

```
length_change += sample_length [µm] * curve(sample_temperature)
```

The curve (`expansion_standard["curve"]`) is linearly interpolated and used
as stored, relative to 20 °C. Verified against Proteus CSV exports of four
runs to ~2e-6 in dL/L0. Raises `ValueError` when `length_change` or
`sample_temperature` is missing, when the metadata lacks `sample_length` or
the curve, or when `baseline_metadata` has a positive `sample_length`:
corrections measured with a reference sample are not supported.

### apply_dsc_calibration()

Convert the DSC signal from µV to mW using the calibration constants
(`p0`–`p5`) embedded in the file metadata.

```python
def apply_dsc_calibration(
    table: pa.Table,
    temperature_column: str = "sample_temperature",
    dsc_column: str = "dsc_signal",
) -> pa.Table
```

Samples whose temperature falls outside the calibration's valid range
(vanishing sensitivity) are set to NaN with a logged warning. Calling it
twice raises `ValueError`.

## Column Metadata Helpers

Column-level metadata (units, processing history, baseline status) is
embedded in the Arrow schema; these helpers read and write it:

```python
get_column_units(table, column) -> str | None
set_column_units(table, column, units) -> pa.Table
get_column_baseline_status(table, column) -> bool | None
mark_baseline_corrected(table, columns) -> pa.Table
inspect_column_metadata(table, column) -> dict
```

## Batch Processing

### BatchProcessor

Parallel multi-file processing on a process pool.

```python
class BatchProcessor:
    def __init__(self, max_workers: int | None = None, verbose: bool = True)

    def process_files(self, files, output_format="parquet",
                      output_dir=None, skip_errors=True) -> list[BatchResult]

    def process_directory(self, directory,
                          pattern=DEFAULT_PATTERNS,
                          output_format="parquet", output_dir=None,
                          skip_errors=True) -> list[BatchResult]
```

`output_format` is `"parquet"`, `"csv"`, or `"both"`. `pattern` is a glob
pattern or a sequence of them; the default matches every sample-measurement
type (`.ngb-ss3`, `.ngb-ds3`, `.ngb-sd7`, `.ngb-st9` and `.ngb-dla`). With `skip_errors=True` (default), per-file failures are recorded and
processing continues; results are returned in input order.

Module-level wrappers `process_files(...)` and `process_directory(...)`
cover the common case without instantiating the class.

### BatchResult

Per-file outcome TypedDict: `file`, `status` (`"success"`/`"error"`),
`rows`, `columns`, `sample_name`, `processing_time`, `error`.

### NGBDataset

Metadata-level view over a file collection (uses `read_ngb_metadata`, so no
data parsing):

```python
dataset = NGBDataset.from_directory("./data/")
dataset.summary()                       # aggregate stats
dataset.export_metadata("meta.csv")     # csv / json / parquet
subset = dataset.filter_by_metadata(lambda m: m.get("operator") == "GB")
```

## Validation

```python
validate_sta_data(table) -> list[str]        # quick issue list
checker = QualityChecker(table)
result = checker.full_validation()           # -> ValidationResult
result.is_valid, result.summary()
```

`QualityChecker` composes structural, temperature, mass, and DSC validators;
degenerate data produces findings, not exceptions.

## Program Segments

### get_segments()

```python
get_segments(table) -> list[Segment]
```

The row range each stage of the temperature program recorded, exactly as the
file stores it. Each `Segment` has `start` (inclusive) and `end` (exclusive) row
numbers, `kind` (`"isothermal"` or `"dynamic"`; `"uncovered"` for rows outside
the program) and `stage`, the matching key in `temperature_program`.

```python
table = read_ngb("run.ngb-sd7")
for segment in get_segments(table):
    part = table.slice(segment.start, segment.end - segment.start)
```

Get the segments before filtering or sorting the table: it raises `ValueError`
if the row count no longer matches.

## Baseline Subtraction

The public path is `read_ngb(path, baseline_file=...)` (see above), which
also tags column metadata. `BaselineSubtractor` is exported for advanced use
on already-parsed data: dynamic segments are aligned per temperature-program
stage on the chosen `dynamic_axis`; isothermal segments subtract on time.
Pass `sample_segments` and `baseline_segments` from
[`get_segments`](#get_segments) to use the recorded stage boundaries; without
them they are estimated from the stage durations.
It subtracts `mass`, `dsc_signal` and `length_change` where both frames
carry them. On dilatometer data, follow it with
[`apply_expansion_standard`](#apply_expansion_standard).

## Data Structures

### FileMetadata

TypedDict of everything extracted from stream 1. All fields are optional —
absence means the file didn't carry it. Keys:

**Sample and run identity:** `sample_name`, `sample_id`, `material`,
`sample_mass` (mg), `instrument`, `instrument_model` (e.g. `NETZSCH STA
449F3`), `measurement_type` (`sample`, `correction` or `sample_correction`,
as recorded in the file), `project`, `lab`, `operator`, `comment`,
`date_performed` (ISO 8601 UTC), `application_version`, `licensed_to`,
`file_hash` (`{"file", "method": "BLAKE2b", "hash"}`; full parse only).

**Hardware configuration:** `crucible_type`, `furnace_type`, `carrier_type`,
`crucible_mass`, `reference_mass`, `reference_crucible_mass` (mg), and the
measuring ranges of the primary channels in their column units
(`mass_range`, `dsc_range`, `length_change_range`).

**Dilatometer:** `sample_length` (initial length L0, mm), `sample_diameter`
(mm) and `sample_cross_section` (mm²) — geometry only alongside a length,
since blank corrections can carry stale form values — `force_setpoint`
(push-rod force, N; emitted when uniform across the body stages, per-stage
values in `temperature_program`), and `expansion_standard`, the reference
material the correction restores:

```python
{
    "name": "FUSED SILICA",
    "source": "NBS 739/1971",
    "comment": ">750°C extrapoliert",
    "temperature_min": -200.0, "temperature_max": 1100.0,   # °C
    "record_path": r"S:\NGBWIN\NEW49_CFR\CAL5\FUSED_SI.SCL",
    "date": "1994-08-31T22:00:00+00:00",
    "curve": {"temperature_c": [-200.0, ...],   # °C
              "expansion": [-3.4e-06, ...]},    # dL/L0, relative to 20 °C
}
```

**Temperature program** — keyed by program ordinal (execution order),
durations in seconds, per-stage MFC flow setpoints in ml/min:

```python
{
    "stage_0": {"stage_type": 0,        # 0 initial, 1 ramp/isothermal,
                                        # 2 final (emergency-reset entry)
                "temperature": 25.0, "heating_rate": 0.0,
                "acquisition_rate": 0.0, "time": 0.0,
                "purge_1_mfc_flow": 0.0, "purge_2_mfc_flow": 0.0,
                "protective_mfc_flow": 0.0},
    "stage_1": {...},
    # exactly the stages programmed for the run
}
```

**PID settings:** `furnace_xp`, `furnace_tn`, `furnace_tv`, `sample_xp`,
`sample_tn`, `sample_tv`.

**Run environment:** `timezone` (Windows timezone name active on the
instrument PC), `utc_offset_minutes` (DST-aware; `date_performed` is UTC —
these recover local wall-clock time), `correction_file_path` (for sample
runs, the matching baseline file).

**MFC gas metadata** (from the stream-1 device tree): `purge_1_mfc_gas` /
`purge_2_mfc_gas` / `protective_mfc_gas` (gas name, e.g. `NITROGEN`),
`..._mfc_gas_formula` (short formula, e.g. `N2`), `..._mfc_range`
(full-scale range, ml/min), `..._mfc_flow` (the setpoint the run actually
used, ml/min — emitted when uniform across the program's body stages;
`0.0` means the MFC was configured but not flowing; per-stage values are
in `temperature_program`).

**Calibrations:**

- `calibration_constants` (dict): DSC sensitivity polynomial `p0`–`p5`. This
  is the one calibration that *must* be applied downstream
  (`apply_dsc_calibration`) — DSC is stored raw in µV.
- `temperature_calibration` (`TemperatureCalibration`): captured for
  traceability/QA **only** — the `sample_temperature` channel is already
  temperature-corrected by Proteus:

```python
{
    "coefficients": [-43.898, -811.727, 247.131],   # [B0, B1, B2]
    "fixpoints": [
        {
            "name": "Biphenyl",      # phase-transition standard (varies per cal)
            "actual_c": 69.2,        # literature/reference temperature (°C)
            "measured_c": 69.8,      # raw measured transition temperature (°C)
            "weight": 1.0,           # regression weight for this point
            "corrected_c": 69.202,   # measured value after the polynomial
        },
        # ... 6-9 standards total, ascending temperature
    ],
    "record_path": r"C:\NETZSCH\...\Calibrations\K_44_....ngb-ts3",
    "date_measured": "2025-07-27T19:12:18+00:00",
    "gas": "NITROGEN",
    "crucible_type": "PtRh20 85 µl, with lid",
    "heating_rate": 10.0,            # K/min
    "comment": "Swapped crucible positions, 70 mL/min total flowrate",
}
```

  The fixpoint columns satisfy
  `corrected_c == measured_c + (1e-3*B0 + 1e-5*B1*T + 1e-8*B2*T**2)` with
  `T = measured_c` (verified by round-trip on all sample files); the residual
  `actual_c - corrected_c` is the calibration fit error.

- `sensitivity_calibration` (`SensitivityCalibration`): the DSC sensitivity
  calibration — provenance (`record_path` to the external `.ngb-es3` record,
  `date_measured`, `gas`, `crucible_type`, `heating_rate`, `comment`) plus
  `fixpoints`, the enthalpy standards behind `calibration_constants`. Each
  `SensitivityFixpoint` carries `name`, `temperature_c`, `enthalpy` (J/g,
  endothermic negative), `peak_area` (µV·s/mg), `measured_sensitivity` and
  `fitted_sensitivity` (µV/mW), and `weight`. Two exact relationships hold:
  `measured_sensitivity == peak_area / enthalpy`, and `fitted_sensitivity`
  is the p0–p5 calibration curve evaluated at `temperature_c`.

### ParsingConfig

Frozen dataclass of resource limits, passed as `limits=` to all loading
functions. Limits are enforced *before* allocation.

```python
@dataclass(frozen=True, slots=True)
class ParsingConfig:
    max_stream_size_mb: int = 1000      # declared decompressed stream size
    max_tables_per_stream: int = 10000
    max_array_size_mb: int = 500        # declared array payload size
```

### Column Names

Standard column names in processed data:

- `time` (s), `sample_temperature` (°C), `furnace_temperature` (°C)
- `mass` (mg), `dsc_signal` (µV raw; mW after `apply_dsc_calibration`),
  `dtg` (mg/min, when calculated)
- `purge_flow_1`, `purge_flow_2`, `protective_flow` (ml/min) — presence
  depends on the instrument configuration
- Dilatometer: `length_change` (push-rod displacement dL, µm; µm/µm after
  `normalize_to_initial_length`), `force` and `force_setpoint` (N)
- Stream 3: `furnace_power` and `cooling_power` (% of maximum heater
  output; inferred, no unit is stored), `h_foil_temperature`,
  `uc_module`, `environmental_pressure`, `environmental_acceleration_x/y/z`
- Unmapped channels pass through as two-digit hex names (e.g. `82`, the
  dilatometer's all-zero channel of unknown meaning)

Each column carries metadata (`units`, `processing_history`, `source`, and
where applicable `baseline_subtracted` / `calibration_applied`) readable via
the [column metadata helpers](#column-metadata-helpers).

## Exceptions

```
NGBParseError (base)
├── NGBCorruptedFileError
├── NGBStreamNotFoundError
├── NGBResourceLimitError
└── NGBDataTypeError
```

- **`NGBParseError`** — base class; catch this for "anything went wrong
  parsing".
- **`NGBCorruptedFileError`** — container integrity failures, grammar
  violations in data streams, channel-assembly mismatches. Structured
  attributes: `stream`, `offset`, `table_index`, `declared`, `available`.
- **`NGBStreamNotFoundError`** — a required stream is missing from the
  archive (`read_ngb` needs streams 1 and 2; `read_ngb_metadata` needs 1).
- **`NGBResourceLimitError`** — a `ParsingConfig` limit was exceeded; raised
  before allocation. Attributes: `stream`, `offset`, `declared`, `limit`.
- **`NGBDataTypeError`** — unknown or invalid data type.

Non-NGB failures surface as standard exceptions: `FileNotFoundError`,
`zipfile.BadZipFile` (not a ZIP archive), `ValueError` (bad arguments).

## Command Line Interface

Installed as the `pyngb` console script (`python -m pyngb` is equivalent).
Three subcommands; all accept multiple files with per-file error isolation
and exit non-zero if any file fails.

### pyngb convert

Parse NGB files and export Parquet/CSV.

```
pyngb convert FILE... [-o DIR] [-f {parquet,csv,both}] [-b BASELINE]
              [--run {sample,correction,corrected}]
              [--dynamic-axis {time,sample_temperature,furnace_temperature}] [-v]
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-o, --output` | `.` | Output directory |
| `-f, --format` | `parquet` | Output format |
| `-b, --baseline` | — | Baseline file for subtraction — a `.ngb-bs3`/`.ngb-cla`, or a `.ngb-ds3`/`.ngb-dla` whose embedded correction is used (output gains a `_baseline_subtracted` suffix) |
| `--run` | `sample` | What to export from `.ngb-ds3`/`.ngb-dla` files: `sample`, `correction`, or `corrected` (non-default output gains a `_correction`/`_corrected` suffix) |
| `--dynamic-axis` | `time` | Axis for dynamic-segment alignment |
| `-v, --verbose` | off | Debug logging |

### pyngb inspect

Show document structure: sections, tables, coverage, unknown fields.

```
pyngb inspect FILE... [--stream N] [--values] [--unknown] [--coverage] [--json]
```

| Flag | Default | Meaning |
|------|---------|---------|
| `--stream` | `1` | Stream for the table listing / cross-file comparison |
| `--values` | off | Show decoded field values in the table listing |
| `--unknown` | off | Only the unknown-field census (the format-mapping to-do list) |
| `--coverage` | off | Only byte-coverage accounting (gap bytes and span kinds) |
| `--json` | off | Machine-readable output |

With multiple files, `inspect` cross-references scalar fields on the selected
stream and reports which differ between files.

### pyngb validate

Run data-quality checks (`QualityChecker.full_validation`) on each file.

```
pyngb validate FILE... [--json]
```

Exit code 1 if any file is invalid or unparseable.

## Usage Examples

### Complete Analysis Workflow

```python
from pyngb import read_ngb, add_dtg, normalize_to_initial_mass, BatchProcessor
import polars as pl
import json

# Single file analysis
table = read_ngb("sample.ngb-ss3", baseline_file="baseline.ngb-bs3")
table = normalize_to_initial_mass(table)
table = add_dtg(table, smooth="medium")

# Convert to DataFrame
df = pl.from_arrow(table)

# Access metadata
metadata = json.loads(table.schema.metadata[b"file_metadata"])
print(f"Sample: {metadata['sample_name']}")
print(f"Mass loss: {(1 - df['mass'].min()) * 100:.1f}%")  # mass is normalized in place

# Batch processing
processor = BatchProcessor(max_workers=4)
results = processor.process_directory("./data/", output_format="parquet")
```

### Error Handling

```python
from pyngb import read_ngb, NGBParseError, NGBCorruptedFileError

try:
    table = read_ngb("sample.ngb-ss3")
except FileNotFoundError:
    print("File not found")
except NGBCorruptedFileError as e:
    print(f"Corrupted file (stream={e.stream}, offset={e.offset}): {e}")
except NGBParseError as e:
    print(f"Parsing failed: {e}")
```

### Custom Analysis

```python
import numpy as np
import polars as pl
from scipy.signal import find_peaks

df = pl.from_arrow(table)
temperature = df["sample_temperature"].to_numpy()
dtg_values = df["dtg"].to_numpy()

peaks, _ = find_peaks(-dtg_values, height=0.01)
print(f"Decomposition peaks at: {temperature[peaks]} °C")
```

For the format itself see [Binary Format](binary-format.md); for the
internal design see [Architecture](architecture.md).
