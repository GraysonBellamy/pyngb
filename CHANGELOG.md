# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Removed

- Support for Python 3.10, which reached its end of life in October 2026.
  Python 3.11 is now the oldest supported version.

## [0.7.0] - 2026-12-23

Support for DSC 204 F1 (`.ngb-sd7`) and TG 209 F1 (`.ngb-st9`) files, checked
against public datasets and the Proteus exports published with them.

### Added

- Files from before NGB files became ZIP archives (Proteus 5 era). They are a
  single container in an older record encoding, which is rewritten to the
  modern one on opening. On 17 DSC 204 F1 files from 2013, temperature and
  DSC in mW/mg match the Proteus exports to their rounding.
- `Table.parent`: the enclosing table. Each table declares how many children
  it has, so a stream's tables form a tree.
- `get_segments(table)`: the exact rows each stage of the temperature program
  recorded, for slicing out one heating, cooling or isothermal step.
- Baseline-subtracted tables record the axis they were aligned on
  (`dynamic_axis` in the schema metadata).
- A browser converter on the docs site (NGB to CSV, Excel, Parquet or JSON),
  with a choice of program segments, subtraction axis, DTG smoothing and DSC
  sign, and a plot that overlays several files. A sample opened together with
  its correction file is corrected automatically.

### Changed

- `pyngb convert` accepts `.ngb-sd7` and `.ngb-st9` without a warning, and
  processing a directory includes them by default.
- **Baseline subtraction aligns ramps on `"time"` by default for every
  instrument.** STA and DSC files used `"sample_temperature"`, which was never
  checked against Proteus. On nine STA files with Proteus exports, the largest
  mass difference drops from about 0.4 % of the sample mass to 0.004 %. Corrected
  STA curves will change, most at the start of ramps; pass
  `dynamic_axis="sample_temperature"` for the old alignment. `dynamic_axis` no
  longer accepts `None`.
- A baseline is accepted if its programmed starting temperature is within 5 °C of
  the sample's, with a warning. Any difference used to be refused, although the
  setting usually just follows the room temperature.
- `import pyngb` no longer loads SciPy. DTG smoothing is done in NumPy and
  agrees with SciPy to about 1e-12; only `check_dsc_data` still uses SciPy.

### Fixed

- Baseline subtraction split runs by the programmed stage durations, which
  could be a few rows off, and was wrong for programs that list steps before
  or after the recorded run: a 2013 DSC file came out as one isothermal stage. It
  now uses the stage boundaries stored in the data. On nine STA files with
  Proteus exports, this halves the largest mass error with
  `sample_temperature` alignment.
- Metadata came from the wrong measurement in files started from a Proteus
  method: these store the method's metadata next to the run's, in either
  order. Affected TG 209 F1 files reported the method's date and a sample
  mass of -1000 mg, and DSC 204 F1 files lost their DSC calibration.
  Metadata now follows the nesting instead of the order of the tables.

## [0.6.1] - 2026-10-20

### Fixed

- Every read failed under polars 2.0 with `ShapeError: can't broadcast
  Series 'time' of length N to length 0`: polars 2 no longer sizes an empty
  frame from the first column added to it. The frame is now seeded from its
  first channel; polars 1.6 and later still work.

## [0.6.0] - 2026-09-18

Support for NETZSCH push-rod dilatometer files (DIL 402 Expedis, Proteus
8.0.3): `.ngb-dla` ("Sample + Correction") and `.ngb-cla` (correction). They
use the same container, record grammar and dual-run layout as the STA files,
so parsing needed no format-layer changes; what is new is the dilatometer
channel set and metadata, and a correction that reproduces Proteus's
corrected dL/L0. Several findings from that work also apply to STA files.

### Added

- Dilatometer channels: `length_change` (push-rod displacement dL, µm),
  `force` (measured push-rod force, N) and `force_setpoint` (N). The
  all-zero channel `0x82` stays unmapped (column `82`).
- `read_ngb(path, run="corrected")` on a `.ngb-dla` subtracts the embedded
  blank correction from `length_change` and restores the reference
  standard's literature expansion over the sample length
  (`dL += L0 · curve(T)`), as Proteus does. Verified against Proteus CSV
  exports of four runs: residual standard deviation ~2.3e-6 in dL/L0,
  maximum ~7e-6. The step is public as `pyngb.apply_expansion_standard`.
  Corrections measured with a reference sample (L0 > 0) are refused: the
  scaling they need could not be verified.
- `normalize_to_initial_length(table)`, the dilatometer counterpart of
  `normalize_to_initial_mass`: divides `length_change` in place by
  `sample_length`, giving dL/L0 (units `µm/µm`).
- Dilatometer metadata: `sample_length` (L0, mm), `sample_diameter` (mm),
  `sample_cross_section` (mm²), `expansion_standard` (reference material,
  literature source, validity range, record provenance and the literature
  curve; new `ExpansionStandard`/`ExpansionCurve` TypedDicts), and
  `force_setpoint` (N) per program stage and run-level when uniform across
  the body stages. Geometry is reported only alongside a sample length:
  blank corrections can carry stale form values.
- For every instrument: `measurement_type` (`sample`, `correction` or
  `sample_correction`, from the file itself rather than its extension),
  `instrument_model` (e.g. `NETZSCH STA 449F3`) and the measuring ranges
  `mass_range`, `dsc_range` and `length_change_range`.
- The CLI and batch processing accept `.ngb-dla`/`.ngb-cla` without an
  extension warning; `DEFAULT_PATTERNS` now includes `*.ngb-dla`.

### Changed

- **Breaking:** stream-3 channel `0x31` is now the column `cooling_power`
  instead of `31`. Proteus names the channel "Cooling" in the file, and it
  shares the furnace power's channel class; it has never been observed
  non-zero.
- `furnace_power` and `cooling_power` are labelled `%` (heater output as a
  percentage of maximum) instead of `W`. The file stores no unit; watts are
  physically implausible (the DIL holds 952 °C at 7–12, the STA 449 holds
  834 °C at about 37) and no run exceeds 100.
- **Breaking:** the table schema metadata `type` is the instrument family
  read from the file (`STA`, `DIL`) instead of always `STA`.
- **Breaking:** `dynamic_axis` defaults to `None`, meaning `"time"` for
  dilatometer data and `"sample_temperature"` otherwise (unchanged for
  STA). Time alignment reproduces Proteus's corrected dL/L0 3–10× more
  closely at the maximum. `pyngb convert --dynamic-axis` follows the same
  default.
- **Breaking:** `pyngb.format.maps.TEMP_CAL_SUFFIX` and
  `SENSITIVITY_SUFFIX` are replaced by `TEMP_CAL_RECORD_TYPE`,
  `SENS_CAL_RECORD_TYPE` and `CAL_RECORD_PATH_FIELD` (see Fixed).
- Baseline subtraction operates on every column listed as baseline-
  correctable (`mass`, `dsc_signal`, `length_change`) instead of a
  hard-coded pair.
- The validation report is titled "NGB Data Validation Report".

### Fixed

- Calibration record provenance is located by the record table's type
  instead of the path suffix. Identity records Proteus ships
  (`TCALZERO.TCX` and `SENSZERO.EXX` on the two `.ngb-ds3` fixtures,
  `TCALZERO.TMX` on dilatometers) previously lost their `record_path`,
  `date_measured`, `gas` and `comment`.
- `read_ngb(dla, run="corrected")` raised "Column 'mass' not found in
  table".
- `pyngb convert --run corrected` ignored `--dynamic-axis`.

## [0.5.0] - 2026-08-06

Support for "Sample + Correction" measurements (`.ngb-ds3`), fixing
[#198](https://github.com/GraysonBellamy/pyngb/issues/198). A `.ngb-ds3`
embeds two complete raw measurements in one file — the sample run and a
verbatim copy of the correction run it was measured against; nothing is
pre-subtracted (Proteus applies the correction at display time). The parser
previously collapsed the two runs onto the same columns, so every `.ngb-ds3`
sharing a correction parsed to the identical (correction) frame.

### Fixed

- `.ngb-ds3` files parse to the **sample** measurement instead of the
  embedded correction. Data streams are split into runs at repeated channel
  headers; a repeated channel no longer silently overwrites the earlier
  column. Run detection is strict: every run must repeat the full channel
  signature, so a stray duplicate header — or streams disagreeing on the
  run count — raises `NGBCorruptedFileError` instead of fabricating a
  second run.
- Calibration fixpoint metadata (`sensitivity_calibration`,
  `temperature_calibration`) no longer mixes the sample's and the embedded
  correction's calibration standards on `.ngb-ds3` files: stream-1
  extraction is bounded to the sample measurement's blocks.
- The record grammar's terminator model was incomplete: records actually
  end with a run of 6-byte trailer units (`01 00 00 00 <K u16>`), of which
  the classic 9-byte `END_FIELD` (+ 3-byte trailer span) is the K=2/K=3
  chunking. STA-449F3A `.ngb-ds3` files write variant runs (K=3 alone,
  K=4 + K=3) and empty `NULL`-dtype scalars; the tokenizer now decodes
  both, dissolving what were previously opaque oversized "preamble" blobs
  and one malformed span into ordinary records — unlocking, among others,
  the daylight-saving fields of timezone blocks and the p0–p5 sensitivity
  calibration constants on these files. Exactly the observed terminator
  forms are accepted; unknown or truncated ones still surface as malformed
  spans (drift tripwire).
- `timezone`/`utc_offset_minutes` now come from the **run's own** snapshot
  (the first timezone table inside the main metadata document) instead of
  the first table in the stream, which is a calibration-file snapshot.
  Streams carry a snapshot per referenced calibration/correction — NETZSCH
  factory calibrations appear as German-timezone entries worldwide — so
  the old rule reported the wrong environment whenever a referenced file
  was measured under a different timezone or DST state than the run (a
  fixture in this repo reported "Mitteleuropäische Sommerzeit"/+120 for an
  Eastern-time measurement; it now reports EDT/−240).

### Added

- `read_ngb(path, run="sample" | "correction" | "corrected")` selects what
  to load: the raw sample run, the embedded correction run, or the sample
  with the embedded correction subtracted — `run="corrected"` reproduces
  the corrected curves Proteus displays. A non-default `run` on a file
  with no embedded correction raises `ValueError`. The selected run is
  recorded in the table's schema metadata under the `run` key, so exports
  of different runs stay distinguishable.
- Any `.ngb-ds3` passed as `baseline_file` contributes its embedded
  correction run to baseline subtraction of another file.
- `pyngb.format.count_runs()` and `build_dataframe(doc, run=...)` expose
  run handling at the format layer.
- CLI: `pyngb convert --run {sample,correction,corrected}`, `.ngb-ds3`
  accepted as input and baseline; non-default runs are suffixed
  `_correction`/`_corrected`.
- Batch processing: `process_directory`/`NGBDataset.from_directory` accept
  a sequence of patterns and default to `("*.ngb-ss3", "*.ngb-ds3")`.

## [0.4.0] - 2026-07-09

The parsing backbone is rewritten from the ground up: per-field regex
hunting over raw stream bytes is replaced by a strict record-grammar
tokenizer and a queryable document layer. Every byte of every stream section
is now either a decoded record or an explicitly classified span — nothing is
silently skipped, and unknown fields are an enumerable census instead of a
search problem. **Parsed output is byte-identical to 0.3.0 on all six test
fixtures**, pinned by parity goldens with zero tolerances through both parse
paths. The public API is redesigned around the new model; this is a breaking
release with no compatibility shims. Breaking changes are marked
**breaking**.

### Fixed

- **breaking:** temperature-program stages are keyed by their program
  ordinal (encoded in the stage table's category), not by stream order.
  Edited programs serialize out of order, and two fixtures had their
  stages mislabeled — the 20-min stabilization hold at 25 °C was reported
  as the *last* stage when the recorded data shows it executed *first*
  (stage durations match category order exactly). This also fixes baseline
  subtraction's stage segmentation for such files, which walks the program
  cumulatively.
- **breaking:** `purge_1_mfc_flow` / `purge_2_mfc_flow` /
  `protective_mfc_flow` now report the setpoint the run actually used,
  read from the per-stage device states, instead of the `*_LastUsedFlow`
  device parameters — persisted config that is stale for MFCs the run did
  not use (the N2-only fixtures reported 14–20 ml/min on the idle O2
  controller; the true value, now reported, is 0.0). The scalar key is
  emitted when the flow is uniform across the program's body stages;
  gas-switching programs get per-stage values only.

### Added

- MFC extraction is anchored on the stream-1 **device tree** (the
  type-`0x2B07` definition block with its range tables and GUID-matched
  gas records) instead of string matching and ordinal pairing. New
  metadata keys `purge_1_mfc_gas_formula` / `purge_2_mfc_gas_formula` /
  `protective_mfc_gas_formula` (short formula, e.g. `N2`). An MFC
  definition with an unmapped device id (a real fourth controller) logs a
  warning instead of being silently dropped.
- Temperature-program stages now carry `stage_type` (0 = initial, 1 =
  ramp/isothermal, 2 = final/emergency-reset entry) and the per-stage MFC
  flow setpoints (`purge_1_mfc_flow`, `purge_2_mfc_flow`,
  `protective_mfc_flow`, ml/min) read from the device-state snapshots
  that follow each stage table.
- `sensitivity_calibration.fixpoints` (`SensitivityFixpoint`): the enthalpy
  standards behind the p0–p5 `calibration_constants` — `name`,
  `temperature_c`, literature `enthalpy` (J/g, endothermic negative),
  measured `peak_area` (µV·s/mg), `measured_sensitivity` and
  `fitted_sensitivity` (µV/mW), and regression `weight`. Semantics are
  pinned by two exact identities verified on every fixture:
  `measured_sensitivity = peak_area / enthalpy`, and `fitted_sensitivity`
  is the calibration curve evaluated at the standard's transition
  temperature. `SensitivityCalibration` and `SensitivityFixpoint` are
  exported from the package root.
- `read_ngb_metadata(path, *, limits=None)`: the metadata-only fast path
  (stream 1 only; replaces `NGBParser.parse_metadata`). Used by
  `NGBDataset`/batch metadata operations.
- Public document layer: `load_document(path, *, streams=None, limits=None)`
  returns an `NGBDocument` — every table and field of every stream
  (including the otherwise-unread streams 4–6) with query helpers
  (`find`/`first`/`by_category`), byte-coverage accounting, and
  `unknown_fields()`, the census of everything pyngb does not yet map.
  `NGBDocument`, `Table`, and `Field` are exported from the package root.
- `pyngb inspect FILE... [--stream N] [--values] [--unknown] [--coverage]
  [--json]`: document structure, byte coverage, and unknown-field census;
  with multiple files it cross-references scalar fields and reports
  differences. `pyngb validate FILE... [--json]`: data-quality checks with
  a non-zero exit code on invalid files.
- `limits: ParsingConfig | None` keyword on `read_ngb`, `read_ngb_metadata`,
  and `load_document` (replaces reaching `ParsingConfig` in through
  `NGBParser`).
- Container integrity checks: the section directory of every stream is
  parsed and validated (entry framing, section contiguity, EOF closure,
  main-section presence) before any content parsing; violations raise
  `NGBCorruptedFileError`.
- Structured attributes on corruption/limit exceptions
  (`stream`, `offset`, `table_index`, `declared`, `available`, `limit`)
  instead of prose-only messages.
- All nine observed data types are decoded (u16, i32, f32, f64, u8/bytes,
  packed-8, object-ref, string, hash-16); array element counts are validated
  against declared sizes before allocation.

### Changed

- **breaking:** the CLI is subcommand-based. `pyngb convert FILE...` replaces
  the bare `pyngb FILE...` invocation (all flags unchanged under `convert`);
  `pyngb inspect` and `pyngb validate` are new. A bare `pyngb FILE...` is
  now an error.
- **breaking:** structural corruption in data streams (malformed or
  truncated records) now always raises `NGBCorruptedFileError` before
  channel assembly. Metadata-stream grammar violations warn and continue —
  every `FileMetadata` field remains optional.
- Performance on the largest fixture (398 KB, medians): full parse ~30 ms
  (was ~30 ms), metadata-only ~18 ms (was ~12 ms) — within the review budget;
  parity, not speed, was the goal of this release.

### Removed

- **breaking:** `NGBParser` and `PatternConfig`. Call sites become function
  calls: `NGBParser().parse(path)` → `read_ngb(path, return_metadata=True)`,
  `NGBParser().parse_metadata(path)` → `read_ngb_metadata(path)`.
- **breaking:** the `pyngb.binary`, `pyngb.extractors`, and `pyngb.core`
  subpackages and their contents (`BinaryParser`, `DataTypeRegistry` and all
  data-type handlers, `MetadataExtractor`, `DataStreamProcessor`,
  `StreamTables`), plus the marker/pattern constants (`BinaryMarkers`,
  `StreamMarkers`, `DataType`, `DataTypeSizes`, `BinaryProcessing`,
  `PatternOffsets`). The record grammar in `pyngb.format` is the single
  extraction substrate.
- **breaking:** the reverse-engineering helper scripts
  (`ngb_deep_inspect.py`, `discover_patterns.py`,
  `inspect_stream1_metadata.py`, `dump_masses.py`) — superseded by
  `pyngb inspect` and the document layer.

## [0.3.0] - 2026-07-06

A metadata-completeness release driven by a deep investigation of the NGB
binary format across all test fixtures. One extraction bug is fixed (dropped
temperature-calibration fixpoints) and several new provenance fields are
extracted. Breaking changes are marked **breaking**.

### Fixed

- Temperature-calibration fixpoints beyond the fifth are no longer silently
  dropped. The fixpoint scan now covers categories `30 75` .. `3f 75` instead
  of stopping at `34 75`; real files carry 6-9 standards, so every fixture
  previously lost its high-temperature fixpoints (Ag2SO4, CsCl, K2CrO4,
  BaCO3). All recovered fixpoints were verified against the calibration
  polynomial round-trip (residual < 3e-5) and ascend in actual temperature.

### Added

- Calibration provenance on both calibration blocks: `temperature_calibration`
  now also carries `date_measured` (ISO 8601 UTC), `gas`, `crucible_type`,
  `heating_rate` (K/min), and `comment` from the calibration run that produced
  it, read from the `f5 01` source table of the external record.
- New `sensitivity_calibration` metadata block with the same provenance fields
  plus `record_path` (the external `.ngb-es3` record), backed by the
  `SensitivityCalibration` TypedDict.
- Run-environment metadata: `timezone` (Windows timezone name active on the
  instrument PC) and `utc_offset_minutes` (DST-aware), read from the `59 18`
  snapshot table. `date_performed` is UTC; these recover the local wall-clock
  time of the run.
- `correction_file_path`: the correction file selected in the measurement
  definition (`70 17` table, field `43 08`). For sample runs this identifies
  the matching `.ngb-bs3` baseline file.
- MFC flow setpoints: `purge_1_mfc_flow`, `purge_2_mfc_flow`, and
  `protective_mfc_flow` (ml/min), read from the `*_LastUsedFlow`
  device-parameter tables. For MFC channels without a data column in the file
  these are the only record of the flow. Extracted by the new
  `RunEnvironmentExtractor` and an extended `MFCExtractor`.
- `scripts/ngb_deep_inspect.py`: reverse-engineering toolkit with `header`
  (container header + section directory), `census` (every table and field in
  a stream), and `crossref` (field comparison across files) subcommands.

### Changed

- **breaking** `sensitivity_record_path` (top-level string) is replaced by
  `sensitivity_calibration["record_path"]`.

## [0.2.0] - 2026-07-03

A correctness- and hardening-focused release driven by a full source audit.
Several fixes change output for files that were previously parsed silently
wrong (see the channel-attribution and baseline-subtraction entries). The
public API surface was trimmed; breaking changes are marked **breaking**.

### Added

- Temperature-calibration metadata is now extracted from `stream_1` into the new
  `temperature_calibration` field (`coefficients`, `fixpoints`, `record_path`) plus
  a top-level `sensitivity_record_path`. Each fixpoint carries the Proteus
  calibration-table columns `name`, `actual_c`, `measured_c`, `weight`, and
  `corrected_c`, where `corrected_c = measured_c + (1e-3*B0 + 1e-5*B1*T + 1e-8*B2*T²)`
  using the extracted coefficients (verified by round-trip on all sample files).
  Backed by the new `TemperatureCalibration` and `TemperatureFixpoint` TypedDicts
  and `TemperatureCalibrationExtractor`. These values are captured for
  traceability/QA only — the `sample_temperature` channel is already
  temperature-corrected by Proteus, so the coefficients are never re-applied to
  the data.
- Metadata-only parse mode: `NGBParser.parse_metadata(path)` reads and extracts
  `stream_1` only. `NGBDataset.summary()`, `export_metadata()`, and
  `filter_by_metadata()` use it (~30% faster per file), with a parity test
  guaranteeing it never drifts from the full parse.
- Resource limits on untrusted input are now enforced instead of decorative:
  each ZIP member's declared decompressed size is checked before decompression
  (closing the decompression-bomb hole), `max_array_size_mb` is enforced in the
  new public `BinaryParser.parse_data()`, and `NGBParser` accepts a
  `ParsingConfig` so the limits are reachable from the main entry point.
- Structural corruption in data streams now raises `NGBCorruptedFileError`
  (truncated tables, payload/element-count mismatches, unknown data types,
  channel-length mismatches) instead of degrading to debug logs and silently
  missing or short columns.
- The CLI accepts multiple input files (`pyngb *.ngb-ss3`) with per-file error
  isolation, and a non-ZIP input now reports "not a valid NGB file (not a ZIP
  archive)" instead of a traceback.
- `apply_dsc_calibration` is exported from the package root (it was documented
  as public but reachable only via a deep module path).
- `NGBDataset` and `ValidationResult` gained `__repr__`.

### Fixed

- **Channel attribution (data correctness):** `stream_2` channels are now named
  by the header that precedes them instead of a shifted `column_map` that only
  matched files with the canonical channel sequence. In files without the
  purge-2 MFC channel, the purge-1 flow was published as `purge_flow_2` (whose
  MFC metadata says oxygen), misrepresenting pyrolysis runs as oxidizing
  atmospheres. Flow labels are now pinned against MFC gas metadata on all
  fixtures.
- **Baseline subtraction (data correctness):** dynamic segments now interpolate
  only against the baseline rows of the same temperature-program stage (the old
  full-run `np.interp` on a non-monotonic temperature axis returned nonsense
  without error), with a time-axis fallback when the requested axis is not
  essentially monotonic. Output now always has one row per input row — rows at
  a program's exact end and post-program cooling tails were silently dropped.
- `application_version` and `licensed_to` extracted `None` on every file ever
  parsed: both string filters were written with doubled backslashes inside raw
  strings and rejected every candidate.
- String decoding: strict UTF-8 with a strict UTF-16LE fallback replaces
  UTF-8-with-`errors="ignore"`, which silently stripped UTF-16LE payloads to
  ASCII (`'Müller'` → `'Mller'`); undecodable payloads return `None` instead of
  mangled text. Path walk-back accepts printable Latin-1, so paths containing
  characters like umlauts are no longer truncated.
- DSC peak detection rewritten on `scipy.signal.find_peaks` with a robust
  median/MAD dual criterion: a flat trace with tiny noise previously reported
  thousands of "peaks" in O(n²) time.
- `dtg`/`dtg_custom` validate input up front (finite, strictly increasing time)
  instead of smearing NaN/inf across the smoothing window on duplicate
  timestamps or null mass.
- DSC calibration masks samples where the sensitivity curve is not meaningfully
  positive (out-of-range extrapolation could turn 1 µV into −24,596 mW) and
  raises `ValueError` on a zero calibration constant instead of dividing by zero.
- Validation reports degenerate data instead of crashing on it: empty frames,
  all-null columns, and single-row data are findings, not `TypeError`s; a
  single null no longer poisons time-direction, outlier, or
  temperature-constancy checks; a validator crash becomes a finding rather
  than aborting the run. The always-true column-length check that inflated
  `checks_passed` is gone, and reports are plain text instead of emoji.
- `BatchProcessor` honors `skip_errors=False` in the parallel path (strict mode
  previously only worked with `max_workers=1`) and parallel results are
  returned in input order, matching sequential mode.
- `read_ngb()` initializes column metadata (units, processing history, source)
  on every path — `return_metadata=True` without a baseline used to skip it —
  and validates `dynamic_axis` up front on every call.
- Baseline stage comparison type-guards non-numeric stage values and uses a
  relative tolerance suited to float32-derived durations.

### Changed

- **breaking:** dependency floors are now verified minimums — `polars>=1.6`,
  `pyarrow>=14`, `numpy>=1.24`, `scipy>=1.13.1` — and a CI job runs the suite
  on exactly those versions to keep them honest (the old `polars>=0.20` floor
  could never even import). The `test`/`dev`/`performance`/`visualization`
  extras were deleted; dev tooling lives in `[dependency-groups]`. The docs
  extra now installs `zensical` (the docs build migrated off mkdocs-material).
  PEP 639 license metadata, `Typing :: Typed`, and Python 3.14 classifiers.
- **breaking:** `ParsingConfig.max_file_size_mb` is renamed
  `max_stream_size_mb` (it limits a decompressed stream, not the on-disk
  archive); the never-consumed `encoding_fallback` field is deleted.
- **breaking:** the CLI format choice `all` is renamed `both`, unifying on
  `BatchProcessor`'s vocabulary.
- Performance: data arrays decode as NumPy end-to-end (~80× faster on a path
  that was roughly a third of parse time), MFC extraction anchors on its full
  record layout instead of three byte-by-byte Python scans (~20 ms/file),
  column-metadata initialization casts once instead of once per column, file
  hashing streams in 1 MiB chunks, `stream_1` is joined once and shared across
  extractors, and the baseline path no longer parses and hashes the sample
  file twice. Fixture output is byte-identical throughout.
- Parsing a full fixture now takes tens of milliseconds; docs and docstrings
  updated to match.

### Removed

- **breaking:** the dead configuration system — `ValidationConfig`,
  `BatchConfig`, `PyNGBConfig`, `DEFAULT_CONFIG`, `ValidationThresholds`, and
  the `config_validation` module. Only `ParsingConfig` was ever consumed; its
  one useful check moved into `PatternConfig.__post_init__`.
- **breaking:** the standalone `subtract_baseline()` function.
  `read_ngb(path, baseline_file=...)` is the one public path (and unlike the
  standalone function it also tags column metadata). `baseline.py` now holds
  only `Segment` and `BaselineSubtractor`, operating purely on parsed data.
- **breaking:** dead exceptions with no raiser: `NGBBaselineError`,
  `NGBValidationError`, `NGBConfigurationError`, `NGBUnsupportedVersionError`,
  `NGBMetadataExtractionError`. Every remaining `NGBParseError` subclass is
  genuinely a parse error.
- **breaking:** `BinaryMarkers` and `DataType` are no longer package-root
  exports (still importable from `pyngb.constants`); the field-less
  `FileMetadataRequired` TypedDict and the deprecated `api.loaders.main`
  wrapper are deleted.

## [0.1.2] - 2026-04-14

### Added

- `BatchResult` TypedDict describing the per-file outcome of batch processing, re-exported from the package root.
- `NGBResourceLimitError` is now raised from `BinaryParser.split_tables()` when a stream exceeds `ParsingConfig.max_tables_per_stream`. The default limit was tuned to 10,000 after measuring real files (max observed: 545), so no legitimate input is affected.
- `BinaryParser` now accepts an optional `parsing_config: ParsingConfig` argument.

### Changed

- `BinaryParser.parse_value()` return type narrowed from `Any` to `int | float | str | bytes | None`; struct results are explicitly cast.
- Library-level loggers in `baseline`, `batch`, `config_validation`, `util/hashing`, `util/columns`, and `validation/base` now attach a `NullHandler`, matching the rest of the codebase and PEP 282 guidance.
- `BatchProcessor._setup_logging()` no longer skips its StreamHandler when a `NullHandler` is present.
- `parse_value`'s unexpected-exception fallback now logs at `warning` instead of `debug` so silent binary corruption stays visible.
- CLI error handling replaced `except Exception` + `match`/`case` with explicit clauses for `FileNotFoundError`/`ValueError`/`PermissionError`, `NGBParseError`, `ImportError`, and `OSError`. Unknown exceptions now propagate.
- Batch worker-result collector uses `logger.exception()` so subprocess tracebacks survive.

### Fixed

- Overload signatures of `read_ngb()` now document the correct `dynamic_axis` default (`"sample_temperature"`), matching the runtime default and the docstring.

## [0.1.1] - 2025-01-06

### Changed

- All filesystem-related functions now accept both `str` and `pathlib.Path` objects
- Migrated entire codebase to use `pathlib.Path` instead of strings for filesystem operations
- Updated `read_ngb()` to accept `Path` objects for both `path` and `baseline_file` parameters
- Updated `get_hash()` to accept `Path` objects and use `path.open()` instead of `open()`
- Updated `NGBParser.parse()` to accept `Path` objects
- Updated `subtract_baseline()` to accept `Path` objects for both file parameters
- Removed unnecessary `str()` conversions throughout the codebase

### Fixed

- Fixed DSC calibration tests to use Polars instead of pandas (removed implicit pandas dependency)
- Fixed test mocking to use `pathlib.Path.open` instead of `builtins.open`
- Fixed `os.unlink()` usage in tests to use `Path.unlink()`
- Updated test edge cases to handle `Path("")` behavior correctly

### Improved

- Better type safety with `str | Path` type hints throughout the API
- More consistent filesystem operations using Path methods
- Cleaner code with fewer string conversions
- All examples and scripts updated to demonstrate pathlib best practices

### Backwards Compatibility

All changes maintain full backwards compatibility - existing code using string paths will continue to work without modification.

## [0.1.0] - Initial Release

Initial release with core NGB parsing functionality.
