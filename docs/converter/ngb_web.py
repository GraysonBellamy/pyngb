# SPDX-FileCopyrightText: 2025-present GraysonBellamy <gbellamy@umd.edu>
#
# SPDX-License-Identifier: MIT
"""Python side of the in-browser NGB converter (docs/ngb-to-csv.md).

Runs under Pyodide inside a web worker, but uses nothing Pyodide-specific, so
``tests/test_web_converter.py`` exercises it with the regular interpreter.
"""

from __future__ import annotations

import io
import json
import logging
import math
import zipfile
from contextlib import contextmanager
from pathlib import Path, PureWindowsPath
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

import pyngb

PREVIEW_POINTS = 1500
SEGMENT_POINTS = 50  # so a short hold beside long ramps is still drawn
SAMPLE_ROWS = 8

#: Per file: every row, the metadata to export, and the segments by number.
_LOADED: dict[str, tuple[pl.DataFrame, dict[str, Any], dict[int, dict[str, Any]]]] = {}


def clear() -> None:
    """Forget every loaded file."""
    _LOADED.clear()


@contextmanager
def _logged_warnings(into: list[str]):
    """Collect what baseline subtraction warns about, each message once."""
    handler = logging.Handler(logging.WARNING)
    handler.emit = lambda record: (
        None if record.getMessage() in into else into.append(record.getMessage())
    )
    logger = logging.getLogger("pyngb.baseline")
    logger.addHandler(handler)
    try:
        yield
    finally:
        logger.removeHandler(handler)


def _aligned(table: pa.Table) -> str:
    """Name the axis the correction was aligned on."""
    axis = table.schema.metadata[b"dynamic_axis"].decode()
    return f"aligned on {axis.replace('_', ' ')}"


def _recorded_correction(metadata: dict[str, Any]) -> str:
    """The name of the correction file a run was measured with, or ""."""
    return PureWindowsPath(str(metadata.get("correction_file_path") or "")).name


def _companion(metadata: dict[str, Any], opened: dict[str, str] | None) -> str | None:
    """The path of a sample run's own correction file, if it is open too."""
    if metadata.get("measurement_type") != "sample":
        return None
    recorded = _recorded_correction(metadata).casefold()
    paths = {name.casefold(): path for name, path in (opened or {}).items()}
    return paths.get(recorded) if recorded else None


def _read(
    path: str, run: str, baseline: str | None, axis: str, metadata: dict[str, Any]
) -> tuple[pa.Table, str, list[str]]:
    """Read one file, applying a correction for ``run="auto"`` if there is one."""
    warnings: list[str] = []
    embeds_correction = metadata.get("measurement_type") == "sample_correction"

    if not embeds_correction:
        if run == "correction":
            warnings.append(
                "This file has no built-in correction run, so its own data is shown."
            )
        if baseline and metadata.get("measurement_type") == "correction":
            warnings.append(
                "This is a correction run itself, so your correction file was "
                "not subtracted from it."
            )
        elif baseline and run != "sample":
            try:
                with _logged_warnings(warnings):
                    table = pyngb.read_ngb(
                        path, baseline_file=baseline, dynamic_axis=axis
                    )
            except (ValueError, zipfile.BadZipFile, pyngb.NGBParseError) as e:
                problem = (
                    "it isn't an NGB file" if isinstance(e, zipfile.BadZipFile) else e
                )
                warnings.append(
                    f'Could not subtract "{Path(baseline).name}", showing '
                    f"uncorrected data: {problem}"
                )
                return pyngb.read_ngb(path), "as measured", warnings
            shown = f"corrected with {Path(baseline).name}, {_aligned(table)}"
            return table, shown, warnings
        return pyngb.read_ngb(path), "as measured", warnings

    if run == "sample":
        return pyngb.read_ngb(path), "raw sample run", warnings
    if run == "correction":
        table = pyngb.read_ngb(path, run="correction")
        return table, "built-in correction run", warnings
    if baseline:
        warnings.append(
            "This file has its own correction run, which was used instead of "
            "your correction file."
        )
    try:
        with _logged_warnings(warnings):
            table = pyngb.read_ngb(path, run="corrected", dynamic_axis=axis)
    except ValueError as e:
        warnings.append(f"Could not apply the correction, showing raw data: {e}")
        return pyngb.read_ngb(path), "raw sample run", warnings
    shown = f"corrected with its built-in correction run, {_aligned(table)}"
    return table, shown, warnings


def _hint(metadata: dict[str, Any], baseline: str | None) -> str | None:
    """Name the correction file an uncorrected sample run was measured with."""
    if metadata.get("measurement_type") != "sample" or baseline:
        return None
    recorded = _recorded_correction(metadata)
    if not recorded:  # measured without a correction, so none is missing
        return None
    return (
        "This run has not been corrected for the empty-crucible baseline. "
        f'To correct it, open "{recorded}" as well, or choose another file '
        'under "Correction file".'
    )


def _positive(value: Any) -> float | None:
    """``value`` as a float if it is a usable positive number."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number > 0 else None


def _has_dsc_calibration(metadata: dict[str, Any]) -> bool:
    """Whether the file stores a usable sensitivity curve (unset ones are 0)."""
    constants = metadata.get("calibration_constants") or {}
    return bool(constants.get("p1")) and any(
        constants.get(p) for p in ("p2", "p3", "p4", "p5")
    )


def _segments(table: pa.Table, metadata: dict[str, Any]) -> dict[int, dict[str, Any]]:
    """Describe each program segment, numbered from 1.

    Ramps show the temperatures reached and the programmed rate, which a
    furnace often can't follow when cooling. Holds show the set temperature.
    """
    program = metadata.get("temperature_program") or {}
    temperature = table["sample_temperature"].to_numpy()
    time = table["time"].to_numpy()
    described = {}
    for number, segment in enumerate(pyngb.get_segments(table), start=1):
        first, last = segment.start, segment.end - 1
        stage = program.get(segment.stage, {})
        begin, end = (round(float(temperature[i])) for i in (first, last))
        seconds = float(time[last] - time[first])
        planned = stage.get("time") or 0.0
        if math.isclose(seconds, planned, rel_tol=0.02):  # not stopped early
            seconds = planned
        minutes = f"{seconds / 60:.3g} min"
        if segment.kind == "isothermal":
            kind = "isothermal"
            label = f"Isothermal {round(stage['temperature'])} °C, {minutes}"
        elif segment.kind == "dynamic":
            kind = "heating" if temperature[last] >= temperature[first] else "cooling"
            rate = f"{abs(stage['heating_rate']):.3g} K/min"
            label = f"{kind.capitalize()} {begin} → {end} °C, {rate}"
        else:
            kind = "other"
            label = f"Outside the program, {begin} → {end} °C, {minutes}"
        described[number] = {
            "number": number,
            "kind": kind,
            "label": label,
            "start": segment.start,
            "rows": segment.end - segment.start,
        }
    return described


def _to_frame(
    table: pa.Table,
    metadata: dict[str, Any],
    warnings: list[str],
    blank: bool,
    smoothing: str,
) -> pl.DataFrame:
    """Label columns with units and append the usual derived columns."""
    frame = pl.from_arrow(table)
    assert isinstance(frame, pl.DataFrame)
    names = {}
    for column in frame.columns:
        unit = pyngb.get_column_units(table, column)
        names[column] = (
            column if unit in (None, "", "unknown") else f"{column} [{unit}]"
        )

    if blank:  # an empty run has no sample to express anything relative to
        return frame.rename(names)

    derived: list[pl.Series] = []
    sample_mass = _positive(metadata.get("sample_mass"))
    if "mass" in frame.columns:
        dtg = pyngb.add_dtg(table, smooth=smoothing)["dtg"].to_numpy()
        if sample_mass is None:
            warnings.append("No sample mass in the file, so mass % was not added.")
            derived.append(pl.Series("dtg [mg/min]", dtg))
        else:
            percent = 100.0 * (1.0 + frame["mass"] / sample_mass)
            derived.append(percent.alias("mass_percent [%]"))
            derived.append(pl.Series("dtg [%/min]", 100.0 * dtg / sample_mass))
    if "dsc_signal" in frame.columns:
        if not _has_dsc_calibration(metadata):
            warnings.append(
                "This file has no DSC sensitivity calibration, so DSC in "
                "mW/mg was not added. The µV signal is included."
            )
        elif sample_mass is None:
            warnings.append(
                "No sample mass in the file, so DSC in mW/mg was not added."
            )
        else:
            try:
                calibrated = pyngb.apply_dsc_calibration(table)
                per_mass = calibrated["dsc_signal"].to_numpy() / sample_mass
                derived.append(pl.Series("dsc [mW/mg]", per_mass))
            except (ValueError, KeyError) as e:
                warnings.append(f"DSC in mW/mg was not added: {e}")
    if "length_change" in frame.columns:
        try:
            relative = pyngb.normalize_to_initial_length(table)["length_change"]
            derived.append(pl.Series("dL/L0 [%]", 100.0 * relative.to_numpy()))
        except ValueError as e:
            warnings.append(f"dL/L0 was not added: {e}")
    return frame.rename(names).with_columns(derived)


def _clean(values: list[Any]) -> list[Any]:
    """Replace NaN and infinities, which JSON cannot carry."""
    return [
        None if isinstance(v, float) and not math.isfinite(v) else v for v in values
    ]


def _displayed(frame: pl.DataFrame, minutes: bool, invert_dsc: bool) -> pl.DataFrame:
    """Apply the time unit and DSC sign, naming columns to match.

    Which way exothermic peaks point depends on which side of the sensor the
    sample was on, which the file doesn't say. An inverted column gets its own
    name, so an exported file can't be mistaken for the recorded sign.
    """
    if minutes:
        frame = frame.with_columns(pl.col("time [s]") / 60).rename(
            {"time [s]": "time [min]"}
        )
    if invert_dsc:
        dsc = [c for c in frame.columns if c.startswith("dsc")]
        frame = frame.with_columns(-pl.col(c) for c in dsc).rename(
            {c: c.replace(" [", "_inverted [") for c in dsc}
        )
    return frame


def _state(table: pa.Table, metadata: dict[str, Any], run: str) -> str:
    """Whether a baseline was subtracted, to tell files on one plot apart."""
    kind = metadata.get("measurement_type")
    if kind == "correction" or (kind == "sample_correction" and run == "correction"):
        return "correction run"
    # pyngb records the axis whenever it subtracts something.
    corrected = b"dynamic_axis" in table.schema.metadata
    return "corrected" if corrected else "not corrected"


def _select(key: str, numbers: list[int] | None) -> pl.DataFrame:
    """The rows of the chosen segments, in measurement order (None: all rows)."""
    frame, _, segments = _LOADED[key]
    if numbers is None:
        return frame
    chosen = [segments[n] for n in sorted(set(numbers))]
    if not chosen:
        return frame.clear()
    return pl.concat([frame.slice(s["start"], s["rows"]) for s in chosen])


def preview(key: str, numbers: list[int] | None = None) -> str:
    """Plot points and the first rows of the chosen segments, as JSON."""
    frame = _select(key, numbers)
    step = max(1, math.ceil(frame.height / PREVIEW_POINTS))
    parts = []
    for part in frame.partition_by("segment", maintain_order=True):
        thin = min(step, max(1, part.height // SEGMENT_POINTS))
        # Keep the last row, so neighbouring segments still meet in the plot.
        kept = {*range(0, part.height, thin), part.height - 1}
        parts.append(part[sorted(kept)])
    points = pl.concat(parts) if parts else frame
    return json.dumps(
        {
            "count": frame.height,
            "rows": [_clean(list(r)) for r in frame.head(SAMPLE_ROWS).iter_rows()],
            "points": {c: _clean(points[c].to_list()) for c in frame.columns},
        }
    )


def load(
    path: str,
    key: str,
    run: str = "auto",
    baseline: str | None = None,
    axis: str = "time",
    smoothing: str = "medium",
    minutes: bool = False,
    invert_dsc: bool = False,
    opened: dict[str, str] | None = None,
) -> str:
    """Parse one file, keep it under ``key``, and describe it as JSON.

    ``baseline`` is the correction file to subtract. Without one, a sample
    run is corrected with the file it names as its own correction, if that is
    in ``opened``, which maps the names of all open files to their paths.
    ``axis`` is what a correction is aligned on, and ``smoothing`` the DTG
    smoothing level.
    """
    metadata: dict[str, Any] = dict(pyngb.read_ngb_metadata(path))
    companion = None if baseline else _companion(metadata, opened)
    baseline = baseline or companion
    table, shown, warnings = _read(path, run, baseline, axis, metadata)
    state = _state(table, metadata, run)
    blank = state == "correction run"
    segments = _segments(table, metadata)
    # Derived columns come from the whole run, so a segment's values are the
    # same whether or not it is exported on its own.
    frame = _to_frame(table, metadata, warnings, blank, smoothing)
    frame = _displayed(frame, minutes, invert_dsc).with_columns(
        pl.concat(
            [pl.repeat(n, s["rows"], dtype=pl.Int32) for n, s in segments.items()],
            how="vertical",
        ).alias("segment")
    )
    if invert_dsc and any(c.startswith("dsc") for c in frame.columns):
        shown += ", DSC sign inverted"
    metadata = {**metadata, "exported_data": shown}
    if any(c.startswith("dtg") for c in frame.columns):
        metadata["exported_dtg_smoothing"] = smoothing
    _LOADED[key] = (frame, metadata, segments)

    summary = {
        "Sample": metadata.get("sample_name"),
        "Instrument": metadata.get("instrument_model") or metadata.get("instrument"),
        "Measured": str(metadata.get("date_performed") or "")[:10] or None,
        "Data": shown,
        "Rows": f"{frame.height:,}",
    }
    return json.dumps(
        {
            "summary": {k: v for k, v in summary.items() if v},
            "state": state,
            # The open file this one was corrected with, by its path.
            "paired": companion if state == "corrected" else None,
            "hint": _hint(metadata, baseline),
            "warnings": warnings,
            "columns": frame.columns,
            "segments": list(segments.values()),
            "preview": json.loads(preview(key)),
        }
    )


def _short(frame: pl.DataFrame) -> pl.DataFrame:
    """Drop the digits that only come from storing decimals in binary.

    Channels are recorded as 32-bit numbers, so -0.106 arrives here as
    -0.10599999874830246. Those get the shortest decimal that still gives the
    recorded number. Calculated columns keep nine significant digits.
    """
    columns = []
    for column in frame.iter_columns():
        if column.dtype == pl.Float64:
            single = column.cast(pl.Float32)
            if single.cast(pl.Float64).equals(column):
                column = single.cast(pl.String).cast(pl.Float64)
            else:
                column = column.round_sig_figs(9)
        columns.append(column)
    return pl.DataFrame(columns)


def _csv(frame: pl.DataFrame, decimal_comma: bool) -> bytes:
    # The byte order mark is what makes Excel read "°C" and "µV" correctly.
    text = _short(frame).write_csv(
        separator=";" if decimal_comma else ",", decimal_comma=decimal_comma
    )
    return b"\xef\xbb\xbf" + text.encode("utf-8")


def _flat(metadata: dict[str, Any], prefix: str = "") -> list[tuple[str, Any]]:
    rows: list[tuple[str, Any]] = []
    for key, value in metadata.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            rows.extend(_flat(value, f"{name}."))
        elif isinstance(value, str) or (
            isinstance(value, (int, float)) and math.isfinite(value)
        ):
            rows.append((name, value))
        else:
            rows.append((name, json.dumps(value, default=str)))
    return rows


def _xlsx(frame: pl.DataFrame, metadata: dict[str, Any]) -> bytes:
    import xlsxwriter

    buffer = io.BytesIO()
    # Text from the file is data: never let Excel treat it as a formula or link.
    options = {
        "in_memory": True,
        "strings_to_formulas": False,
        "strings_to_urls": False,
        "nan_inf_to_errors": True,
    }
    with xlsxwriter.Workbook(buffer, options) as book:
        bold = book.add_format({"bold": True})
        data = book.add_worksheet("Data")
        data.freeze_panes(1, 0)
        for index, column in enumerate(_short(frame).iter_columns()):
            data.write_string(0, index, column.name, bold)
            data.write_column(1, index, _clean(column.to_list()))
            data.set_column(index, index, max(12, len(column.name) + 2))
        info = book.add_worksheet("Metadata")
        info.set_column(0, 0, 44)
        info.set_column(1, 1, 60)
        for row, (name, value) in enumerate(_flat(metadata)):
            info.write_string(row, 0, name, bold)
            info.write(row, 1, value)
    return buffer.getvalue()


def _described(key: str, numbers: list[int] | None) -> dict[str, Any]:
    """The metadata to export with the chosen segments."""
    _, metadata, segments = _LOADED[key]
    return {
        **metadata,
        "exported_segments": {
            str(n): s["label"]
            for n, s in segments.items()
            if numbers is None or n in numbers
        },
    }


def _json(metadata: dict[str, Any]) -> bytes:
    text = json.dumps(metadata, indent=2, ensure_ascii=False, default=str)
    return text.encode("utf-8")


def export(
    key: str,
    fmt: str,
    decimal_comma: bool = False,
    numbers: list[int] | None = None,
) -> bytes:
    """Return a loaded file as ``csv``, ``xlsx``, ``parquet`` or ``json`` bytes.

    ``numbers`` limits the rows to those segments; None exports all of them.
    """
    frame = _select(key, numbers)
    if fmt == "csv":
        return _csv(frame, decimal_comma)
    if fmt == "xlsx":
        return _xlsx(frame, _described(key, numbers))
    if fmt == "parquet":
        buffer = io.BytesIO()
        # Not frame.write_parquet: the browser build of polars leaves it out.
        pq.write_table(frame.to_arrow(), buffer)
        return buffer.getvalue()
    if fmt == "json":
        return _json(_described(key, numbers))
    raise ValueError(f"Unknown format: {fmt}")


def export_all(
    names: dict[str, str],
    decimal_comma: bool = False,
    numbers: dict[str, list[int]] | None = None,
) -> bytes:
    """Return a ZIP with a CSV and its metadata for each file in ``names``.

    ``names`` maps keys to the file names to use, without an extension.
    ``numbers`` maps keys to the segments to keep; files not in it are whole.
    """
    buffer = io.BytesIO()
    used: set[str] = set()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for key, name in names.items():
            base = Path(name).name
            unique, n = base, 2
            while unique in used:
                unique, n = f"{base}_{n}", n + 1
            used.add(unique)
            chosen = (numbers or {}).get(key)
            archive.writestr(f"{unique}.csv", _csv(_select(key, chosen), decimal_comma))
            archive.writestr(f"{unique}.json", _json(_described(key, chosen)))
    return buffer.getvalue()
