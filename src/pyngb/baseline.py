"""
Baseline subtraction for NGB data.

This module subtracts baseline measurements from sample data, handling
isothermal and dynamic segments appropriately. It operates purely on parsed
DataFrames and metadata; loading files and orchestrating the subtraction is
the API layer's job (``read_ngb(path, baseline_file=...)``).

Every column listed under ``baseline_subtracted`` in
:data:`~pyngb.constants.FIELD_APPLICABILITY` is subtracted when both frames
carry it: the STA mass and DSC signals, and the dilatometer's length change.
For a dilatometer the blank correction alone is not the corrected curve —
Proteus restores the reference standard's literature expansion over the
sample length afterwards; :func:`apply_expansion_standard` is that step.
"""

import logging
import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

import numpy as np
import polars as pl

from .constants import FIELD_APPLICABILITY, FileMetadata
from .format.maps import STAGE_TYPE_BODY

__all__ = [
    "BaselineSubtractor",
    "Segment",
    "apply_expansion_standard",
    "recorded_segments",
]

logger = logging.getLogger(__name__)
logger.addHandler(logging.NullHandler())

#: Columns baseline subtraction operates on (when present in both frames).
CORRECTABLE_COLUMNS: tuple[str, ...] = tuple(FIELD_APPLICABILITY["baseline_subtracted"])

#: How far apart (°C) two runs' programmed starting temperatures may be. They
#: usually follow the room's, so runs meant to match can differ slightly.
MAX_START_DIFFERENCE = 5.0


@dataclass(frozen=True)
class Segment:
    """The contiguous rows one stage of the temperature program recorded.

    ``stage`` is the temperature-program stage key the rows belong to, or
    ``None`` for rows recorded outside the program (e.g. a post-program
    cooling tail). Baseline subtraction treats each segment as one unit.
    """

    start: int  # inclusive row index
    end: int  # exclusive row index
    kind: Literal["isothermal", "dynamic", "uncovered"]
    stage: str | None


def _body_stages(
    temperature_program: dict[str, dict[str, Any]],
) -> list[tuple[str, dict[str, Any]]]:
    """The stages that record data, in program order.

    Programs also list stages that never do: the starting condition, the
    emergency-reset limit, and on some instruments the preparation before the
    run and the cooling after it. A stage without a type is taken as a body
    stage.
    """
    return [
        (name, stage)
        for name, stage in temperature_program.items()
        if stage.get("stage_type", STAGE_TYPE_BODY) == STAGE_TYPE_BODY
    ]


def _stage_kind(stage: dict[str, Any]) -> Literal["isothermal", "dynamic"]:
    return "isothermal" if abs(stage.get("heating_rate", 0.0)) < 0.01 else "dynamic"


def _start_and_first_ramp(
    temperature_program: dict[str, dict[str, Any]],
) -> tuple[list[str], str | None]:
    """The stages at the starting temperature, and the ramp that leaves it."""
    body = {name for name, _ in _body_stages(temperature_program)}
    start: list[str] = []
    for name, stage in temperature_program.items():
        if name in body and _stage_kind(stage) == "dynamic":
            return start, name
        start.append(name)
    return [], None  # never leaves it, so there is no start to tell apart


def recorded_segments(
    rows: Sequence[tuple[int, int]], temperature_program: dict[str, dict[str, Any]]
) -> list[Segment]:
    """Segments from the row counts the file itself stores per stage.

    Parameters
    ----------
    rows : sequence of (int, int)
        ``(ordinal, rows)`` pairs from :func:`pyngb.format.segment_rows`.
    temperature_program : dict
        Temperature program metadata from the file

    Returns
    -------
    list[Segment]
        Ordered, non-overlapping segments covering every recorded row.
    """
    stages = _body_stages(temperature_program)
    segments: list[Segment] = []
    start = 0
    for ordinal, count in rows:
        end = start + count
        if 0 <= ordinal < len(stages):
            name, stage = stages[ordinal]
            segments.append(Segment(start, end, _stage_kind(stage), name))
        else:
            segments.append(Segment(start, end, "uncovered", None))
        start = end
    return segments


class BaselineSubtractor:
    """Handles baseline subtraction operations for NGB data."""

    def identify_segments(
        self, df: pl.DataFrame, temperature_program: dict[str, dict[str, Any]]
    ) -> list[Segment]:
        """
        Estimate program segments from the stage durations.

        For data without recorded segment boundaries; tables returned by
        ``read_ngb`` carry the exact ones, see :func:`pyngb.get_segments`.

        Stage boundaries come from cumulative stage durations matched against
        the ``time`` column. The final stage is closed on the right so a
        sample recorded exactly at the program's end still belongs to it, and
        rows recorded after the program ends form a trailing "uncovered"
        segment — no row is ever dropped.

        Parameters
        ----------
        df : pl.DataFrame
            The data to analyze
        temperature_program : dict
            Temperature program metadata from the file

        Returns
        -------
        list[Segment]
            Ordered, non-overlapping segments covering all rows of ``df``.
        """
        times = df["time"].to_numpy()
        n = len(times)

        # Cumulative stage end-times, in program order
        stages: list[tuple[str, dict[str, Any], float]] = []
        cumulative_time = 0.0
        for stage_name, stage in _body_stages(temperature_program):
            cumulative_time += stage.get("time", 0.0)
            stages.append((stage_name, stage, cumulative_time))

        segments: list[Segment] = []
        idx = 0
        for i, (stage_name, stage, end_time) in enumerate(stages):
            side: Literal["left", "right"] = "right" if i == len(stages) - 1 else "left"
            stop = int(np.searchsorted(times, end_time, side=side))
            if stop > idx:
                segments.append(Segment(idx, stop, _stage_kind(stage), stage_name))
                idx = stop

        if idx < n:
            segments.append(Segment(idx, n, "uncovered", None))

        return segments

    def interpolate_baseline(
        self, sample_segment: pl.DataFrame, baseline_segment: pl.DataFrame, axis: str
    ) -> pl.DataFrame:
        """
        Interpolate baseline data to match sample data points.

        Parameters
        ----------
        sample_segment : pl.DataFrame
            Sample data segment
        baseline_segment : pl.DataFrame
            Baseline data segment
        axis : str
            Axis to interpolate on ("time", "sample_temperature", or "furnace_temperature")

        Returns
        -------
        pl.DataFrame
            Interpolated baseline data
        """
        if axis not in sample_segment.columns or axis not in baseline_segment.columns:
            logger.warning(f"Axis '{axis}' not found in data, falling back to 'time'")
            axis = "time"

        # Get sample axis values for interpolation
        sample_axis = sample_segment[axis].to_numpy()
        baseline_axis = baseline_segment[axis].to_numpy()

        # Create interpolated baseline DataFrame
        interpolated_data = {"axis_values": sample_axis}

        # Interpolate each column we need for subtraction
        for col in CORRECTABLE_COLUMNS:
            if col in baseline_segment.columns:
                baseline_values = baseline_segment[col].to_numpy()

                # Remove any NaN values for interpolation
                valid_mask = ~(np.isnan(baseline_axis) | np.isnan(baseline_values))
                if np.sum(valid_mask) < 2:
                    # Not enough valid points for interpolation
                    interpolated_values = np.full_like(sample_axis, np.nan)
                else:
                    valid_baseline_axis = baseline_axis[valid_mask]
                    valid_baseline_values = baseline_values[valid_mask]

                    # np.interp requires an increasing axis. Sensor noise
                    # leaves tiny local inversions even on a clean heating
                    # ramp, and a cooling stage arrives reversed; sorting
                    # handles both. (Whether the axis is a usable coordinate
                    # at all is decided upstream by _resolve_axis.)
                    order = np.argsort(valid_baseline_axis, kind="stable")

                    # Linear interpolation, extrapolate with constant values
                    interpolated_values = np.interp(
                        sample_axis,
                        valid_baseline_axis[order],
                        valid_baseline_values[order],
                    )

                interpolated_data[col] = interpolated_values

        # Add the axis column
        interpolated_data[axis] = sample_axis

        return pl.DataFrame(interpolated_data)

    def _resolve_axis(self, baseline_segment: pl.DataFrame, axis: str) -> str:
        """Return ``axis`` if it is a usable interpolation coordinate over
        this baseline segment, else fall back to ``"time"`` with a warning.

        A usable axis moves essentially monotonically across the segment: the
        ratio of net travel to total travel is ~1 for a heating or cooling
        ramp (sensor noise only) and collapses toward 0 for isothermal holds
        or heat-then-cool spans, where interpolating on temperature maps one
        temperature to many times and produces nonsense.
        """
        if axis == "time" or axis not in baseline_segment.columns:
            # A missing axis already falls back to time in interpolate_baseline
            return axis

        x = baseline_segment[axis].to_numpy()
        x = x[~np.isnan(x)]
        if len(x) < 2:
            return axis

        total_travel = float(np.abs(np.diff(x)).sum())
        if total_travel == 0.0 or abs(float(x[-1] - x[0])) / total_travel < 0.95:
            logger.warning(
                f"Axis '{axis}' is not monotonic over this baseline segment "
                "(isothermal hold or heating-direction change); falling back "
                "to 'time' for baseline alignment"
            )
            return "time"

        return axis

    def subtract_segment(
        self, sample_segment: pl.DataFrame, baseline_segment: pl.DataFrame, axis: str
    ) -> pl.DataFrame:
        """
        Subtract baseline from sample for a single segment.

        Parameters
        ----------
        sample_segment : pl.DataFrame
            Sample data segment
        baseline_segment : pl.DataFrame
            Baseline data segment
        axis : str
            Axis to use for alignment

        Returns
        -------
        pl.DataFrame
            Sample data with baseline subtracted
        """
        # Interpolate baseline to match sample points
        interpolated_baseline = self.interpolate_baseline(
            sample_segment, baseline_segment, axis
        )

        # Start with the original sample data
        result = sample_segment.clone()

        # Subtract every correctable column present on both sides
        for col in CORRECTABLE_COLUMNS:
            if col in result.columns and col in interpolated_baseline.columns:
                baseline_values = interpolated_baseline[col]
                result = result.with_columns(
                    [(pl.col(col) - baseline_values).alias(col)]
                )

        return result

    def validate_temperature_programs(
        self, sample_metadata: FileMetadata, baseline_metadata: FileMetadata
    ) -> None:
        """
        Validate that sample and baseline have compatible temperature programs.

        Every stage must match, except that the programmed starting
        temperature may differ by up to :data:`MAX_START_DIFFERENCE`, which
        also changes how long the first ramp takes. Such a difference is
        logged as a warning.

        Parameters
        ----------
        sample_metadata : FileMetadata
            Sample file metadata
        baseline_metadata : FileMetadata
            Baseline file metadata

        Raises
        ------
        ValueError
            If temperature programs are incompatible
        """
        sample_temp_prog = sample_metadata.get("temperature_program", {})
        baseline_temp_prog = baseline_metadata.get("temperature_program", {})

        if not sample_temp_prog:
            logger.warning("No temperature program found in sample file")
            return

        if not baseline_temp_prog:
            raise ValueError(
                "Baseline file has no temperature program metadata. "
                "Cannot validate compatibility with sample file."
            )

        # Check if both have the same number of stages
        if len(sample_temp_prog) != len(baseline_temp_prog):
            raise ValueError(
                f"Temperature program mismatch: sample has {len(sample_temp_prog)} stages, "
                f"baseline has {len(baseline_temp_prog)} stages"
            )

        start_stages, first_ramp = _start_and_first_ramp(sample_temp_prog)
        start_sample = start_baseline = 0.0  # last ones seen before the ramp
        start_differs = False

        # Check each stage for compatibility
        for stage_key in sample_temp_prog:
            if stage_key not in baseline_temp_prog:
                raise ValueError(
                    f"Stage '{stage_key}' missing in baseline temperature program"
                )

            sample_stage = sample_temp_prog[stage_key]
            baseline_stage = baseline_temp_prog[stage_key]

            for param, name, unit in (
                ("temperature", "target temperature", "°C"),
                ("heating_rate", "heating rate", "K/min"),
                ("time", "duration", "s"),
            ):
                sample_val = sample_stage.get(param, 0.0)
                baseline_val = baseline_stage.get(param, 0.0)

                if not isinstance(sample_val, (int, float)) or not isinstance(
                    baseline_val, (int, float)
                ):
                    if sample_val != baseline_val:
                        raise ValueError(
                            f"Temperature program mismatch in stage '{stage_key}', parameter '{param}': "
                            f"sample={sample_val!r}, baseline={baseline_val!r}"
                        )
                    continue

                if param == "temperature" and stage_key in start_stages:
                    start_sample, start_baseline = sample_val, baseline_val
                    difference = abs(sample_val - baseline_val)
                    if difference > MAX_START_DIFFERENCE:
                        raise ValueError(
                            "Temperature program mismatch: the programmed starting "
                            f"temperatures are {sample_val:g} °C (sample) and "
                            f"{baseline_val:g} °C (baseline), more than "
                            f"{MAX_START_DIFFERENCE:g} °C apart"
                        )
                    start_differs = start_differs or difference > 1e-3
                    continue

                if param == "time" and stage_key == first_ramp and start_differs:
                    # Starting warmer shortens a heating ramp by this much.
                    head_start = start_sample - start_baseline
                    if sample_stage.get("temperature", 0.0) < start_sample:
                        head_start = -head_start
                    seconds = 60.0 * head_start / abs(sample_stage["heating_rate"])
                    if math.isclose(sample_val, baseline_val - seconds, abs_tol=1.0):
                        continue

                # Stage values derive from float32 and durations are scaled
                # x60, so a fixed absolute tolerance is too tight for large
                # values (float32 spacing at 7200 s is ~1e-3 already).
                if not math.isclose(
                    sample_val, baseline_val, rel_tol=1e-5, abs_tol=1e-3
                ):
                    raise ValueError(
                        f"Temperature program mismatch: the {name} of {stage_key} "
                        f"is {sample_val:g} {unit} (sample) and "
                        f"{baseline_val:g} {unit} (baseline)"
                    )

        if start_differs:
            logger.warning(
                "The programmed starting temperatures differ: "
                f"{start_sample:g} °C (sample) and {start_baseline:g} °C (baseline)"
            )
        logger.info("Temperature programs validated successfully")

    def process_baseline_subtraction(
        self,
        sample_df: pl.DataFrame,
        baseline_df: pl.DataFrame,
        sample_metadata: FileMetadata,
        baseline_metadata: FileMetadata,
        dynamic_axis: str = "time",
        *,
        sample_segments: list[Segment] | None = None,
        baseline_segments: list[Segment] | None = None,
    ) -> pl.DataFrame:
        """
        Process complete baseline subtraction.

        Parameters
        ----------
        sample_df : pl.DataFrame
            Sample data
        baseline_df : pl.DataFrame
            Baseline data
        sample_metadata : FileMetadata
            Sample file metadata containing temperature program
        baseline_metadata : FileMetadata
            Baseline file metadata containing temperature program
        dynamic_axis : str
            Axis to use for dynamic segment subtraction
        sample_segments, baseline_segments : list[Segment], optional
            The recorded segments of each run. Estimated from the stage
            durations when not given.

        Returns
        -------
        pl.DataFrame
            Processed data with baseline subtracted. Always has exactly as
            many rows as ``sample_df``, in the original order.

        Raises
        ------
        ValueError
            If temperature programs are incompatible
        """
        # Validate temperature programs first
        self.validate_temperature_programs(sample_metadata, baseline_metadata)

        if sample_df.height == 0:
            return sample_df.clone()

        temp_program = sample_metadata.get("temperature_program", {})
        if not temp_program:
            logger.warning("No temperature program found, treating all data as dynamic")
            axis = self._resolve_axis(baseline_df, dynamic_axis)
            return self.subtract_segment(sample_df, baseline_df, axis)

        # Segment both runs by the (validated identical) program so each
        # dynamic sample segment interpolates against the matching baseline
        # stage only. Interpolating a temperature axis against the full
        # baseline run is meaningless wherever that run holds or reverses.
        if sample_segments is None:
            sample_segments = self.identify_segments(sample_df, temp_program)
        if baseline_segments is None:
            baseline_segments = self.identify_segments(baseline_df, temp_program)
        baseline_by_stage = {
            seg.stage: seg for seg in baseline_segments if seg.stage is not None
        }

        n_isothermal = sum(s.kind == "isothermal" for s in sample_segments)
        n_dynamic = sum(s.kind == "dynamic" for s in sample_segments)
        n_uncovered = sum(
            s.end - s.start for s in sample_segments if s.kind == "uncovered"
        )
        logger.info(
            f"Found {n_isothermal} isothermal segments and {n_dynamic} dynamic segments"
        )
        if n_uncovered:
            logger.info(
                f"{n_uncovered} rows lie outside the temperature program "
                "(e.g. post-program cooling); aligning them on time"
            )

        processed_segments = []
        for seg in sample_segments:
            sample_segment = sample_df.slice(seg.start, seg.end - seg.start)

            baseline_match = (
                baseline_by_stage.get(seg.stage) if seg.stage is not None else None
            )
            if (
                baseline_match is not None
                and baseline_match.end - baseline_match.start >= 2
            ):
                baseline_segment = baseline_df.slice(
                    baseline_match.start, baseline_match.end - baseline_match.start
                )
            else:
                # Uncovered rows, and stages the baseline recorded no rows
                # for, align on time against the full baseline run: time
                # interpolation is exact where the runs overlap and clamps to
                # the baseline's endpoints beyond it.
                baseline_segment = baseline_df

            # Isothermal stages always align on time; dynamic stages use the
            # caller-selected axis when it is usable over the matched segment.
            if seg.kind == "dynamic":
                axis = self._resolve_axis(baseline_segment, dynamic_axis)
            else:
                axis = "time"

            processed_segments.append(
                self.subtract_segment(sample_segment, baseline_segment, axis)
            )

        result = pl.concat(processed_segments)

        # Segments partition the sample rows by construction; anything else
        # is a bug in how they were built, not a data problem.
        if result.height != sample_df.height:
            raise RuntimeError(
                f"Baseline subtraction changed the row count "
                f"({sample_df.height} -> {result.height}); this is a pyngb bug"
            )

        return result


def apply_expansion_standard(
    df: pl.DataFrame,
    metadata: FileMetadata,
    baseline_metadata: FileMetadata | None = None,
) -> pl.DataFrame:
    """Restore the reference standard's expansion after a blank correction.

    A push-rod dilatometer records the sample's length change against its
    own sample holder and push rod. The blank correction run subtracted by
    :class:`BaselineSubtractor` removes the whole system's expansion, which
    over-corrects by the expansion of the holder material along the sample
    length; Proteus adds that back from the literature curve of the
    reference standard (``expansion_standard`` in the metadata)::

        length_change += sample_length * curve(sample_temperature)

    with ``sample_length`` converted from mm to µm and the curve linearly
    interpolated (verified against Proteus exports of four runs to a
    residual of ~2e-6 in dL/L0; cubic interpolation changes nothing). The
    curve is used as stored, relative to 20 °C — it is not re-zeroed at the
    run's start temperature.

    Only blank corrections are supported: a correction measured with a
    reference sample would need a length-scaling term that has not been
    verified, so a ``baseline_metadata`` carrying a positive
    ``sample_length`` is refused.

    Parameters
    ----------
    df : pl.DataFrame
        Baseline-subtracted data with ``length_change`` (µm) and
        ``sample_temperature`` (°C) columns.
    metadata : FileMetadata
        The sample's metadata: ``sample_length`` (mm) and
        ``expansion_standard["curve"]`` are required.
    baseline_metadata : FileMetadata, optional
        The correction's metadata, used to refuse non-blank corrections.

    Returns
    -------
    pl.DataFrame
        ``df`` with ``length_change`` corrected in place (same units).

    Raises
    ------
    ValueError
        A required column or metadata key is missing, or the correction
        was not measured blank.
    """
    for column in ("length_change", "sample_temperature"):
        if column not in df.columns:
            raise ValueError(f"Column '{column}' not found in table")

    if baseline_metadata is not None:
        baseline_length = baseline_metadata.get("sample_length")
        if isinstance(baseline_length, (int, float)) and baseline_length > 0:
            raise ValueError(
                f"the correction run was measured with a {baseline_length} mm "
                "reference sample; only blank corrections (no sample) are "
                "supported"
            )

    sample_length = metadata.get("sample_length")
    if not isinstance(sample_length, (int, float)) or sample_length <= 0:
        raise ValueError(
            "sample_length (the initial sample length L0) is missing from the "
            "metadata; the reference standard's expansion cannot be scaled"
        )
    curve = (metadata.get("expansion_standard") or {}).get("curve")
    if not curve or len(curve.get("temperature_c", ())) < 2:
        raise ValueError(
            "expansion_standard curve is missing from the metadata; the "
            "reference standard's expansion cannot be restored"
        )

    temperatures = np.asarray(curve["temperature_c"], dtype=np.float64)
    expansion = np.asarray(curve["expansion"], dtype=np.float64)
    order = np.argsort(temperatures, kind="stable")
    sample_temperature = df["sample_temperature"].to_numpy()
    restored = (
        float(sample_length)
        * 1000.0
        * np.interp(sample_temperature, temperatures[order], expansion[order])
    )
    return df.with_columns(
        (pl.col("length_change") + pl.Series(restored)).alias("length_change")
    )
