"""
Tests for baseline subtraction functionality.
"""

import pytest
import polars as pl
import pyarrow as pa
from typing import Any

from pyngb import get_column_baseline_status, read_ngb
from pyngb.baseline import BaselineSubtractor


def _subtract(
    sample: Any, baseline: Any, axis: str = "sample_temperature"
) -> pl.DataFrame:
    """Load, subtract, and return a DataFrame via the one public path."""
    df = pl.from_arrow(read_ngb(sample, baseline_file=baseline, dynamic_axis=axis))
    assert isinstance(df, pl.DataFrame)
    return df


class TestBaselineSubtraction:
    """Test baseline subtraction functionality."""

    @pytest.fixture
    def sample_file(self) -> Any:
        """Path to sample test file."""
        return "tests/test_files/Douglas_Fir_STA_10K_250730_R13.ngb-ss3"

    @pytest.fixture
    def baseline_file(self) -> Any:
        """Path to baseline test file."""
        return "tests/test_files/Douglas_Fir_STA_Baseline_10K_250730_R13.ngb-bs3"

    @pytest.fixture
    def incompatible_sample_file(self) -> Any:
        """Path to sample file with incompatible temperature program."""
        return "tests/test_files/DF_FILED_STA_21O2_10K_220222_R1.ngb-ss3"

    @pytest.fixture
    def incompatible_baseline_file(self) -> Any:
        """Path to baseline file with incompatible temperature program."""
        return "tests/test_files/Douglas_Fir_STA_Baseline_10K_250813_R15.ngb-bs3"

    @pytest.fixture
    def sample_data(self, sample_file: Any) -> Any:
        """Load sample data."""
        return read_ngb(sample_file)

    @pytest.fixture
    def baseline_data(self, baseline_file: Any) -> Any:
        """Load baseline data."""
        return read_ngb(baseline_file)

    def test_subtract_baseline_with_temperature_axis(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test baseline subtraction with sample temperature axis."""
        result = _subtract(sample_file, baseline_file, axis="sample_temperature")

        assert result.height > 0
        assert result.width > 0

        # Should have key columns
        expected_columns = ["time", "mass", "dsc_signal"]
        for col in expected_columns:
            assert col in result.columns

    def test_subtract_baseline_with_furnace_axis(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test baseline subtraction with furnace temperature axis."""
        result = _subtract(sample_file, baseline_file, axis="furnace_temperature")

        assert result.height > 0

    def test_subtract_baseline_with_time_axis(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test baseline subtraction with time axis."""
        result = _subtract(sample_file, baseline_file, axis="time")

        assert result.height > 0

    def test_integrated_read_ngb_with_baseline(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test integrated read_ngb with baseline subtraction."""
        result = read_ngb(sample_file, baseline_file=baseline_file)

        assert isinstance(result, pa.Table)
        assert result.num_rows > 0
        assert result.num_columns > 0

        # Convert to DataFrame for column checking
        df = pl.from_arrow(result)
        assert isinstance(df, pl.DataFrame)
        expected_columns = ["time", "mass", "dsc_signal"]
        for col in expected_columns:
            assert col in df.columns

        assert get_column_baseline_status(result, "mass") is True
        assert get_column_baseline_status(result, "dsc_signal") is True
        assert get_column_baseline_status(result, "time") is None

    def test_integrated_read_ngb_with_metadata_and_baseline(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test integrated read_ngb with baseline and metadata return."""
        metadata, result = read_ngb(
            sample_file, baseline_file=baseline_file, return_metadata=True
        )

        assert isinstance(metadata, dict)
        assert isinstance(result, pa.Table)
        assert result.num_rows > 0

        # Should have metadata
        assert "instrument" in metadata
        assert "sample_name" in metadata

    def test_read_ngb_invalid_dynamic_axis(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test error handling for invalid dynamic axis."""
        with pytest.raises(ValueError, match="dynamic_axis must be one of"):
            read_ngb(
                sample_file, baseline_file=baseline_file, dynamic_axis="invalid_axis"
            )

    def test_baseline_subtractor_class(
        self, sample_data: Any, baseline_data: Any
    ) -> None:
        """Test BaselineSubtractor class directly."""
        subtractor = BaselineSubtractor()

        # Convert to DataFrames
        sample_df = pl.from_arrow(sample_data)
        assert isinstance(sample_df, pl.DataFrame)
        # Note: baseline_df would be used in more complex tests
        # baseline_df = pl.from_arrow(baseline_data)

        # Load metadata for temperature program
        sample_file = "tests/test_files/DF_FILED_STA_21O2_10K_220222_R1.ngb-ss3"
        metadata, _ = read_ngb(sample_file, return_metadata=True)

        # Test segment identification
        segments = subtractor.identify_segments(
            sample_df, metadata.get("temperature_program", {})
        )

        assert isinstance(segments, list)
        assert len(segments) > 0
        # Segments must partition every row, in order, without gaps
        assert segments[0].start == 0
        assert segments[-1].end == sample_df.height
        from itertools import pairwise

        for prev, nxt in pairwise(segments):
            assert prev.end == nxt.start

    def test_baseline_subtractor_interpolation(
        self, sample_data: Any, baseline_data: Any
    ) -> None:
        """Test interpolation functionality."""
        subtractor = BaselineSubtractor()

        sample_df = pl.from_arrow(sample_data)
        assert isinstance(sample_df, pl.DataFrame)
        baseline_df = pl.from_arrow(baseline_data)
        assert isinstance(baseline_df, pl.DataFrame)

        # Test interpolation on a small segment
        sample_segment = sample_df.head(100)
        baseline_segment = baseline_df.head(100)

        interpolated = subtractor.interpolate_baseline(
            sample_segment, baseline_segment, "time"
        )

        assert isinstance(interpolated, pl.DataFrame)
        assert interpolated.height == sample_segment.height

    def test_data_preservation(self, sample_file: Any, baseline_file: Any) -> None:
        """Test that baseline subtraction succeeds and produces reasonable output."""
        # Load subtracted data
        subtracted = _subtract(sample_file, baseline_file)

        # Basic checks - subtracted data should exist and have reasonable structure
        assert len(subtracted) > 0

        # Check that key columns exist
        assert "time" in subtracted.columns

        # Verify subtraction worked
        assert len(subtracted) > 10, "Should have reasonable number of data points"

    def test_file_not_found_error(self) -> None:
        """Test error handling for missing files."""
        with pytest.raises(FileNotFoundError):
            read_ngb("nonexistent.ngb-ss3", baseline_file="baseline.ngb-bs3")

        with pytest.raises(FileNotFoundError):
            read_ngb(
                "tests/test_files/DF_FILED_STA_21O2_10K_220222_R1.ngb-ss3",
                baseline_file="nonexistent.ngb-bs3",
            )

    def test_no_temperature_program(self, sample_file: Any, baseline_file: Any) -> None:
        """Test handling when no temperature program is available."""
        # This should still work, treating everything as dynamic
        result = _subtract(sample_file, baseline_file)
        assert result.height > 0

    def test_temperature_program_validation_success(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test that compatible temperature programs pass validation."""
        result = _subtract(sample_file, baseline_file)
        assert result.height > 0

    def test_temperature_program_validation_failure(
        self, incompatible_sample_file: Any, incompatible_baseline_file: Any
    ) -> None:
        """Test that incompatible temperature programs fail validation."""
        with pytest.raises(ValueError, match="Temperature program mismatch"):
            _subtract(incompatible_sample_file, incompatible_baseline_file)

    def test_integrated_api_validation_failure(
        self, incompatible_sample_file: Any, incompatible_baseline_file: Any
    ) -> None:
        """Test that incompatible temperature programs fail in integrated API."""
        with pytest.raises(ValueError, match="Temperature program mismatch"):
            read_ngb(incompatible_sample_file, baseline_file=incompatible_baseline_file)

    def test_baseline_subtractor_validation_direct(self) -> None:
        """Test BaselineSubtractor validation directly."""
        subtractor = BaselineSubtractor()

        # Load metadata from incompatible files
        sample_metadata, _ = read_ngb(
            "tests/test_files/DF_FILED_STA_21O2_10K_220222_R1.ngb-ss3",
            return_metadata=True,
        )
        baseline_metadata, _ = read_ngb(
            "tests/test_files/Douglas_Fir_STA_Baseline_10K_250813_R15.ngb-bs3",
            return_metadata=True,
        )

        # Should raise validation error
        with pytest.raises(ValueError, match="Temperature program mismatch"):
            subtractor.validate_temperature_programs(sample_metadata, baseline_metadata)

    def test_baseline_subtractor_validation_success(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        """Test BaselineSubtractor validation with compatible files."""
        subtractor = BaselineSubtractor()

        # Load metadata from compatible files
        sample_metadata, _ = read_ngb(sample_file, return_metadata=True)
        baseline_metadata, _ = read_ngb(baseline_file, return_metadata=True)

        # Should not raise any error
        try:
            subtractor.validate_temperature_programs(sample_metadata, baseline_metadata)
        except ValueError:
            pytest.fail("Validation should have passed for compatible files")

    @staticmethod
    def _program(start: float, ramp_time: float, target: float = 825.0) -> dict:
        def stage(kind: int, temperature: float, rate: float, time: float) -> dict:
            return {
                "stage_type": kind,
                "temperature": temperature,
                "heating_rate": rate,
                "time": time,
            }

        stages = [
            stage(0, start, 0.0, 0.0),
            stage(1, start, 0.0, 1800.0),
            stage(1, target, 10.0, ramp_time),
            stage(1, target, 0.0, 1800.0),
            stage(2, 835.0, 0.0, 0.0),
        ]
        return {"temperature_program": {f"stage_{i}": s for i, s in enumerate(stages)}}

    @pytest.mark.parametrize(
        ("start", "ramp_time", "target", "problem"),
        [
            (28.0, 4782.0, 825.0, None),
            (21.0, 4824.0, 825.0, None),  # exactly 5 °C is still accepted
            (31.5, 4761.0, 825.0, "more than 5 °C apart"),
            (28.0, 4700.0, 825.0, "the duration of"),  # not explained by the start
            (26.0, 4782.0, 825.0, "the duration of"),  # same start, other ramp
            (28.0, 4776.0, 824.0, "the target temperature of"),
        ],
    )
    def test_starting_temperature_may_differ_slightly(
        self, caplog: Any, start: float, ramp_time: float, target: float, problem: Any
    ) -> None:
        sample = self._program(start, ramp_time, target)
        baseline = self._program(26.0, 4794.0)
        validate = BaselineSubtractor().validate_temperature_programs
        if problem:
            with pytest.raises(ValueError, match=problem):
                validate(sample, baseline)
            return
        with caplog.at_level("WARNING", logger="pyngb.baseline"):
            validate(sample, baseline)
        assert len(caplog.messages) == 1
        assert f"{start:g} °C (sample) and 26 °C (baseline)" in caplog.messages[0]

    def test_warmer_start_lengthens_a_cooling_ramp(self) -> None:
        validate = BaselineSubtractor().validate_temperature_programs
        baseline = self._program(26.0, 276.0, target=-20.0)
        validate(self._program(28.0, 288.0, target=-20.0), baseline)
        with pytest.raises(ValueError, match="the duration of"):
            validate(self._program(28.0, 264.0, target=-20.0), baseline)

    def test_same_start_is_silent(self, caplog: Any) -> None:
        program = self._program(26.0, 4794.0)
        with caplog.at_level("WARNING", logger="pyngb.baseline"):
            BaselineSubtractor().validate_temperature_programs(program, program)
        assert not caplog.messages

    def test_real_run_with_a_baseline_started_two_degrees_cooler(self) -> None:
        folder = "tests/test_files/"
        sample = folder + "Red_Oak_STA_10K_250731_R7.ngb-ss3"
        baseline = folder + "Douglas_Fir_STA_Baseline_10K_250730_R13.ngb-bs3"
        corrected = read_ngb(sample, baseline_file=baseline)
        assert corrected.num_rows == read_ngb(sample).num_rows
        # The buoyancy drift is removed: about 8 % of this 4 mg sample.
        drift = read_ngb(sample)["mass"].to_numpy() - corrected["mass"].to_numpy()
        assert 0.2 < drift[-1] < 0.4

    def test_row_preservation_boundary_and_tail(self) -> None:
        """No row may vanish: neither the sample recorded exactly at the
        program's end nor rows after it."""
        df = pl.DataFrame(
            {
                "time": [0.0, 30.0, 60.0, 90.0, 120.0, 150.0],
                "sample_temperature": [25.0, 30.0, 35.0, 40.0, 45.0, 50.0],
                "mass": [10.0] * 6,
                "dsc_signal": [1.0] * 6,
            }
        )
        metadata = {
            "temperature_program": {
                "stage_0": {"temperature": 30.0, "heating_rate": 10.0, "time": 120.0}
            }
        }

        result = BaselineSubtractor().process_baseline_subtraction(
            df, df, metadata, metadata, "time"
        )

        assert result.height == df.height
        assert result["time"].to_list() == df["time"].to_list()
        # Self-subtraction must be exactly zero everywhere, tail included
        assert result["mass"].to_list() == [0.0] * 6
        assert result["dsc_signal"].to_list() == [0.0] * 6

    @staticmethod
    def _heat_cool_pair() -> tuple[pl.DataFrame, pl.DataFrame, dict]:
        """Sample/baseline pair whose program heats then cools, with the
        baseline DSC a known function of temperature and sample = baseline + 7."""
        import numpy as np

        t = np.arange(0, 200.0)
        temp = np.where(t < 100, 25 + 5 * t, 25 + 5 * 99 - 5 * (t - 99))
        base_dsc = 0.01 * temp

        def frame(dsc: Any) -> pl.DataFrame:
            return pl.DataFrame(
                {
                    "time": t,
                    "sample_temperature": temp,
                    "mass": np.zeros_like(t),
                    "dsc_signal": dsc,
                }
            )

        metadata = {
            "temperature_program": {
                "stage_heat": {
                    "temperature": 520.0,
                    "heating_rate": 300.0,
                    "time": 100.0,
                },
                "stage_cool": {
                    "temperature": 25.0,
                    "heating_rate": -300.0,
                    "time": 100.0,
                },
            }
        }
        return frame(base_dsc + 7.0), frame(base_dsc), metadata

    def test_heat_cool_program_on_temperature_axis(self) -> None:
        """Each dynamic segment must interpolate against the baseline rows of
        the same program stage; interpolating a temperature axis against the
        whole heat-then-cool run returns nonsense."""
        sample, baseline, metadata = self._heat_cool_pair()

        result = BaselineSubtractor().process_baseline_subtraction(
            sample, baseline, metadata, metadata, "sample_temperature"
        )

        assert result.height == sample.height
        residual = (result["dsc_signal"] - 7.0).abs().max()
        assert residual == pytest.approx(0.0, abs=1e-9)

    def test_no_program_nonmonotonic_axis_falls_back_to_time(self, caplog: Any) -> None:
        """Without a temperature program the whole run is one segment; a
        non-monotonic temperature axis must fall back to time, loudly."""
        import logging

        sample, baseline, _ = self._heat_cool_pair()

        with caplog.at_level(logging.WARNING, logger="pyngb.baseline"):
            result = BaselineSubtractor().process_baseline_subtraction(
                sample, baseline, {}, {}, "sample_temperature"
            )

        assert any("not monotonic" in message for message in caplog.messages)
        residual = (result["dsc_signal"] - 7.0).abs().max()
        assert residual == pytest.approx(0.0, abs=1e-9)

    def test_isothermal_hold_does_not_contaminate_dynamic_segment(self) -> None:
        """Baseline rows from an isothermal hold share temperatures with the
        start of the ramp; the dynamic segment must not see them."""
        import numpy as np

        hold_t = np.arange(0, 50.0)
        ramp_t = np.arange(50, 150.0)
        t = np.concatenate([hold_t, ramp_t])
        temp = np.concatenate([np.full(50, 25.0), 25.0 + 2.0 * (ramp_t - 50.0)])
        # DSC during the hold is wildly different from the ramp value at 25 C
        base_dsc = np.concatenate([np.full(50, 100.0), 0.01 * temp[50:]])

        def frame(dsc: Any) -> pl.DataFrame:
            return pl.DataFrame(
                {
                    "time": t,
                    "sample_temperature": temp,
                    "mass": np.zeros_like(t),
                    "dsc_signal": dsc,
                }
            )

        metadata = {
            "temperature_program": {
                "stage_hold": {"temperature": 25.0, "heating_rate": 0.0, "time": 50.0},
                "stage_ramp": {
                    "temperature": 223.0,
                    "heating_rate": 120.0,
                    "time": 100.0,
                },
            }
        }

        result = BaselineSubtractor().process_baseline_subtraction(
            frame(base_dsc + 7.0),
            frame(base_dsc),
            metadata,
            metadata,
            "sample_temperature",
        )

        residual = (result["dsc_signal"] - 7.0).abs().max()
        assert residual == pytest.approx(0.0, abs=1e-9)

    def test_real_pair_preserves_row_count(
        self, sample_file: Any, baseline_file: Any
    ) -> None:
        result = _subtract(sample_file, baseline_file, axis="sample_temperature")
        sample_df = pl.from_arrow(read_ngb(sample_file))
        assert result.height == sample_df.height

    def test_process_baseline_subtraction_preserves_segment_order(self) -> None:
        """Alternating stage types should not reorder the output rows."""
        df = pl.DataFrame(
            {
                "time": [0.0, 60.0, 120.0, 180.0, 240.0, 300.0],
                "mass": [10.0, 10.0, 9.0, 8.0, 8.0, 8.0],
                "dsc_signal": [1.0, 1.0, 1.0, 1.0, 1.0, 1.0],
            }
        )
        metadata = {
            "temperature_program": {
                "stage_0": {"time": 120.0, "heating_rate": 0.0, "temperature": 25.0},
                "stage_1": {"time": 120.0, "heating_rate": 10.0, "temperature": 45.0},
                "stage_2": {"time": 120.0, "heating_rate": 0.0, "temperature": 45.0},
            }
        }

        result = BaselineSubtractor().process_baseline_subtraction(
            df, df, metadata, metadata, "time"
        )

        assert result["time"].to_list() == df["time"].to_list()
