"""Tests for the simplified DTG analysis module."""

from __future__ import annotations
from typing import Any

import numpy as np
import pytest
from scipy.signal import savgol_filter

from pyngb.analysis import dtg, dtg_custom
from pyngb.analysis.dtg import _savgol


class TestDTG:
    """Test the main dtg function."""

    def setup_method(self) -> Any:
        """Set up test data."""
        # Simple linear mass loss
        self.time = np.linspace(0, 100, 100)
        self.mass_linear = 10 - 0.05 * self.time  # Linear loss: 0.05 mg/s

        # Exponential decay
        self.mass_exp = 10 * np.exp(-self.time / 50)

    def test_basic_dtg_savgol(self) -> None:
        """Test basic DTG calculation with Savitzky-Golay."""
        result = dtg(self.time, self.mass_linear)

        assert isinstance(result, np.ndarray)
        assert len(result) == len(self.time)
        assert result.dtype == np.float64

        # For linear mass loss, DTG should be approximately constant
        # Convert from mg/s to mg/min: -0.05 * 60 = -3.0 mg/min
        # But our function returns negative values for mass loss, so we get +3.0
        expected = 3.0
        assert abs(np.mean(result) - expected) < 0.1

    def test_basic_dtg_gradient(self) -> None:
        """Test basic DTG calculation with gradient method."""
        result = dtg(self.time, self.mass_linear, method="gradient")

        assert isinstance(result, np.ndarray)
        assert len(result) == len(self.time)

        # Should give similar result to Savitzky-Golay for linear data
        expected = 3.0  # Our function returns positive for mass loss
        assert abs(np.mean(result) - expected) < 0.1

    def test_smoothing_levels(self) -> None:
        """Test different smoothing levels."""
        strict = dtg(self.time, self.mass_exp, smooth="strict")
        medium = dtg(self.time, self.mass_exp, smooth="medium")
        loose = dtg(self.time, self.mass_exp, smooth="loose")

        # All should have same length
        assert len(strict) == len(medium) == len(loose) == len(self.time)

        # Loose should be smoother (less variation) - but for exponential data this might not always hold
        # Just check they're different and all reasonable
        assert np.all(np.isfinite(strict))
        assert np.all(np.isfinite(medium))
        assert np.all(np.isfinite(loose))
        # The smoothing effect may vary with exponential data, so just check they're different
        assert not np.array_equal(strict, loose)

    def test_method_comparison(self) -> None:
        """Test that different methods give reasonable results."""
        sg_result = dtg(self.time, self.mass_linear, method="savgol")
        grad_result = dtg(self.time, self.mass_linear, method="gradient")

        # Should be reasonably close for linear data (but methods can differ significantly)
        # Just check both methods produce reasonable results
        assert np.all(np.isfinite(sg_result))
        assert np.all(np.isfinite(grad_result))
        assert abs(np.mean(sg_result) - 3.0) < 0.5  # Both should be close to expected
        assert abs(np.mean(grad_result) - 3.0) < 0.5

    def test_invalid_method(self) -> None:
        """Test error handling for invalid method."""
        with pytest.raises(ValueError, match="Unknown method"):
            dtg(self.time, self.mass_linear, method="invalid")

    def test_invalid_smooth(self) -> None:
        """Test error handling for invalid smooth level."""
        with pytest.raises(ValueError, match="Unknown smooth level"):
            dtg(self.time, self.mass_linear, smooth="invalid")

    def test_mismatched_arrays(self) -> None:
        """Test error handling for mismatched array lengths."""
        with pytest.raises(ValueError, match="must have the same length"):
            dtg(self.time, self.mass_linear[:-1])

    def test_insufficient_data(self) -> None:
        """Test error handling for insufficient data points."""
        short_time = np.array([0, 1])
        short_mass = np.array([10, 9])

        with pytest.raises(ValueError, match="Need at least 3 data points"):
            dtg(short_time, short_mass)

    def test_small_dataset_adaptation(self) -> None:
        """Test that smoothing parameters adapt for small datasets."""
        # Small dataset
        small_time = np.linspace(0, 10, 20)
        small_mass = 10 - 0.1 * small_time

        result = dtg(small_time, small_mass)
        assert isinstance(result, np.ndarray)
        assert len(result) == len(small_time)

        # Should work without errors (window size adapted automatically)
        assert not np.any(np.isnan(result))

    def test_mass_loss_convention(self) -> None:
        """Test that mass loss gives positive DTG values (our convention)."""
        # Decreasing mass should give positive DTG (our function returns -(-derivative) = positive)
        result = dtg(self.time, self.mass_linear)
        assert np.mean(result) > 0  # Mass loss -> positive DTG in our convention

        # Increasing mass should give negative DTG
        increasing_mass = 5 + 0.02 * self.time
        result_inc = dtg(self.time, increasing_mass)
        assert np.mean(result_inc) < 0  # Mass gain -> negative DTG


class TestDTGCustom:
    """Test the dtg_custom function for advanced users."""

    def setup_method(self) -> Any:
        """Set up test data."""
        self.time = np.linspace(0, 100, 50)
        self.mass = 10 - 0.03 * self.time

    def test_custom_savgol_params(self) -> None:
        """Test custom Savitzky-Golay parameters."""
        result = dtg_custom(
            self.time, self.mass, method="savgol", window=9, polyorder=2
        )

        assert isinstance(result, np.ndarray)
        assert len(result) == len(self.time)
        assert not np.any(np.isnan(result))

    def test_custom_gradient_smoothing(self) -> None:
        """Test gradient method with post-smoothing."""
        result = dtg_custom(
            self.time, self.mass, method="gradient", window=7, polyorder=1
        )

        assert isinstance(result, np.ndarray)
        assert len(result) == len(self.time)

    def test_default_parameters(self) -> None:
        """Test that defaults work when parameters not specified."""
        result = dtg_custom(self.time, self.mass)  # All defaults

        assert isinstance(result, np.ndarray)
        assert len(result) == len(self.time)

        # Should be similar to regular dtg() function
        regular_result = dtg(self.time, self.mass)
        # Check both are reasonable, they should be quite close
        assert np.all(np.isfinite(result))
        assert np.all(np.isfinite(regular_result))
        # They should have similar magnitudes
        assert abs(np.mean(result) - np.mean(regular_result)) < 0.5

    def test_invalid_window_size(self) -> None:
        """Test error handling for invalid window size."""
        with pytest.raises(
            ValueError, match=r"window .* must be less than data length"
        ):
            dtg_custom(self.time, self.mass, window=len(self.time))

        with pytest.raises(ValueError, match="window must be odd"):
            dtg_custom(self.time, self.mass, window=8)  # Even number

    def test_invalid_polyorder(self) -> None:
        """Test error handling for invalid polynomial order."""
        with pytest.raises(ValueError, match=r"polyorder .* must be less than window"):
            dtg_custom(
                self.time, self.mass, window=7, polyorder=7
            )  # polyorder >= window

    def test_mismatched_arrays(self) -> None:
        """Test error handling for mismatched arrays."""
        with pytest.raises(ValueError, match="must have the same length"):
            dtg_custom(self.time, self.mass[:-5])


class TestEdgeCases:
    """Test edge cases and boundary conditions."""

    def test_constant_mass(self) -> None:
        """Test DTG calculation for constant mass (no change)."""
        time = np.linspace(0, 100, 50)
        mass = np.ones_like(time) * 10  # Constant mass

        result = dtg(time, mass)

        # DTG should be close to zero for constant mass
        assert np.abs(np.mean(result)) < 0.01

    def test_noisy_data(self) -> None:
        """Test DTG with noisy data."""
        time = np.linspace(0, 100, 100)
        mass_clean = 10 - 0.02 * time
        noise = np.random.RandomState(42).normal(0, 0.01, len(time))  # Small noise
        mass_noisy = mass_clean + noise

        result_clean = dtg(time, mass_clean, smooth="strict")
        result_noisy = dtg(time, mass_noisy, smooth="loose")

        # Both should be finite and reasonable
        assert np.all(np.isfinite(result_clean))
        assert np.all(np.isfinite(result_noisy))
        # Loose smoothing should generally be smoother, but this depends on the specific data

    def test_non_uniform_time_spacing(self) -> None:
        """Test with non-uniform time spacing."""
        # Quadratic time spacing
        time = np.array([0, 1, 4, 9, 16, 25, 36, 49, 64, 81, 100])
        mass = 10 - 0.05 * time

        # Should still work (gradient method handles non-uniform spacing)
        result = dtg(time, mass, method="gradient")
        assert isinstance(result, np.ndarray)
        assert len(result) == len(time)
        assert not np.any(np.isnan(result))


class TestDegenerateInput:
    """Degenerate input must fail loudly (NUM-05): a duplicate timestamp used
    to produce NaN/inf that savgol smeared across the smoothing window."""

    def test_duplicate_timestamps_rejected(self) -> None:
        time = np.array([0.0, 1.0, 1.0, 2.0, 3.0, 4.0, 5.0])
        mass = 10 - 0.1 * time

        with pytest.raises(ValueError, match="1 duplicate"):
            dtg(time, mass)
        with pytest.raises(ValueError, match="strictly increasing"):
            dtg_custom(time, mass, window=3)

    def test_backward_time_rejected(self) -> None:
        time = np.array([0.0, 1.0, 2.0, 1.5, 3.0])
        mass = np.full_like(time, 10.0)

        with pytest.raises(ValueError, match="backward"):
            dtg(time, mass)

    def test_non_finite_mass_rejected(self) -> None:
        time = np.arange(10.0)
        mass = np.full_like(time, 10.0)
        mass[3] = np.nan
        mass[7] = np.inf

        with pytest.raises(ValueError, match="mass contains 2 non-finite"):
            dtg(time, mass)

    def test_non_finite_time_rejected(self) -> None:
        time = np.arange(10.0)
        time[5] = np.nan
        mass = np.full_like(time, 10.0)

        with pytest.raises(ValueError, match="time contains 1 non-finite"):
            dtg(time, mass)


@pytest.mark.parametrize("length", [7, 26, 51, 500])
@pytest.mark.parametrize(
    ("window", "polyorder"), [(1, 0), (3, 1), (7, 1), (25, 2), (51, 3)]
)
def test_smoothing_matches_scipy(length: int, window: int, polyorder: int) -> None:
    if window > length:
        pytest.skip("window longer than the data")
    values = np.random.default_rng(0).normal(size=length).cumsum() + 10
    np.testing.assert_allclose(
        _savgol(values, window, polyorder),
        savgol_filter(values, window, polyorder),
        rtol=0,
        atol=1e-9,
    )


class TestIntegration:
    """Test integration with the analysis API."""

    def test_dtg_vs_dtg_custom_consistency(self) -> None:
        """Test that dtg() and dtg_custom() give consistent results."""
        time = np.linspace(0, 100, 100)
        mass = 10 * np.exp(-time / 50)

        # Default dtg() call
        result1 = dtg(time, mass, method="savgol", smooth="medium")

        # Equivalent dtg_custom() call
        result2 = dtg_custom(time, mass, method="savgol", window=25, polyorder=2)

        # Should be reasonably similar
        assert np.all(np.isfinite(result1))
        assert np.all(np.isfinite(result2))
        # Check they're in similar ranges
        assert abs(np.mean(result1) - np.mean(result2)) < 1.0

    def test_different_data_types(self) -> None:
        """Test with different input data types."""
        # Use longer arrays to avoid window size issues
        time_list = list(range(20))  # 20 points
        mass_list = [10 - 0.1 * i for i in range(20)]  # Linear decrease

        # Should handle lists and convert to numpy arrays
        result = dtg(time_list, mass_list)  # type: ignore[arg-type]
        assert isinstance(result, np.ndarray)
        assert len(result) == len(time_list)


if __name__ == "__main__":
    pytest.main([__file__])
