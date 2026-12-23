"""DSC 204 F1 files (.ngb-sd7), against the depositors' own Proteus exports.

Two generations: a 2022 ZIP archive started from a Proteus method, and a
2013 single-file container in the compact encoding (pyngb.format.compact).
Export rows are quoted from the datasets credited in test_files/README.md.
"""

import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest

from pyngb import apply_dsc_calibration, read_ngb

FIXTURE_DIR = Path(__file__).parent / "test_files"
OLD = FIXTURE_DIR / "DSC204_PA6_MB_2013.ngb-sd7"
NEW = FIXTURE_DIR / "DSC204_PLA_FW_2022.ngb-sd7"

# ExpDat_Pa6 MB-5.txt (cooling): temp/degC, time/min, DSC/(mW/mg), sensitivity
OLD_EXPORT = np.array(
    [
        (50.03447, 58.02, -0.20378, 3.25130),
        (100.03118, 53.02, -0.25436, 3.23801),
        (150.04165, 48.02, -0.31237, 3.19143),
        (200.06712, 43.02, -0.59793, 3.11418),
        (283.77883, 34.68667, -0.38720, 2.92534),
    ]
)


def metadata_of(table: pa.Table) -> dict:
    return json.loads(table.schema.metadata[b"file_metadata"])


def specific_dsc(table: pa.Table, minutes: np.ndarray) -> np.ndarray:
    """The calibrated signal in mW/mg at the given times."""
    signal = apply_dsc_calibration(table)["dsc_signal"].to_numpy()
    at = np.interp(minutes, table["time"].to_numpy() / 60, signal)
    return at / metadata_of(table)["sample_mass"]


class TestSingleFileContainer:
    def test_curves_match_the_proteus_export(self) -> None:
        table = read_ngb(OLD)
        temperature, minutes, dsc, _ = OLD_EXPORT.T
        measured = np.interp(
            minutes,
            table["time"].to_numpy() / 60,
            table["sample_temperature"].to_numpy(),
        )
        # 0.005 min of clock rounding at 10 K/min, and the export's 5 decimals.
        np.testing.assert_allclose(measured, temperature, atol=5e-3)
        np.testing.assert_allclose(specific_dsc(table, minutes), dsc, atol=1e-5)

    def test_metadata_matches_the_export_header(self) -> None:
        metadata = metadata_of(read_ngb(OLD))
        assert metadata["sample_name"] == "Pa6 MB"
        assert metadata["sample_mass"] == 11.204
        assert metadata["lab"] == "T06"
        assert metadata["project"] == "Masterarbeit"
        assert metadata["crucible_type"] == "Pan Al, pierced lid"
        assert metadata["date_performed"] == "2013-05-03T09:37:30+00:00"


class TestRunStartedFromMethod:
    """The method is a second measurement document inside stream 1."""

    def test_metadata_describes_the_run_not_the_method(self) -> None:
        metadata = metadata_of(read_ngb(NEW))
        assert metadata["sample_name"] == "PLA_FW"  # the method's is PEEK1
        assert metadata["sample_mass"] == 9.96
        assert metadata["measurement_type"] == "sample"

    def test_sensitivity_matches_the_proteus_export(self) -> None:
        constants = metadata_of(read_ngb(NEW))["calibration_constants"]
        # ExpDat_PLA_600um-1.xlsx, same instrument and calibration.
        temperature = np.array([0.3575, 20.3575, 40.3575])
        z = (temperature - constants["p0"]) / constants["p1"]
        fitted = np.polyval([constants[f"p{i}"] for i in (5, 4, 3, 2)], z)
        np.testing.assert_allclose(
            fitted * np.exp(-(z**2)), [2.82298, 2.83518, 2.84112], atol=6e-6
        )


@pytest.mark.parametrize("path", [OLD, NEW], ids=["2013", "2022"])
def test_dsc_calibrates_to_milliwatts(path: Path) -> None:
    calibrated = apply_dsc_calibration(read_ngb(path))
    assert calibrated.schema.field("dsc_signal").metadata[b"units"] == b"mW"
    assert np.isfinite(calibrated["dsc_signal"].to_numpy()).all()


@pytest.mark.parametrize("name", ["run.ngb-sd7", "run.ngb-st9"])
def test_cli_knows_the_extension(
    name: str, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from pyngb.api.cli import validate_input_file

    path = tmp_path / name
    path.write_bytes(b"data")
    with caplog.at_level("WARNING"):
        validate_input_file(path)
    assert "may not be a standard NGB format" not in caplog.text
