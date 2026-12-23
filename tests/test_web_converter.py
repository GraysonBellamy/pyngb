"""The Python half of the in-browser converter (docs/converter/ngb_web.py)."""

import importlib.util
import inspect
import io
import json
import zipfile
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from pyngb import add_dtg, apply_dsc_calibration, normalize_to_initial_length, read_ngb

# The browser always loads the polars that Pyodide ships, so the converter may
# use features newer than the oldest polars the package itself supports.
if "decimal_comma" not in inspect.signature(pl.DataFrame.write_csv).parameters:
    pytest.skip("polars is too old for the converter", allow_module_level=True)

ROOT = Path(__file__).parent.parent
FILES = ROOT / "tests" / "test_files"
STA = FILES / "Red_Oak_STA_10K_250731_R7.ngb-ss3"
STA_SAMPLE = FILES / "Douglas_Fir_STA_10K_250730_R13.ngb-ss3"
STA_BASELINE = FILES / "Douglas_Fir_STA_Baseline_10K_250730_R13.ngb-bs3"
DS3 = FILES / "01_Messung_Probe_G_300_Grad_Ar.ngb-ds3"
DSC = FILES / "DSC204_PA6_MB_2013.ngb-sd7"
DLA = FILES / "RO_Para_N2_10K_260910_R1.ngb-dla"


@pytest.fixture
def web():
    path = ROOT / "docs" / "converter" / "ngb_web.py"
    spec = importlib.util.spec_from_file_location("ngb_web", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def frame(web, key="0"):
    return pl.read_parquet(io.BytesIO(web.export(key, "parquet")))


@pytest.mark.parametrize("path", sorted(FILES.glob("*.ngb-*")), ids=lambda p: p.name)
def test_every_fixture_loads(web, path):
    info = json.loads(web.load(str(path), "0"))
    # This one was measured without a DSC calibration loaded.
    uncalibrated = path.name.startswith("02_Messung")
    assert len(info["warnings"]) == uncalibrated
    assert ("dsc [mW/mg]" in info["columns"]) == (
        path.suffix in (".ngb-ss3", ".ngb-ds3", ".ngb-sd7") and not uncalibrated
    )
    points = info["preview"]["points"]
    assert len({len(v) for v in points.values()}) == 1
    assert list(points) == info["columns"] == frame(web).columns
    assert info["preview"]["count"] == sum(s["rows"] for s in info["segments"])


def test_recorded_channels_are_unchanged(web):
    web.load(str(STA), "0")
    raw = pl.from_arrow(read_ngb(STA))
    converted = frame(web)
    for index, column in enumerate(raw.columns):
        assert converted.columns[index].split(" [")[0] == column
        np.testing.assert_array_equal(converted[:, index], raw[column])


def test_dsc_only_files_get_specific_heat_flow(web):
    info = json.loads(web.load(str(DSC), "0"))
    table = read_ngb(DSC)
    mass = json.loads(table.schema.metadata[b"file_metadata"])["sample_mass"]
    np.testing.assert_array_equal(
        frame(web)["dsc [mW/mg]"],
        apply_dsc_calibration(table)["dsc_signal"].to_numpy() / mass,
    )
    assert info["hint"] is None  # it was measured without a correction


def test_mass_percent_uses_the_stored_sample_mass(web):
    web.load(str(STA), "0")
    data = frame(web)
    assert data["mass_percent [%]"][0] == pytest.approx(100.0)
    expected = 100 * (1 + data["mass [mg]"][-1] / 4.044)
    assert data["mass_percent [%]"][-1] == pytest.approx(expected)


@pytest.mark.parametrize(
    ("choice", "run"),
    [("auto", "corrected"), ("sample", "sample"), ("correction", "correction")],
)
def test_run_choice_on_sample_plus_correction(web, choice, run):
    web.load(str(DS3), "0", choice)
    expected = read_ngb(DS3, run=run)["mass"].to_numpy()
    np.testing.assert_array_equal(frame(web)["mass [mg]"], expected)


def test_correction_run_gets_no_per_sample_columns(web):
    web.load(str(DS3), "0", "correction")
    recorded = read_ngb(DS3, run="correction").num_columns
    assert len(frame(web).columns) == recorded + 1  # the segment number


def test_dilatometer_relative_length(web):
    web.load(str(DLA), "0")
    expected = normalize_to_initial_length(read_ngb(DLA, run="corrected"))
    np.testing.assert_allclose(
        frame(web)["dL/L0 [%]"], 100 * expected["length_change"].to_numpy()
    )


def test_separate_correction_file(web):
    web.load(str(STA_SAMPLE), "0", "auto", str(STA_BASELINE))
    expected = read_ngb(STA_SAMPLE, baseline_file=STA_BASELINE)["mass"].to_numpy()
    np.testing.assert_array_equal(frame(web)["mass [mg]"], expected)


def test_uncorrected_run_names_its_correction_file(web):
    info = json.loads(web.load(str(STA_SAMPLE), "0"))
    assert STA_BASELINE.name in info["hint"]
    corrected = json.loads(web.load(str(STA_SAMPLE), "0", "auto", str(STA_BASELINE)))
    assert corrected["hint"] is None
    assert json.loads(web.load(str(DS3), "0"))["hint"] is None


def test_a_correction_run_is_not_subtracted_from_itself(web):
    info = json.loads(web.load(str(STA_BASELINE), "0", "auto", str(STA_BASELINE)))
    assert info["summary"]["Data"] == "as measured"
    assert info["state"] == "correction run"
    assert len(info["warnings"]) == 1
    recorded = read_ngb(STA_BASELINE)["mass"].to_numpy()
    np.testing.assert_array_equal(frame(web)["mass [mg]"], recorded)


def test_state_tells_corrected_files_from_others(web):
    def state(*args):
        return json.loads(web.load(str(args[0]), "0", *args[1:]))["state"]

    assert state(STA_SAMPLE) == "not corrected"
    assert state(STA_SAMPLE, "auto", str(STA_BASELINE)) == "corrected"
    assert state(DS3) == "corrected"
    assert state(DS3, "sample") == "not corrected"
    assert state(DS3, "correction") == "correction run"


def test_a_sample_is_paired_with_its_own_correction_file(web):
    # File systems and people change the case of names, so it doesn't matter.
    opened = {STA_BASELINE.name.upper(): str(STA_BASELINE), DSC.name: str(DSC)}
    info = json.loads(web.load(str(STA_SAMPLE), "0", opened=opened))
    assert info["paired"] == str(STA_BASELINE)
    assert info["state"] == "corrected"
    assert info["hint"] is None
    assert STA_BASELINE.name in info["summary"]["Data"]
    expected = read_ngb(STA_SAMPLE, baseline_file=STA_BASELINE)["mass"].to_numpy()
    np.testing.assert_array_equal(frame(web)["mass [mg]"], expected)

    # Another sample was measured with a file that isn't open.
    other = json.loads(web.load(str(STA), "1", opened=opened))
    assert other["paired"] is None
    assert other["state"] == "not corrected"
    # The baseline names an older baseline, but stays as measured.
    older = {"Douglas_Fir_STA_Baseline_10K_250729_R12.ngb-bs3": str(STA_BASELINE)}
    blank = json.loads(web.load(str(STA_BASELINE), "2", opened=older))
    assert (blank["paired"], blank["state"]) == (None, "correction run")


def test_a_chosen_correction_file_wins_over_pairing(web, tmp_path):
    chosen = tmp_path / "renamed.ngb-bs3"
    chosen.write_bytes(STA_BASELINE.read_bytes())
    opened = {STA_BASELINE.name: str(STA_BASELINE)}
    info = json.loads(
        web.load(str(STA_SAMPLE), "0", baseline=str(chosen), opened=opened)
    )
    assert info["summary"]["Data"].startswith("corrected with renamed.ngb-bs3")
    assert info["paired"] is None


def test_an_unusable_or_unused_partner_is_not_paired(web):
    wrong = {STA_BASELINE.name: str(DSC)}
    info = json.loads(web.load(str(STA_SAMPLE), "0", opened=wrong))
    assert (info["paired"], info["state"]) == (None, "not corrected")
    assert DSC.name in info["warnings"][0]
    opened = {STA_BASELINE.name: str(STA_BASELINE)}
    raw = json.loads(web.load(str(STA_SAMPLE), "0", "sample", opened=opened))
    assert (raw["paired"], raw["state"]) == (None, "not corrected")


def test_correction_file_is_not_applied_twice(web):
    info = json.loads(web.load(str(DS3), "0", "auto", str(STA_BASELINE)))
    assert any("its own correction" in w for w in info["warnings"])


def test_segments_are_described(web):
    info = json.loads(web.load(str(DSC), "0"))
    assert [s["label"] for s in info["segments"]] == [
        "Cooling 20 → 0 °C, 10 K/min",
        "Isothermal 0 °C, 2 min",
        "Heating 0 → 290 °C, 10 K/min",
        "Isothermal 290 °C, 1 min",
        "Cooling 290 → 0 °C, 10 K/min",
        "Isothermal 0 °C, 2 min",
        "Heating 0 → 290 °C, 10 K/min",
    ]
    assert [s["kind"] for s in info["segments"]][2:5] == [
        "heating",
        "isothermal",
        "cooling",
    ]


def test_chosen_segments_are_the_same_rows_as_in_the_whole_run(web):
    web.load(str(DSC), "0")
    whole = frame(web)
    part = pl.read_parquet(io.BytesIO(web.export("0", "parquet", False, [7, 3])))
    assert part.equals(whole.filter(pl.col("segment").is_in([3, 7])))
    text = pl.read_csv(io.BytesIO(web.export("0", "csv", False, [3])))
    assert text["segment"].unique().to_list() == [3]


def test_preview_of_chosen_segments(web):
    info = json.loads(web.load(str(DSC), "0"))
    part = json.loads(web.preview("0", [3, 7]))
    assert part["count"] == sum(info["segments"][i]["rows"] for i in (2, 6))
    drawn = part["points"]["segment"]
    assert set(drawn) == {3, 7}
    # Fewer rows share the same number of points, so the detail goes up.
    assert drawn.count(3) > info["preview"]["points"]["segment"].count(3)
    # A one-minute hold beside three long ramps still gets a usable line.
    assert info["preview"]["points"]["segment"].count(4) >= 50
    assert json.loads(web.preview("0", []))["count"] == 0


def test_exports_say_what_they_hold(web):
    web.load(str(DS3), "0")
    metadata = json.loads(web.export("0", "json", False, [2]))
    assert metadata["exported_segments"] == {"2": "Isothermal 105 °C, 10 min"}
    assert "aligned on time" in metadata["exported_data"]
    assert metadata["sample_name"]


def test_zip_uses_each_files_own_segments(web):
    web.load(str(DSC), "0")
    web.load(str(STA), "1")
    names = {"0": "a", "1": "b"}
    archive = zipfile.ZipFile(io.BytesIO(web.export_all(names, False, {"0": [2]})))
    a = pl.read_csv(io.BytesIO(archive.read("a.csv")))
    b = pl.read_csv(io.BytesIO(archive.read("b.csv")))
    assert a["segment"].unique().to_list() == [2]
    assert b["segment"].unique().sort().to_list() == [1, 2, 3]
    about = json.loads(archive.read("a.json"))
    assert list(about["exported_segments"]) == ["2"]
    assert about["exported_data"] == "as measured"


@pytest.mark.parametrize("axis", ["time", "sample_temperature", "furnace_temperature"])
def test_subtraction_axis(web, axis):
    info = json.loads(web.load(str(DS3), "0", "auto", None, axis))
    expected = read_ngb(DS3, run="corrected", dynamic_axis=axis)["mass"].to_numpy()
    np.testing.assert_array_equal(frame(web)["mass [mg]"], expected)
    assert info["summary"]["Data"].endswith(f"aligned on {axis.replace('_', ' ')}")
    web.load(str(STA_SAMPLE), "0", "auto", str(STA_BASELINE), axis)
    expected = read_ngb(STA_SAMPLE, baseline_file=STA_BASELINE, dynamic_axis=axis)
    np.testing.assert_array_equal(frame(web)["mass [mg]"], expected["mass"].to_numpy())


def test_time_is_the_default_axis(web):
    for path in (DS3, DLA):
        info = json.loads(web.load(str(path), "0"))
        assert info["summary"]["Data"].endswith("aligned on time")


def test_time_in_minutes(web):
    web.load(str(STA), "0", minutes=True)
    data = frame(web)
    assert data.columns[0] == "time [min]"
    np.testing.assert_allclose(data[:, 0], read_ngb(STA)["time"].to_numpy() / 60)


def test_inverting_renames_and_negates_only_dsc(web):
    web.load(str(DSC), "0")
    recorded = frame(web)
    info = json.loads(web.load(str(DSC), "0", invert_dsc=True))
    assert info["summary"]["Data"] == "as measured, DSC sign inverted"
    inverted = frame(web)
    renamed = {
        "dsc_signal [µV]": "dsc_signal_inverted [µV]",
        "dsc [mW/mg]": "dsc_inverted [mW/mg]",
    }
    assert inverted.columns == [renamed.get(c, c) for c in recorded.columns]
    for a, b in zip(recorded.columns, inverted.columns, strict=True):
        sign = -1 if a in renamed else 1
        np.testing.assert_array_equal(
            inverted[b].to_numpy(), sign * recorded[a].to_numpy()
        )


@pytest.mark.parametrize("level", ["strict", "medium", "loose"])
def test_dtg_smoothing(web, level):
    web.load(str(STA), "0", smoothing=level)
    table = read_ngb(STA)
    mass = json.loads(table.schema.metadata[b"file_metadata"])["sample_mass"]
    expected = 100 * add_dtg(table, smooth=level)["dtg"].to_numpy() / mass
    np.testing.assert_array_equal(frame(web)["dtg [%/min]"], expected)
    assert json.loads(web.export("0", "json"))["exported_dtg_smoothing"] == level


def test_axis_fallback_is_reported_once(web, monkeypatch):
    import logging

    real = web.pyngb.read_ngb

    def noisy(*args, **kwargs):
        for _ in range(3):
            logging.getLogger("pyngb.baseline").warning("falling back to 'time'")
        return real(*args, **kwargs)

    monkeypatch.setattr(web.pyngb, "read_ngb", noisy)
    info = json.loads(web.load(str(DS3), "0"))
    assert info["warnings"].count("falling back to 'time'") == 1
    assert not logging.getLogger("pyngb.baseline").handlers[1:]


def test_a_correction_that_does_not_fit_leaves_the_file_uncorrected(web, tmp_path):
    not_ngb = tmp_path / "notes.txt"
    not_ngb.write_text("not a measurement")
    for correction, reason in (
        (STA_BASELINE, "sample has 10 stages, baseline has 5 stages"),
        (not_ngb, "it isn't an NGB file"),
    ):
        info = json.loads(web.load(str(DSC), "0", "auto", str(correction)))
        assert info["summary"]["Data"] == "as measured"
        assert len(info["warnings"]) == 1
        assert "showing uncorrected data" in info["warnings"][0]
        assert reason in info["warnings"][0]
        recorded = read_ngb(DSC)["dsc_signal"].to_numpy()
        np.testing.assert_array_equal(frame(web)["dsc_signal [µV]"], recorded)


def test_slightly_different_start_is_accepted_with_a_note(web):
    info = json.loads(web.load(str(STA), "0", "auto", str(STA_BASELINE)))
    assert info["summary"]["Data"].startswith(f"corrected with {STA_BASELINE.name}")
    assert info["warnings"] == [
        "The programmed starting temperatures differ: 28 °C (sample) and "
        "26 °C (baseline)"
    ]


def test_csv_number_formats(web):
    web.load(str(STA), "0")
    point = web.export("0", "csv")
    assert point.startswith(b"\xef\xbb\xbf")
    comma = web.export("0", "csv", True)
    a = pl.read_csv(io.BytesIO(point))
    b = pl.read_csv(io.BytesIO(comma), separator=";", decimal_comma=True)
    assert a.columns == b.columns
    np.testing.assert_allclose(a["mass_percent [%]"], b["mass_percent [%]"])


@pytest.mark.parametrize("path", [STA, DSC, DLA], ids=lambda p: p.suffix)
def test_csv_has_no_binary_noise_but_loses_nothing_recorded(web, path):
    web.load(str(path), "0")
    data = frame(web)
    exported = web.export("0", "csv")
    longest = max(
        len(value.lstrip("-0.").replace(".", "").split("e")[0])
        for row in exported.decode().splitlines()[1:]
        for value in row.split(",")
    )
    assert longest <= 9
    text = pl.read_csv(io.BytesIO(exported))
    recorded = 0
    for column in data.columns:
        exact = data[column].to_numpy()
        written = text[column].to_numpy().astype(float)
        np.testing.assert_allclose(written, exact, rtol=6e-8)
        single = exact.astype(np.float32)
        if np.array_equal(single, exact):
            recorded += 1
            np.testing.assert_array_equal(written.astype(np.float32), single)
    assert recorded >= 8


def test_zip_keeps_files_with_the_same_name(web):
    web.load(str(STA), "0")
    web.load(str(DS3), "1")
    archive = zipfile.ZipFile(
        io.BytesIO(web.export_all({"0": "run.ngb", "1": "run.ngb"}))
    )
    assert archive.namelist() == [
        "run.ngb.csv",
        "run.ngb.json",
        "run.ngb_2.csv",
        "run.ngb_2.json",
    ]


def test_excel_has_data_and_metadata(web):
    pytest.importorskip("xlsxwriter")
    openpyxl = pytest.importorskip("openpyxl")
    web.load(str(STA), "0")
    book = openpyxl.load_workbook(io.BytesIO(web.export("0", "xlsx")))
    assert book.sheetnames == ["Data", "Metadata"]
    assert book["Data"].max_row == frame(web).height + 1
    assert book["Data"]["B1"].value == "sample_temperature [°C]"
    metadata = dict(book["Metadata"].values)
    assert metadata["sample_name"] == "Red Oak"
