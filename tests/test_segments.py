"""Program segments: the row ranges each temperature-program stage recorded."""

from itertools import pairwise
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from pyngb import BaselineSubtractor, get_segments, load_document, read_ngb
from pyngb.baseline import recorded_segments
from pyngb.format import segment_rows
from pyngb.format.channels import _split_runs
from pyngb.format.maps import CHANNEL_HEADER_TYPE, SEGMENT_VALUES_TYPE

FILES = Path(__file__).parent / "test_files"
ALL = sorted(FILES.glob("*.ngb-*"))
DSC_2013 = FILES / "DSC204_PA6_MB_2013.ngb-sd7"
DS3 = FILES / "01_Messung_Probe_G_300_Grad_Ar.ngb-ds3"


def program(table):
    import json

    return json.loads(table.schema.metadata[b"file_metadata"])["temperature_program"]


@pytest.mark.parametrize("path", ALL, ids=lambda p: p.name)
def test_segments_follow_the_program(path):
    table = read_ngb(path)
    segments = get_segments(table)
    assert segments[0].start == 0
    assert segments[-1].end == table.num_rows
    assert all(a.end == b.start for a, b in pairwise(segments))

    stages = program(table)
    time = table["time"].to_numpy()
    for segment in segments:
        stage = stages[segment.stage]
        assert stage["stage_type"] == 1
        assert (segment.kind == "isothermal") == (stage["heating_rate"] == 0)
        recorded = time[segment.end - 1] - time[segment.start]
        assert recorded == pytest.approx(stage["time"], rel=0.01)


@pytest.mark.parametrize("path", ALL, ids=lambda p: p.name)
def test_every_channel_splits_at_the_same_rows(path):
    """segment_rows reads one channel and speaks for all of them."""
    doc = load_document(path)
    for stream in (2, 3):
        if stream not in doc.streams:
            continue
        for number, tables in enumerate(_split_runs(doc.tables_of(stream))):
            channels = []
            for table in tables:
                if table.type_ref == CHANNEL_HEADER_TYPE:
                    channels.append([])
                elif table.type_ref == SEGMENT_VALUES_TYPE:
                    counts = [f.element_count for f in table.fields.values()]
                    channels[-1].append(max(counts))
            expected = [rows for _, rows in segment_rows(doc, run=number)]
            assert all(c == expected for c in channels if c)


def test_stages_that_record_nothing_are_skipped():
    """A 2013 DSC file lists a two-hour preparation step before the run."""
    table = read_ngb(DSC_2013)
    assert program(table)["stage_1"]["time"] == 7200
    segments = get_segments(table)
    assert [s.stage for s in segments] == [f"stage_{n}" for n in range(2, 9)]
    # The estimate from stage durations must skip it too. Its boundaries drift
    # from the recorded ones by the sampling jitter, here under two seconds.
    frame = pl.from_arrow(table)
    estimated = BaselineSubtractor().identify_segments(frame, program(table))
    named = [s for s in estimated if s.stage]
    assert [s.stage for s in named] == [s.stage for s in segments]
    assert max(abs(a.end - b.end) for a, b in zip(named, segments, strict=True)) < 20


def test_a_segment_can_be_sliced_out():
    table = read_ngb(DSC_2013)
    third = get_segments(table)[2]
    part = table.slice(third.start, third.end - third.start)
    temperature = part["sample_temperature"].to_numpy()
    assert temperature[0] == pytest.approx(0, abs=0.5)
    assert temperature[-1] == pytest.approx(290, abs=0.5)


def test_each_run_has_its_own_segments():
    baseline = FILES / "Douglas_Fir_STA_Baseline_10K_250730_R13.ngb-bs3"
    sample = FILES / "Douglas_Fir_STA_10K_250730_R13.ngb-ss3"
    assert get_segments(read_ngb(sample))[-1].end == 9190
    assert get_segments(read_ngb(baseline))[-1].end == 9191
    corrected = read_ngb(sample, baseline_file=baseline)
    assert get_segments(corrected) == get_segments(read_ngb(sample))


def test_filtered_or_foreign_tables_are_refused():
    table = read_ngb(DS3)
    with pytest.raises(ValueError, match="before filtering"):
        get_segments(table.slice(0, 100))
    with pytest.raises(ValueError, match="no segment information"):
        get_segments(table.replace_schema_metadata(None))


def test_unknown_ordinal_is_uncovered():
    stages = {"stage_1": {"stage_type": 1, "heating_rate": 10.0}}
    segments = recorded_segments([(0, 5), (1, 3)], stages)
    assert [(s.start, s.end, s.kind) for s in segments] == [
        (0, 5, "dynamic"),
        (5, 8, "uncovered"),
    ]


def test_axis_is_recorded_only_when_something_was_subtracted():
    assert b"dynamic_axis" not in read_ngb(DS3).schema.metadata
    corrected = read_ngb(DS3, run="corrected", dynamic_axis="time")
    assert corrected.schema.metadata[b"dynamic_axis"] == b"time"


def test_subtraction_uses_the_recorded_boundaries():
    """Each stage of the sample is corrected with exactly that stage's rows."""
    sample = read_ngb(DS3)
    correction = read_ngb(DS3, run="correction")
    corrected = read_ngb(DS3, run="corrected", dynamic_axis="time")
    for ours, theirs in zip(
        get_segments(sample), get_segments(correction), strict=True
    ):
        a = slice(ours.start, ours.end)
        b = slice(theirs.start, theirs.end)
        baseline = np.interp(
            sample["time"].to_numpy()[a],
            correction["time"].to_numpy()[b],
            correction["mass"].to_numpy()[b],
        )
        np.testing.assert_allclose(
            corrected["mass"].to_numpy()[a], sample["mass"].to_numpy()[a] - baseline
        )
