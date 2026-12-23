"""The compact (pre-ZIP) encoding and the single-file container."""

import struct
from pathlib import Path

import pytest

from pyngb.config import ParsingConfig
from pyngb.exceptions import (
    NGBCorruptedFileError,
    NGBResourceLimitError,
    NGBStreamNotFoundError,
)
from pyngb.format import DType, FieldToken, UnknownSpan, open_ngb, tokenize
from pyngb.format.compact import is_compact, modernize
from pyngb.format.grammar import decode_scalar, ref_type_ref
from support.ngb_builder import assert_accounting

FIXTURE = Path(__file__).parent / "test_files" / "DSC204_PA6_MB_2013.ngb-sd7"

PROLOGUE = bytes.fromhex("c30b0000020018fcffff030017fcffff0c00010002000300")
END = b"\x02\x00\x03\x00"


def record(field_id: int, dtype: int, payload: bytes, end: bytes = END) -> bytes:
    return (
        bytes.fromhex("18fcffff038001")
        + struct.pack("<H", field_id)
        + bytes.fromhex("00000c0017fcffff")
        + bytes((dtype,))
        + b"\x80\x01"
        + payload
        + end
    )


def tokens(section: bytes) -> list[FieldToken]:
    modern = modernize(section)
    items = list(tokenize(modern))
    assert_accounting(items, 0, len(modern))
    assert not [
        i for i in items if isinstance(i, UnknownSpan) and i.kind == "malformed"
    ]
    return [i for i in items if isinstance(i, FieldToken)]


class TestModernize:
    def test_prologue_becomes_the_modern_one(self) -> None:
        assert is_compact(PROLOGUE)
        items = list(tokenize(modernize(PROLOGUE)))
        assert [i.kind for i in items if isinstance(i, UnknownSpan)] == ["prologue"]

    @pytest.mark.parametrize(
        ("dtype", "payload", "expected"),
        [
            (DType.I32, struct.pack("<i", -7), -7),
            (DType.F64, struct.pack("<d", 11.204), 11.204),
            (DType.U8, b"\x01", 1),
            (0x08, b"\x03\xb0C!", "°C!"),
            (0x08, b"\xff" + struct.pack("<H", 300) + b"x" * 300, "x" * 300),
            (
                0x08,
                b"\xff\xff\xff" + struct.pack("<I", 70000) + b"y" * 70000,
                "y" * 70000,
            ),
        ],
    )
    def test_scalars_keep_their_values(
        self, dtype: int, payload: bytes, expected: object
    ) -> None:
        (token,) = tokens(PROLOGUE + record(0x0840, dtype, payload))
        assert token.field_id == 0x0840
        assert decode_scalar(token.dtype, token.raw) == expected

    def test_table_open_keeps_its_type_ref(self) -> None:
        ref = record(0x7530, DType.REF, b"\x01\x80\xfb\x2a\x00\x00", b"\x02\x00")
        (token,) = tokens(PROLOGUE + ref + PROLOGUE[6:])
        assert ref_type_ref(token.raw) == 0x2AFB

    def test_damage_stays_visible(self) -> None:
        """Unreadable bytes surface as a malformed span; records around them
        still decode."""
        good = record(0x0840, DType.I32, bytes(4))
        bad = record(0x0841, 0x77, bytes(4))
        items = list(tokenize(modernize(PROLOGUE + good + bad + good)))
        assert [i.kind for i in items if isinstance(i, UnknownSpan)].count(
            "malformed"
        ) == 1
        assert sum(isinstance(i, FieldToken) for i in items) == 2

    @pytest.mark.parametrize("cut", range(1, 60, 7))
    def test_truncation_never_raises(self, cut: int) -> None:
        section = PROLOGUE + record(
            0x0840, 0x08, b"\xff" + struct.pack("<H", 20) + b"z" * 20
        )
        modernize(section[:-cut])


class TestSingleFile:
    def test_one_stream_per_section(self) -> None:
        streams = open_ngb(FIXTURE)
        assert sorted(streams) == [1, 2, 3, 4, 5, 6]
        assert all(s.main.section_id == s.stream_id for s in streams.values())

    def test_requested_streams_only(self) -> None:
        assert list(open_ngb(FIXTURE, streams=[2])) == [2]
        with pytest.raises(NGBStreamNotFoundError):
            open_ngb(FIXTURE, streams=[9])

    def test_truncated_file_is_rejected(self, tmp_path: Path) -> None:
        path = tmp_path / "cut.ngb-sd7"
        path.write_bytes(FIXTURE.read_bytes()[:-100])
        with pytest.raises(NGBCorruptedFileError):
            open_ngb(path)

    def test_size_limit(self) -> None:
        with pytest.raises(NGBResourceLimitError) as error:
            open_ngb(FIXTURE, limits=ParsingConfig(max_stream_size_mb=1))
        assert error.value.declared == FIXTURE.stat().st_size
