"""The compact record encoding of pre-ZIP NGB files (Proteus 5 era).

Before the ``.ngb-*`` files became ZIP archives, a measurement was one
container file (see :mod:`.container`) whose sections are the later
``stream_N`` members, stored back to back. The records inside are the ones
:mod:`.grammar` describes - same field ids, type refs, dtypes and nesting -
written by an older serializer that differs in exactly three ways:

- The ``01 00 00 00`` version marker the modern encoding repeats in every
  record header, table preamble and terminator is absent, so FIELD_BRIDGE is
  ``00 00`` and the terminator units are bare ``<K u16>`` values.
- Table opens lack TABLE_OPEN_TAG.
- Strings are dtype 0x08: an MFC ``CString`` with a length prefix that grows
  (u8, then ``ff`` + u16, then ``ff ff ff`` + u32) and text in the writing
  PC's ANSI code page.

:func:`modernize` rewrites a section into the modern encoding, so there is
one tokenizer and everything above it is unaware of file age. Bytes that
break the compact grammar are copied through unchanged; they do not parse as
modern records either, so damage surfaces as ``malformed`` spans exactly as
it does in modern files. Verified on 17 DSC 204 F1 files from 2013: every
byte of all 102 sections is accounted for.

Offsets reported for these files refer to the rewritten section.
"""

from __future__ import annotations

import struct
from typing import Final

from .grammar import (
    CLASS_BACKREF,
    CLASS_DEF,
    FIELD_BRIDGE,
    FIELD_KIND,
    ITEM_SIZE,
    RECORD_ANCHOR,
    RECORD_HEADER,
    STRING_BOM,
    TABLE_OPEN_TAG,
    TYPE_PREFIX,
    DType,
)

__all__ = ["is_compact", "modernize"]

_VERSION: Final = b"\x01\x00\x00\x00"
_SCALAR: Final = b"\x80\x01"
_ARRAY: Final = b"\xa0\x01"
_ANSI_STRING: Final = 0x08

#: A compact section opens with the root table's type ref and unit(2).
_PROLOGUE: Final = b"\xc3\x0b\x00\x00\x02\x00"

#: Between the field id and the dtype; the modern form has FIELD_BRIDGE.
_MIDDLE: Final = b"\x00\x00" + FIELD_KIND + TYPE_PREFIX

#: A table's child count: this header, <n u16>, then a terminator.
_PREAMBLE: Final = RECORD_ANCHOR + b"\x03\x00" + TYPE_PREFIX + FIELD_KIND
_MODERN_PREAMBLE: Final = (
    RECORD_ANCHOR
    + b"\x03\x00"
    + _VERSION
    + TYPE_PREFIX
    + FIELD_KIND
    + b"\x01\x00"
    + _VERSION
    + _VERSION
    + b"\x01\x00"
    + RECORD_ANCHOR
)

#: Every terminator observed, compact form -> modern form. Longest first.
_TERMINATORS: Final[tuple[tuple[bytes, bytes], ...]] = tuple(
    (
        b"".join(struct.pack("<H", unit) for unit in units),
        b"".join(_VERSION + struct.pack("<H", unit) for unit in units),
    )
    for units in ((2, 3), (4, 3), (8, 3), (3,))
)

# Unit(2) plus the marker that precedes the preamble after a table open.
_OPEN_END: Final = b"\x02\x00"
_MODERN_OPEN_END: Final = _VERSION + _OPEN_END + _VERSION


def is_compact(section: bytes) -> bool:
    """True when a section's bytes use the compact encoding."""
    return section.startswith(_PROLOGUE)


def modernize(section: bytes) -> bytes:
    """Rewrite one compact section in the modern record encoding."""
    out: list[bytes] = []
    pos = 0
    if is_compact(section):
        out.append(TABLE_OPEN_TAG + section[:4] + _MODERN_OPEN_END)
        pos = len(_PROLOGUE)
    copied = pos  # start of the bytes not yet written out
    while pos != -1 and pos < len(section):
        rewritten = _rewrite(section, pos)
        if rewritten is None:
            pos = section.find(RECORD_ANCHOR, pos + 1)
            continue
        out.append(section[copied:pos])
        pos, data = rewritten
        out.append(data)
        copied = pos
    out.append(section[copied:])
    return b"".join(out)


def _rewrite(data: bytes, pos: int) -> tuple[int, bytes] | None:
    """(end offset, modern bytes) of the item at ``pos``, or None."""
    if data.startswith(_PREAMBLE, pos):
        count_at = pos + len(_PREAMBLE)
        end = _terminate(data, count_at + 2)
        if end is None:
            return None
        return end[0], _MODERN_PREAMBLE + data[count_at : count_at + 2] + end[1]

    if not data.startswith(RECORD_HEADER, pos) or not data.startswith(_MIDDLE, pos + 9):
        return None
    dtype_at = pos + 9 + len(_MIDDLE)
    value_at = dtype_at + 3
    if value_at > len(data):
        return None
    dtype = data[dtype_at]
    mode = data[dtype_at + 1 : value_at]

    if mode == _SCALAR and dtype == DType.REF:
        return _rewrite_open(data, pos, value_at)
    if mode == _SCALAR and dtype == _ANSI_STRING:
        string = _read_string(data, value_at)
        if string is None:
            return None
        payload_end, payload = string
        dtype = DType.STRING
    elif mode == _SCALAR and dtype in ITEM_SIZE:
        payload_end = value_at + ITEM_SIZE[dtype]
        payload = data[value_at:payload_end]
    elif mode == _ARRAY and dtype in ITEM_SIZE and value_at + 4 <= len(data):
        count = struct.unpack_from("<I", data, value_at)[0]
        payload_end = value_at + 4 + count * ITEM_SIZE[dtype]
        payload = data[value_at:payload_end]
    else:
        return None

    if payload_end == len(data):
        end = payload_end, b""  # the unterminated record that closes a section
    else:
        terminated = _terminate(data, payload_end)
        if terminated is None:
            return None
        end = terminated
    return end[0], _header(data, pos) + bytes((dtype,)) + mode + payload + end[1]


def _header(data: bytes, pos: int) -> bytes:
    """The modern record header, up to the dtype byte."""
    return data[pos : pos + 9] + FIELD_BRIDGE + FIELD_KIND + TYPE_PREFIX


def _terminate(data: bytes, pos: int) -> tuple[int, bytes] | None:
    for compact, modern in _TERMINATORS:
        if data.startswith(compact, pos):
            return pos + len(compact), modern
    return None


def _rewrite_open(data: bytes, pos: int, value_at: int) -> tuple[int, bytes] | None:
    """A table open: class reference or definition, type ref, unit(2)."""
    if data.startswith(CLASS_BACKREF, value_at):
        ref_at = value_at + len(CLASS_BACKREF)
    elif data.startswith(CLASS_DEF, value_at) and value_at + 6 <= len(data):
        ref_at = value_at + 6 + struct.unpack_from("<H", data, value_at + 4)[0]
    else:
        return None
    payload_end = ref_at + 4
    if not data.startswith(_OPEN_END, payload_end):
        return None
    return (
        payload_end + len(_OPEN_END),
        _header(data, pos)
        + bytes((DType.REF,))
        + _SCALAR
        + data[value_at:ref_at]
        + TABLE_OPEN_TAG
        + data[ref_at:payload_end]
        + _MODERN_OPEN_END,
    )


def _read_string(data: bytes, pos: int) -> tuple[int, bytes] | None:
    """(end offset, modern payload) of a length-prefixed string."""
    if data.startswith(STRING_BOM, pos):  # already in the modern form
        if pos + 4 > len(data):
            return None
        end = pos + 4 + 2 * data[pos + 3]
        return (end, data[pos:end]) if end <= len(data) else None
    start, length = pos + 1, data[pos] if pos < len(data) else 0xFF
    if length == 0xFF:
        prefix = data[pos + 1 : pos + 7]
        if len(prefix) < 6:
            return None
        start, length = pos + 3, struct.unpack_from("<H", prefix)[0]
        if length == 0xFFFF:
            start, length = pos + 7, struct.unpack_from("<I", prefix, 2)[0]
    end = start + length
    if end > len(data):
        return None
    # The code page is not recorded; cp1252 covers every file seen.
    text = data[start:end].decode("cp1252", errors="replace").encode("utf-8")
    return end, struct.pack("<I", len(text)) + text
