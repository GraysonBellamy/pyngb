"""Metadata extraction: FileMetadata as queries over the document model.

``build_metadata`` applies the declarative :data:`~pyngb.format.maps.FIELD_MAP`
first, then a tuple of plain extraction functions. Each function is one metadata
concern expressed against tables and fields; adding a Phase-2 field means
adding a function to :data:`_EXTRACTORS` (or an entry to FIELD_MAP), nothing
else. Every function is wrapped in a warn-and-continue net — all FileMetadata
fields are optional by contract, so a single misbehaving rule never sinks the
rest of the extraction.

Most rules preserve the legacy extractor semantics (the parity goldens pin
them): first-match-wins in stream order, occurrence-order classification for
PID and crucible masses. Two deliberately do not: the temperature program is
keyed by the category-encoded stage ordinal (stream order mislabels edited
programs), and the MFC keys come from the self-describing device tree with
flows read from the per-stage device states (the legacy string/ordinal
heuristics reported stale ``LastUsedFlow`` config as the run's flow).
"""

from __future__ import annotations

import logging
import re
import struct
from collections.abc import Callable, Container
from dataclasses import replace
from datetime import datetime, timezone
from itertools import islice

import numpy as np

from ..constants import (
    ExpansionCurve,
    ExpansionStandard,
    FileMetadata,
    SensitivityCalibration,
    TemperatureCalibration,
)
from .document import NGBDocument, Table
from .grammar import DType, Mode
from .maps import (
    APP_LICENSE_CATEGORY,
    CAL_CONSTANTS,
    CAL_CONSTANTS_CATEGORY,
    CAL_RECORD_PATH_FIELD,
    CHANNEL_CONFIG_TYPE,
    CHANNEL_RANGE_FIELD,
    CHANNEL_RANGE_KEYS,
    CORRECTION_LINK_CATEGORY,
    CORRECTION_LINK_FIELD,
    CRUCIBLE_CATEGORY,
    CRUCIBLE_MASS_FIELD,
    DEVICE_DEF_TYPE,
    DEVICE_ID_FIELD,
    EMBEDDED_CORRECTION_CATEGORY,
    EMBEDDED_METHOD_CATEGORY,
    DEVICE_KIND_FIELD,
    DEVICE_STATE_TYPE,
    EXPANSION_CURVE_FIELD,
    EXPANSION_CURVE_TYPE,
    EXPANSION_STANDARD_FIELDS,
    EXPANSION_STANDARD_TYPE,
    FIELD_MAP,
    FIXPOINT_CATEGORIES,
    FIXPOINT_FIELDS,
    FORCE_DEVICE_ID,
    GAS_FORMULA_FIELD,
    GAS_GUID_FIELD,
    GAS_NAME_FIELD,
    GAS_RECORD_GUID_FIELD,
    GAS_RECORD_TYPE,
    INSTRUMENT_MODEL_FIELD,
    INSTRUMENT_TABLE_TYPE,
    KNOWN_FIELD_IDS,  # noqa: F401  (re-exported for census tooling)
    MEASUREMENT_TYPE_FIELD,
    MEASUREMENT_TYPES,
    MFC_DEVICE_KIND,
    MFC_RANGE_FIELD,
    MFC_RANGE_TYPE,
    MFC_ROLES,
    PID_FIELDS,
    PROVENANCE_FIELDS,
    REF_NEIGHBOR_FIELD,
    SAMPLE_GEOMETRY_CATEGORY,
    SAMPLE_GEOMETRY_FIELDS,
    SAMPLE_LENGTH_FIELD,
    SAMPLE_NEIGHBOR_FIELD,
    SAMPLE_TABLE_TYPE,
    SENS_CAL_RECORD_TYPE,
    SENS_FIXPOINT_EXCLUDES,
    SENS_FIXPOINT_FIELDS,
    SENS_FIXPOINT_REQUIRES,
    STAGE_CATEGORY_BASE,
    STAGE_FIELDS,
    STAGE_FLOW_FIELD,
    STAGE_FORCE_FIELD,
    STAGE_TABLE_TYPE,
    STAGE_TYPE_BODY,
    TEMP_CAL_CATEGORY,
    TEMP_CAL_COEFF_FIELD,
    TEMP_CAL_RECORD_TYPE,
    TEMP_FIXPOINT_EXCLUDES,
    TEMP_FIXPOINT_REQUIRES,
    TIMEZONE_CATEGORY,
    TIMEZONE_FIELDS,
    channel_name,
)

__all__ = ["build_metadata", "embedded_correction_sample_length"]

logger = logging.getLogger(__name__)
logger.addHandler(logging.NullHandler())

#: The metadata stream.
_STREAM = 1

#: Type ref of the table (category 6005) that opens a measurement's settings.
#: A run has exactly one; embedded corrections and methods have their own.
_PROLOGUE_TYPE = 0x2AFD

#: Scalar dtypes the legacy parser decoded to numbers; "last numeric field"
#: rules must skip everything else (u16/u8 came back as raw bytes and were
#: never accepted).
_NUMERIC_DTYPES = frozenset({DType.I32, DType.F32, DType.F64})

_VERSION_RE = re.compile(r"^\s*Version\s+\d+\.\d+\.\d+")


def _numeric(value: object) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _apply_field_map(doc: NGBDocument, metadata: FileMetadata) -> None:
    """First stream-1 table of the category carrying the field wins."""
    for meta in FIELD_MAP:
        if meta.key in metadata:
            continue
        table = doc.first(_STREAM, category=meta.category, with_fields=(meta.field_id,))
        if table is None:
            continue
        value = meta.convert(table.value(meta.field_id))
        if value is not None:
            metadata[meta.key] = value  # type: ignore[literal-required]


# -- Masses --------------------------------------------------------------------


def _last_numeric_value(table: Table) -> float | None:
    """The last numeric scalar of a table (legacy backwards-walk equivalent)."""
    for entry in reversed(table.fields.values()):
        if entry.dtype in _NUMERIC_DTYPES and entry.value is not None:
            return _numeric(entry.value)
    return None


def extract_masses(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Crucible/reference masses via neighbor-table classification.

    Both crucible tables share category 0x177E and field 0x0C9E; the trailing
    field of the PRECEDING table tells them apart (0x0C83 -> sample crucible
    follows, 0x10C4 -> reference crucible follows). ``reference_mass`` is the
    last numeric scalar of the table preceding the reference crucible table.
    Fallbacks ported from the legacy extractor: a zero-valued unclassified
    occurrence stands in for the reference crucible; the first occurrence
    stands in for the sample crucible when classification fails entirely.
    """
    tables = doc.tables_of(_STREAM)
    occurrences = [
        (table, value)
        for table in doc.find(
            _STREAM, category=CRUCIBLE_CATEGORY, with_fields=(CRUCIBLE_MASS_FIELD,)
        )
        if (value := _numeric(table.value(CRUCIBLE_MASS_FIELD))) is not None
    ]
    if not occurrences:
        return

    sample_occ: list[tuple[Table, float]] = []
    ref_occ: list[tuple[Table, float]] = []
    zero_occ: list[tuple[Table, float]] = []
    for table, value in occurrences:
        neighbor = tables[table.index - 1] if table.index > 0 else None
        if neighbor is not None and neighbor.has_fields(SAMPLE_NEIGHBOR_FIELD):
            sample_occ.append((table, value))
        elif neighbor is not None and neighbor.has_fields(REF_NEIGHBOR_FIELD):
            ref_occ.append((table, value))
        elif abs(value) < 1e-12:
            zero_occ.append((table, value))

    if sample_occ and "crucible_mass" not in metadata:
        sample_table, sample_value = sample_occ[0]
        metadata["crucible_mass"] = sample_value
        # Structural fallback (matters for baseline files, where the sample
        # table's own mass field is rejected as non-positive): the last
        # numeric of the table preceding the sample crucible table — the
        # -1000.0 no-sample sentinel in .ngb-bs3 fixtures. No positivity
        # check, faithfully to the legacy walk.
        if "sample_mass" not in metadata and sample_table.index > 0:
            sample_mass = _last_numeric_value(tables[sample_table.index - 1])
            if sample_mass is not None:
                metadata["sample_mass"] = sample_mass

    if ref_occ and "reference_crucible_mass" not in metadata:
        ref_table, ref_value = ref_occ[0]
        metadata["reference_crucible_mass"] = ref_value
        if ref_table.index > 0:
            reference_mass = _last_numeric_value(tables[ref_table.index - 1])
            if reference_mass is not None:
                metadata["reference_mass"] = reference_mass

    if (
        "crucible_mass" in metadata
        and "reference_crucible_mass" not in metadata
        and zero_occ
    ):
        metadata["reference_crucible_mass"] = zero_occ[0][1]

    if "crucible_mass" not in metadata:
        metadata["crucible_mass"] = occurrences[0][1]


# -- Temperature program ---------------------------------------------------------


def _stage_ordinal(table: Table) -> int | None:
    """The program ordinal of a stage table; None for non-stage tables.

    A stage table is identified by its type ref AND the full five-field
    signature (field 0x083F doubles as the device id elsewhere); its
    category encodes the ordinal (STAGE_CATEGORY_BASE + N). Every stage
    consumer resolves tables through this one predicate so the program
    keys and the per-stage flow attribution can never disagree.
    """
    if table.type_ref != STAGE_TABLE_TYPE:
        return None
    if not table.has_fields(*STAGE_FIELDS.values()):
        return None
    ordinal = table.category - STAGE_CATEGORY_BASE
    if ordinal < 0:
        logger.debug(
            f"stage-shaped table with non-stage category 0x{table.category:04X}"
        )
        return None
    return ordinal


def _stage_tables(doc: NGBDocument) -> list[tuple[int, Table]]:
    """(ordinal, table) per stage, in program order; first wins a duplicate.

    Stream order is edit order, not program order — two fixtures store
    0, 2, 3, 4, 1.
    """
    stages: dict[int, Table] = {}
    for table in doc.tables_of(_STREAM):
        ordinal = _stage_ordinal(table)
        if ordinal is None:
            continue
        if ordinal in stages:
            logger.warning(f"duplicate stage ordinal {ordinal}; keeping the first")
            continue
        stages[ordinal] = table
    return sorted(stages.items())


def _mfc_role(table: Table) -> str | None:
    """The metadata key prefix for a device table's id, or None if unmapped."""
    device_id = table.value(DEVICE_ID_FIELD)
    return MFC_ROLES.get(device_id) if isinstance(device_id, int) else None


def _stage_setpoint_key(table: Table) -> tuple[str, int] | None:
    """(stage key, range-table field) for a device state table, or None.

    MFCs contribute ``<role>_mfc_flow`` from the flow field; the
    dilatometer's force controller (device id 58) contributes
    ``force_setpoint`` from the force field. Other devices, and MFCs with
    an unmapped id (extract_mfc warns once), contribute nothing.
    """
    role = _mfc_role(table)
    if role is not None:
        return f"{role}_mfc_flow", STAGE_FLOW_FIELD
    if table.value(DEVICE_ID_FIELD) == FORCE_DEVICE_ID:
        return "force_setpoint", STAGE_FORCE_FIELD
    return None


def _stage_device_setpoints(doc: NGBDocument) -> dict[int, dict[str, float]]:
    """Per-stage device setpoints: {stage ordinal: {stage key: value}}.

    After each stage table the file snapshots every device as a
    type-0x2B11 state table whose following range table (type 0x2B0A)
    carries the stage's setpoint: flow in field 0x1047 (ml/min) for MFCs,
    force in field 0x10FA (N) for the dilatometer's push-rod controller.
    """
    tables = doc.tables_of(_STREAM)
    setpoints: dict[int, dict[str, float]] = {}
    current: int | None = None
    for table in tables:
        ordinal = _stage_ordinal(table)
        if ordinal is not None:
            current = ordinal
            continue
        if current is None or table.type_ref != DEVICE_STATE_TYPE:
            continue
        target = _stage_setpoint_key(table)
        if target is None:
            continue
        key, field_id = target
        follower = tables[table.index + 1] if table.index + 1 < len(tables) else None
        if follower is None or follower.type_ref != MFC_RANGE_TYPE:
            continue
        entry = follower.get(field_id)
        if entry is None or entry.dtype != DType.F32:
            continue
        value = _numeric(entry.value)
        if value is not None:
            setpoints.setdefault(current, {}).setdefault(key, value)
    return setpoints


def _uniform_body_value(
    metadata: FileMetadata, key: str, snapshot_keys: tuple[str, ...]
) -> float | None:
    """The run-level value of a per-stage setpoint, or None if it varies.

    The value is summarized from the per-stage entries already merged into
    ``temperature_program`` (single source of truth, so the scalar can
    never contradict them): it is emitted only when every body stage
    (stage_type 1 — the initial stage may hold a device off, and the final
    type-2 stage is the never-executed emergency-reset entry) carries the
    same value. Programs without typed body stages fall back to every stage
    snapshotted with any of ``snapshot_keys``. A program that varies the
    setpoint per stage, or with body stages missing their snapshot, yields
    None.
    """
    program = metadata.get("temperature_program") or {}
    body = [
        stage
        for stage in program.values()
        if stage.get("stage_type") == STAGE_TYPE_BODY
    ]
    if not body:
        body = [
            stage
            for stage in program.values()
            if any(name in stage for name in snapshot_keys)
        ]
    values = {stage[key] for stage in body if key in stage}
    if body and len(values) == 1 and all(key in stage for stage in body):
        return float(values.pop())
    return None


def extract_temperature_program(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Stage N = the stage table with category STAGE_CATEGORY_BASE + N.

    Each stage carries the four f32 program fields (times x60: stored in
    minutes, exposed in seconds), the i32 stage_type (0 = initial, 1 =
    ramp/isothermal, 2 = final/emergency-reset entry), and the stage's
    device setpoints — MFC flows and, on dilatometers, the push-rod force —
    from the device-state snapshots that follow it.
    """
    stages: dict[int, dict[str, float | int]] = {}
    for ordinal, table in _stage_tables(doc):
        stage: dict[str, float | int] = {}
        for name, field_id in STAGE_FIELDS.items():
            entry = table.get(field_id)
            if entry is None:
                continue
            if name == "stage_type":
                if entry.dtype == DType.I32 and isinstance(entry.value, int):
                    stage[name] = entry.value
                continue
            if entry.dtype != DType.F32:
                continue
            value = _numeric(entry.value)
            if value is None:
                continue
            stage[name] = value * 60.0 if name == "time" else value
        if stage:
            stages[ordinal] = stage
    if not stages:
        return
    for ordinal, stage_setpoints in _stage_device_setpoints(doc).items():
        target = stages.get(ordinal)
        if target is None:
            continue
        target.update(stage_setpoints)
    metadata["temperature_program"] = {  # type: ignore[typeddict-item]
        f"stage_{ordinal}": stage for ordinal, stage in sorted(stages.items())
    }


# -- PID control parameters --------------------------------------------------------


def extract_pid(doc: NGBDocument, metadata: FileMetadata) -> None:
    """First table with all three PID fields = furnace, second = sample."""
    pid_tables = list(doc.find(_STREAM, with_fields=tuple(PID_FIELDS.values())))
    for prefix, table in zip(("furnace", "sample"), pid_tables[:2]):
        for name, field_id in PID_FIELDS.items():
            value = _numeric(table.value(field_id))
            if value is not None:
                metadata[f"{prefix}_{name}"] = value  # type: ignore[literal-required]


# -- MFC (mass flow controllers) ----------------------------------------------------


def extract_mfc(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Gas identity and range from the device tree; flow from the stage states.

    Every file carries one self-describing device block: a type-0x2B07
    definition table per device, MFCs identified by kind code 2 and a fixed
    device-id -> role map. The definition's own gas name plus the range
    table and gas record that follow it (before the next definition) give
    the identity keys directly — no string matching, no ordinal pairing.
    The gas record must GUID-match the definition (gas records of the same
    shape occur inside calibration-context blocks elsewhere in the stream).

    ``*_mfc_flow`` is the setpoint the run actually used. It is derived
    from the per-stage flows already merged into ``temperature_program``
    (extract_temperature_program runs first in _EXTRACTORS), so the scalar
    can never contradict the per-stage values it summarizes: the key is
    emitted only when every body stage (stage_type 1 — the initial stage
    may hold gas off, and the final type-2 stage is the never-executed
    emergency-reset entry) carries the same flow for that MFC. A program
    that varies a flow per stage, or with body stages missing their state
    snapshots, gets no scalar key. The ``*_LastUsedFlow`` device parameters
    are deliberately not read: they are persisted config, stale for MFCs
    the run did not use, and Proteus 8.0.3 writes them even for hardware
    that does not exist.
    """
    tables = doc.tables_of(_STREAM)
    for table in tables:
        if table.type_ref != DEVICE_DEF_TYPE:
            continue
        if table.value(DEVICE_KIND_FIELD) != MFC_DEVICE_KIND:
            continue
        role = _mfc_role(table)
        if role is None:
            logger.warning(
                f"MFC definition with unmapped device id "
                f"{table.value(DEVICE_ID_FIELD)!r}; skipped "
                "(an unrecognized fourth controller?)"
            )
            continue

        # The definition's own block ends at the next definition or state
        # table; within it, the range table and gas record are identified
        # by their type refs, and the gas record must GUID-match the
        # definition (records of the same shape occur in calibration
        # contexts; a definition without a GUID takes no formula).
        guid = table.value(GAS_GUID_FIELD)
        range_value: float | None = None
        formula: str | None = None
        for follower in islice(tables, table.index + 1, None):
            if follower.type_ref in (DEVICE_DEF_TYPE, DEVICE_STATE_TYPE):
                break
            if range_value is None and follower.type_ref == MFC_RANGE_TYPE:
                entry = follower.get(MFC_RANGE_FIELD)
                if entry is not None and entry.dtype == DType.F32:
                    range_value = _numeric(entry.value)
            if formula is None and follower.type_ref == GAS_RECORD_TYPE:
                record_guid = follower.value(GAS_RECORD_GUID_FIELD)
                if isinstance(guid, str) and guid and record_guid == guid:
                    value = follower.value(GAS_FORMULA_FIELD)
                    if isinstance(value, str) and value.strip():
                        formula = value.strip()
                else:
                    logger.debug(
                        f"{role}: ignoring gas record with GUID {record_guid!r} "
                        f"(definition GUID {guid!r})"
                    )
            if range_value is not None and formula is not None:
                break

        gas = table.value(GAS_NAME_FIELD)
        if isinstance(gas, str) and gas.strip() and f"{role}_mfc_gas" not in metadata:
            metadata[f"{role}_mfc_gas"] = gas.strip()  # type: ignore[literal-required]
        if range_value is not None and f"{role}_mfc_range" not in metadata:
            metadata[f"{role}_mfc_range"] = range_value  # type: ignore[literal-required]
        if formula is not None and f"{role}_mfc_gas_formula" not in metadata:
            metadata[f"{role}_mfc_gas_formula"] = formula  # type: ignore[literal-required]

    # Run-level flow setpoints, summarized from the per-stage values in
    # temperature_program (single source of truth).
    flow_keys = tuple(f"{role}_mfc_flow" for role in MFC_ROLES.values())
    for key in flow_keys:
        value = _uniform_body_value(metadata, key, flow_keys)
        if value is not None:
            metadata[key] = value  # type: ignore[literal-required]


# -- Dilatometer push-rod force -----------------------------------------------------


def extract_force_setpoint(
    doc: NGBDocument,  # noqa: ARG001  (uniform extractor signature)
    metadata: FileMetadata,
) -> None:
    """Run-level push-rod force setpoint (N), from the per-stage values.

    Same rule as the MFC flows: the per-stage ``force_setpoint`` entries are
    merged into ``temperature_program`` by extract_temperature_program, and
    the scalar is emitted only when uniform across the body stages.
    """
    value = _uniform_body_value(metadata, "force_setpoint", ("force_setpoint",))
    if value is not None:
        metadata["force_setpoint"] = value


# -- DSC sensitivity calibration constants --------------------------------------------


def extract_calibration_constants(doc: NGBDocument, metadata: FileMetadata) -> None:
    """p0-p5 from the first category-0x01F5 table that yields any of them."""
    for table in doc.by_category(_STREAM, CAL_CONSTANTS_CATEGORY):
        constants = {
            name: value
            for name, field_id in CAL_CONSTANTS.items()
            if (value := _numeric(table.value(field_id))) is not None
        }
        if constants:
            metadata["calibration_constants"] = constants  # type: ignore[typeddict-item]
            return


# -- Temperature calibration ------------------------------------------------------------


def _record_path(table: Table) -> str | None:
    value = table.value(CAL_RECORD_PATH_FIELD)
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _find_record_table(doc: NGBDocument, type_ref: int) -> tuple[Table, str] | None:
    """The first calibration-source table of ``type_ref`` carrying a record path.

    Records are told apart by table type, never by the path's suffix: the
    identity calibrations Proteus ships (TCALZERO.TMX / .TCX, SENSZERO.EXX)
    carry the same table types as measured ``.ngb-ts3`` / ``.ngb-es3``
    records.
    """
    for table in doc.find(_STREAM, type_ref=type_ref):
        path = _record_path(table)
        if path is not None:
            return table, path
    return None


def _extract_provenance(table: Table) -> dict[str, str | float]:
    provenance: dict[str, str | float] = {}
    for name, candidates in PROVENANCE_FIELDS.items():
        value = next(
            (v for fid in candidates if (v := table.value(fid)) is not None), None
        )
        if name == "date_measured":
            if isinstance(value, int) and value > 0:
                provenance[name] = datetime.fromtimestamp(
                    value, tz=timezone.utc
                ).isoformat()
        elif name == "heating_rate":
            if isinstance(value, (int, float)) and value > 0:
                provenance[name] = float(value)
        elif isinstance(value, str) and value.strip():
            provenance[name] = value.strip()
    return provenance


def _fixpoint_rows(
    doc: NGBDocument,
    field_map: dict[str, int],
    requires: tuple[int, ...],
    excludes: int,
) -> list[dict[str, str | float]]:
    """Rows of one fixpoint family, one table per 0x7530+ category.

    The temperature and sensitivity families share the categories and reuse
    field ids with different meanings; a family's table is the first in the
    category carrying all of ``requires`` and not ``excludes`` (the other
    family's marker field) — see the discriminator constants in maps.py.
    """
    rows: list[dict[str, str | float]] = []
    for category in FIXPOINT_CATEGORIES:
        table = next(
            (
                t
                for t in doc.by_category(_STREAM, category)
                if t.has_fields(*requires) and excludes not in t.fields
            ),
            None,
        )
        if table is None:
            continue
        row: dict[str, str | float] = {}
        for name, field_id in field_map.items():
            value = table.value(field_id)
            if name == "name":
                if isinstance(value, str) and value.strip():
                    row["name"] = value.strip()
            elif (numeric := _numeric(value)) is not None:
                row[name] = numeric
        if row:
            rows.append(row)
    return rows


def extract_temperature_calibration(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Coefficients, temperature fixpoints, and ts3 provenance (traceability/QA only).

    The sample_temperature channel is already corrected by Proteus; the
    coefficients are captured for provenance and never applied to the data.
    """
    cal: TemperatureCalibration = {}

    coeff_table = doc.first(
        _STREAM, category=TEMP_CAL_CATEGORY, with_fields=(TEMP_CAL_COEFF_FIELD,)
    )
    if coeff_table is not None:
        entry = coeff_table.get(TEMP_CAL_COEFF_FIELD)
        if entry is not None and entry.dtype == DType.U8 and entry.raw.nbytes:
            if entry.raw.nbytes % 4 == 0:
                cal["coefficients"] = [
                    float(x) for x in np.frombuffer(entry.raw, dtype="<f4")
                ]
            else:
                logger.debug(f"Invalid coefficient array length: {entry.raw.nbytes}")

    fixpoints = _fixpoint_rows(
        doc, FIXPOINT_FIELDS, TEMP_FIXPOINT_REQUIRES, TEMP_FIXPOINT_EXCLUDES
    )
    if fixpoints:
        cal["fixpoints"] = fixpoints  # type: ignore[typeddict-item]

    record = _find_record_table(doc, TEMP_CAL_RECORD_TYPE)
    if record is not None:
        table, path = record
        cal["record_path"] = path
        cal.update(_extract_provenance(table))  # type: ignore[typeddict-item]
    if cal:
        metadata["temperature_calibration"] = cal


def extract_sensitivity_calibration(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Sensitivity fixpoints and es3 provenance (traceability/QA only).

    The fixpoints are the enthalpy standards behind ``calibration_constants``
    p0-p5 (see :class:`~pyngb.constants.SensitivityFixpoint`); the constants
    themselves are extracted by :func:`extract_calibration_constants`.
    """
    sensitivity: SensitivityCalibration = {}

    fixpoints = _fixpoint_rows(
        doc, SENS_FIXPOINT_FIELDS, SENS_FIXPOINT_REQUIRES, SENS_FIXPOINT_EXCLUDES
    )
    if fixpoints:
        sensitivity["fixpoints"] = fixpoints  # type: ignore[typeddict-item]

    record = _find_record_table(doc, SENS_CAL_RECORD_TYPE)
    if record is not None:
        table, path = record
        sensitivity["record_path"] = path
        sensitivity.update(_extract_provenance(table))  # type: ignore[typeddict-item]
    if sensitivity:
        metadata["sensitivity_calibration"] = sensitivity


# -- Dilatometer expansion standard ---------------------------------------------------------


def _decode_expansion_curve(raw: bytes) -> ExpansionCurve | None:
    """``u16 byte_length, u16 n, n x (f32 T, f32 dL/L0)`` -> parallel lists."""
    if len(raw) < 4:
        return None
    byte_length, count = struct.unpack_from("<HH", raw, 0)
    if count == 0 or 4 + 8 * count > len(raw):
        logger.debug(
            f"expansion curve declares {count} points in {len(raw)} bytes; ignored"
        )
        return None
    if byte_length != len(raw):
        logger.debug(f"expansion curve byte length {byte_length} != payload {len(raw)}")
    points = np.frombuffer(raw, dtype="<f4", count=2 * count, offset=4).reshape(-1, 2)
    return {
        "temperature_c": [float(t) for t in points[:, 0]],
        "expansion": [float(e) for e in points[:, 1]],
    }


def extract_expansion_standard(doc: NGBDocument, metadata: FileMetadata) -> None:
    """The reference-material record and its literature expansion curve.

    Dilatometer files only. The record (name, source, validity range,
    provenance) is the first EXPANSION_STANDARD_TYPE table; the curve is the
    byte array of the first EXPANSION_CURVE_TYPE table carrying one. The
    stream holds nested copies of both (identical curves; records differing
    only in path and date), and first match wins.
    """
    standard: ExpansionStandard = {}
    table = doc.first(_STREAM, type_ref=EXPANSION_STANDARD_TYPE)
    if table is not None:
        for name, field_id in EXPANSION_STANDARD_FIELDS.items():
            value = table.value(field_id)
            if name == "date":
                if isinstance(value, int) and value > 0:
                    standard["date"] = datetime.fromtimestamp(
                        value, tz=timezone.utc
                    ).isoformat()
            elif name in ("temperature_min", "temperature_max"):
                if (numeric := _numeric(value)) is not None:
                    standard[name] = numeric  # type: ignore[literal-required]
            elif isinstance(value, str) and value.strip():
                standard[name] = value.strip()  # type: ignore[literal-required]

    curve_table = doc.first(
        _STREAM, type_ref=EXPANSION_CURVE_TYPE, with_fields=(EXPANSION_CURVE_FIELD,)
    )
    if curve_table is not None:
        entry = curve_table.get(EXPANSION_CURVE_FIELD)
        if entry is not None and entry.mode is Mode.ARRAY and entry.dtype == DType.U8:
            curve = _decode_expansion_curve(bytes(entry.raw))
            if curve is not None:
                standard["curve"] = curve

    if standard:
        metadata["expansion_standard"] = standard


def extract_sample_geometry(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Dilatometer sample diameter and cross-section, for a real sample only.

    The geometry table is written for every run, but a blank correction
    (no sample: ``sample_length`` absent) can carry stale values left in the
    Proteus form, so the keys are emitted only alongside a sample length.
    """
    if "sample_length" not in metadata:
        return
    table = doc.first(
        _STREAM,
        category=SAMPLE_GEOMETRY_CATEGORY,
        with_fields=tuple(SAMPLE_GEOMETRY_FIELDS.values()),
    )
    if table is None:
        return
    for key, field_id in SAMPLE_GEOMETRY_FIELDS.items():
        value = _numeric(table.value(field_id))
        if value is not None and value > 0:
            metadata[key] = value  # type: ignore[literal-required]


def embedded_correction_sample_length(doc: NGBDocument) -> float | None:
    """The initial sample length (mm) recorded for an embedded correction run.

    File-level metadata reports the sample's length; this returns the one in
    the embedded correction's own descriptor, or None without an embedded
    correction. 0.0 means the correction was measured blank.
    """
    embedded = _embedded_tables(doc, {EMBEDDED_CORRECTION_CATEGORY})
    for table in doc.find(
        _STREAM, type_ref=SAMPLE_TABLE_TYPE, with_fields=(SAMPLE_LENGTH_FIELD,)
    ):
        if table.index in embedded:
            return _numeric(table.value(SAMPLE_LENGTH_FIELD))
    return None


# -- Instrument and measurement kind ---------------------------------------------------------


def extract_instrument_model(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Model string from the first instrument table carrying a non-empty one."""
    for table in doc.find(_STREAM, type_ref=INSTRUMENT_TABLE_TYPE):
        value = table.value(INSTRUMENT_MODEL_FIELD)
        if isinstance(value, str) and value.strip():
            metadata["instrument_model"] = value.strip()
            return


def extract_measurement_type(doc: NGBDocument, metadata: FileMetadata) -> None:
    """sample / correction / sample_correction, from the measurement definition."""
    table = doc.first(
        _STREAM,
        category=CORRECTION_LINK_CATEGORY,
        with_fields=(MEASUREMENT_TYPE_FIELD,),
    )
    if table is None:
        return
    code = table.value(MEASUREMENT_TYPE_FIELD)
    kind = MEASUREMENT_TYPES.get(code) if isinstance(code, int) else None
    if kind is None:
        logger.warning(f"unknown measurement type code {code!r}")
        return
    metadata["measurement_type"] = kind


def extract_channel_ranges(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Measuring ranges of the primary channels, from the channel-config tables.

    One CHANNEL_CONFIG_TYPE table per stream-2 channel, categorised like the
    channel's header, so the column name resolves through the same map as
    the data; only the channels in CHANNEL_RANGE_KEYS are surfaced.
    """
    for table in doc.find(_STREAM, type_ref=CHANNEL_CONFIG_TYPE):
        key = CHANNEL_RANGE_KEYS.get(channel_name(table.category))
        if key is None or key in metadata:
            continue
        entry = table.get(CHANNEL_RANGE_FIELD)
        if entry is None or entry.dtype != DType.F32:
            continue
        value = _numeric(entry.value)
        if value is not None and value > 0:
            metadata[key] = value  # type: ignore[literal-required]


# -- Run environment -----------------------------------------------------------------------


def _main_document_start(doc: NGBDocument) -> int:
    """Table index where stream 1's main metadata document begins.

    Stream 1 opens with a calibration-context block — provenance snapshots
    of the calibration/correction files the run references — and the run's
    own metadata document starts at the first section-prologue table.
    Returns 0 when no prologue exists, so callers degrade to whole-stream
    scans on files without the block structure.
    """
    for table in doc.tables_of(_STREAM):
        if table.type_ref == _PROLOGUE_TYPE:
            return table.index
    return 0


def extract_run_environment(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Timezone snapshot and the linked correction file.

    Timezone tables occur many times per stream: every embedded calibration
    or correction reference carries a snapshot from when THAT file was
    measured (NETZSCH factory calibrations show up as German-timezone
    entries worldwide). The run's own snapshot is the first one inside the
    main metadata document — a calibration measured under a different DST
    state than the run makes the first-in-stream table wrong.
    """
    start = _main_document_start(doc)
    tz_table = next(
        (
            table
            for table in doc.by_category(_STREAM, TIMEZONE_CATEGORY)
            if table.index >= start
        ),
        None,
    ) or doc.first(_STREAM, category=TIMEZONE_CATEGORY)
    if tz_table is not None:
        name = tz_table.value(TIMEZONE_FIELDS["name"])
        if isinstance(name, str) and name.strip():
            metadata["timezone"] = name.strip()
        bias = tz_table.value(TIMEZONE_FIELDS["bias"])
        if isinstance(bias, int):
            # Windows convention: UTC = local + bias, so the offset is -bias;
            # when daylight time is active the DST bias applies on top.
            offset = -bias
            dst_bias = tz_table.value(TIMEZONE_FIELDS["dst_bias"])
            if tz_table.value(TIMEZONE_FIELDS["state"]) == 2 and isinstance(
                dst_bias, int
            ):
                offset -= dst_bias
            metadata["utc_offset_minutes"] = offset

    link_table = doc.first(
        _STREAM, category=CORRECTION_LINK_CATEGORY, with_fields=(CORRECTION_LINK_FIELD,)
    )
    if link_table is not None:
        value = link_table.value(CORRECTION_LINK_FIELD)
        if isinstance(value, str) and value.strip():
            metadata["correction_file_path"] = value.strip()


# -- Application / license ---------------------------------------------------------------------


def extract_app_license(doc: NGBDocument, metadata: FileMetadata) -> None:
    """Version banner and license block from the 0x0300 table's strings."""
    strings = [
        text
        for table in doc.by_category(_STREAM, APP_LICENSE_CATEGORY)
        for text in table.strings()
    ]
    if not strings:
        # Fallback: the category assumption failed; apply the same selection
        # rules over every stream-1 string field.
        strings = [text for table in doc.tables_of(_STREAM) for text in table.strings()]
    if not strings:
        return

    app = next((s for s in strings if _VERSION_RE.match(s)), None)
    if app and "application_version" not in metadata:
        metadata["application_version"] = app

    license_candidates = [
        s for s in strings if "\n" in s and not s.lstrip().startswith("Version")
    ]
    if license_candidates and "licensed_to" not in metadata:
        metadata["licensed_to"] = max(license_candidates, key=len)


# -- Entry point ---------------------------------------------------------------------------------

_EXTRACTORS: tuple[Callable[[NGBDocument, FileMetadata], None], ...] = (
    extract_masses,
    extract_sample_geometry,
    extract_temperature_program,
    extract_pid,
    extract_mfc,
    extract_force_setpoint,
    extract_calibration_constants,
    extract_temperature_calibration,
    extract_sensitivity_calibration,
    extract_expansion_standard,
    extract_run_environment,
    extract_app_license,
    extract_instrument_model,
    extract_measurement_type,
    extract_channel_ranges,
)


def _embedded_tables(doc: NGBDocument, categories: Container[int]) -> set[int]:
    """Indices of the stream-1 tables inside documents of ``categories``."""
    found: set[int] = set()
    for table in doc.tables_of(_STREAM):  # parents precede their children
        if table.category in categories or table.parent in found:
            found.add(table.index)
    return found


def _sample_metadata_view(doc: NGBDocument) -> NGBDocument:
    """The document without the measurements embedded in its stream 1.

    The top level of stream 1 describes the run itself. An embedded
    correction ("Sample + Correction" files) and the method a run was
    started from are complete measurement documents of their own, nested
    one level down and stored before or after the run's tables. Leaving
    them out means every extraction rule sees one measurement.
    """
    embedded = _embedded_tables(
        doc, {EMBEDDED_CORRECTION_CATEGORY, EMBEDDED_METHOD_CATEGORY}
    )
    if not embedded:
        return doc
    kept = [t for t in doc.tables_of(_STREAM) if t.index not in embedded]
    # Rules address neighbors by index, so the view is renumbered.
    position = {table.index: i for i, table in enumerate(kept)}
    return NGBDocument(
        streams=doc.streams,
        tables={
            **doc.tables,
            _STREAM: tuple(
                replace(
                    table,
                    index=i,
                    parent=None if table.parent is None else position[table.parent],
                )
                for i, table in enumerate(kept)
            ),
        },
        spans=doc.spans,
        orphans=doc.orphans,
    )


def build_metadata(doc: NGBDocument) -> FileMetadata:
    """Extract all file metadata from a parsed document (stream 1 only).

    Metadata is file-level and describes the sample measurement: on "Sample
    + Correction" files and runs started from a method, the embedded
    documents are excluded (see :func:`_sample_metadata_view`); the correction itself is
    identified by the ``correction_file_path`` key.

    Never raises for missing or malformed metadata: every FileMetadata field
    is optional by contract, so each extraction rule that fails logs a
    warning and the rest proceed. (``file_hash`` is not set here — the API
    loaders add it, since it hashes the file, not the document.)
    """
    doc = _sample_metadata_view(doc)
    metadata: FileMetadata = {}
    _apply_field_map(doc, metadata)
    for extractor in _EXTRACTORS:
        try:
            extractor(doc, metadata)
        except Exception as e:
            logger.warning(f"{extractor.__name__} failed: {e}")
    return metadata
