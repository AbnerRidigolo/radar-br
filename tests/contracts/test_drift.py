"""Caracterização de radar.contracts.drift: desvios entre registros e contrato."""

from __future__ import annotations

import pytest

from radar.contracts.drift import detect_drift, infer_type
from radar.contracts.model import ColType


def test_clean_records_have_no_drift(bcb_contract, bcb_records):
    assert not detect_drift(bcb_contract, bcb_records).has_drift


def test_new_column_is_additive(bcb_contract, bcb_records):
    r = detect_drift(bcb_contract, [{**x, "nova": 1} for x in bcb_records])
    assert r.new_columns == ["nova"] and not r.is_breaking


def test_type_change_is_breaking(bcb_contract, bcb_records):
    r = detect_drift(bcb_contract, [{**x, "ref_date": 20240101} for x in bcb_records])
    assert r.type_changes["ref_date"] == {"expected": "date", "observed": "bigint"}
    assert r.is_breaking


def test_meta_columns_are_ignored(bcb_contract, bcb_records):
    records = [{**x, "_run_id": "r", "_rescued_data": None} for x in bcb_records]
    assert not detect_drift(bcb_contract, records).has_drift


def test_duplicate_primary_keys_counted(bcb_contract, bcb_records):
    assert detect_drift(bcb_contract, bcb_records + bcb_records[:2]).duplicate_keys == 2


def test_allowed_values_violation(municipio_contract, municipio_records):
    bad = [{**municipio_records[0], "regiao_sigla": "XX"}]
    assert detect_drift(municipio_contract, bad).allowed_value_violations == {
        "regiao_sigla": ["XX"]
    }


def test_missing_required_column_is_breaking(bcb_contract, bcb_records):
    records = [{k: v for k, v in x.items() if k != "series_slug"} for x in bcb_records]
    r = detect_drift(bcb_contract, records)
    assert r.missing_columns == ["series_slug"] and r.is_breaking


def test_missing_nullable_column_is_not_drift(bcb_contract, bcb_records):
    records = [{k: v for k, v in x.items() if k != "value_raw"} for x in bcb_records]
    assert not detect_drift(bcb_contract, records).has_drift


def test_null_in_required_column_is_breaking(bcb_contract, bcb_records):
    r = detect_drift(bcb_contract, [{**bcb_records[0], "series_slug": None}, *bcb_records[1:]])
    assert r.null_violations == {"series_slug": 1} and r.is_breaking


def test_required_column_missing_in_some_records_is_null_violation(bcb_contract, bcb_records):
    partial = [{k: v for k, v in x.items() if k != "series_id"} for x in bcb_records[:2]]
    r = detect_drift(bcb_contract, partial + bcb_records[2:])
    assert r.null_violations["series_id"] == 2
    assert r.is_breaking


def test_null_in_nullable_column_is_not_drift(bcb_contract, bcb_records):
    records = [{**x, "value_raw": None} for x in bcb_records]
    assert not detect_drift(bcb_contract, records).has_drift


def test_summary_of_clean_records(bcb_contract, bcb_records):
    assert detect_drift(bcb_contract, bcb_records).summary() == "bcb_sgs.observacoes: OK (3 linhas)"


def test_summary_lists_every_structural_problem(bcb_contract):
    record = {"series_id": None, "ref_date": 20240101, "nova": 1}
    assert detect_drift(bcb_contract, [record, record]).summary() == (
        "bcb_sgs.observacoes: BREAKING; colunas novas=['nova']; "
        "colunas ausentes=['series_slug']; "
        "tipos={'ref_date': {'expected': 'date', 'observed': 'bigint'}}; "
        "nulos={'series_id': 2}; chaves duplicadas=1"
    )


def test_summary_lists_allowed_value_violations(municipio_contract, municipio_records):
    bad = [{**municipio_records[0], "regiao_sigla": "XX"}]
    assert detect_drift(municipio_contract, bad).summary() == (
        "ibge.municipios: aditivo; valores fora do domínio={'regiao_sigla': ['XX']}"
    )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        (True, ColType.BOOLEAN),
        (1, ColType.BIGINT),
        (1.5, ColType.DOUBLE),
        ("2024-01-01", ColType.DATE),
        ("2024-01-01T10:00:00", ColType.TIMESTAMP),
        ("11.75", ColType.STRING),
        ([1], ColType.STRING),
    ],
)
def test_infer_type(value, expected):
    assert infer_type(value) is expected
