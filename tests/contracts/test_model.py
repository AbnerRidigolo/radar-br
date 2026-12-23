"""Caracterização de radar.contracts.model: contrato, expectations e serialização."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from radar.contracts.model import ColType, Column, DataContract, QualityRule, load_contract
from radar.settings import Settings


@pytest.fixture
def bcb_contract(settings: Settings) -> DataContract:
    return load_contract(settings.contracts_dir / "bcb_sgs.observacoes.yaml")


def _contract(**overrides: object) -> DataContract:
    base: dict[str, object] = {
        "id": "a.b",
        "version": "1.0.0",
        "owner": "time",
        "description": "Descrição",
        "primary_key": ["x"],
        "columns": [Column(name="x", type=ColType.INT, description="chave")],
    }
    return DataContract.model_validate(base | overrides)


def test_pk_must_reference_existing_column():
    with pytest.raises(ValidationError, match="primary_key"):
        DataContract(
            id="a.b",
            version="1.0.0",
            owner="o",
            description="d",
            primary_key=["x"],
            columns=[Column(name="y", type=ColType.INT, description="")],
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [("id", "sem_ponto"), ("id", "A.b"), ("version", "1.0"), ("version", "v1.0.0")],
)
def test_id_and_version_formats_are_enforced(field, value):
    with pytest.raises(ValidationError, match=field):
        _contract(**{field: value})


def test_drop_expectations_include_pk_not_null(bcb_contract):
    exp = bcb_contract.expectations("drop")
    assert exp["pk_series_id_not_null"] == "series_id IS NOT NULL"
    assert "value_is_numeric" in exp


def test_non_drop_expectations_only_have_rules_of_that_action(bcb_contract):
    assert set(bcb_contract.expectations("warn")) == {"selic_in_range"}
    assert bcb_contract.expectations("fail") == {}


def test_explicit_pk_rule_wins_over_generated_one():
    rule = QualityRule(name="pk_x_not_null", expression="x > 0")
    assert _contract(quality=[rule]).expectations("drop") == {"pk_x_not_null": "x > 0"}


def test_source_entity_and_column_lookup(bcb_contract):
    assert (bcb_contract.source, bcb_contract.entity) == ("bcb_sgs", "observacoes")
    column = bcb_contract.column("ref_date")
    assert column is not None
    assert column.type is ColType.DATE
    assert bcb_contract.column("inexistente") is None


def test_to_markdown_full_document():
    contract = _contract(
        source_url="https://exemplo.gov.br",
        quality=[
            QualityRule(name="x_positivo", expression="x > 0"),
            QualityRule(name="x_pequeno", expression="x < 9", action="warn"),
        ],
    )
    assert contract.to_markdown() == (
        "# a.b (v1.0.0)\n"
        "Descrição\n"
        "Dono: time. Chave: x.\n"
        "Fonte: https://exemplo.gov.br\n"
        "\n"
        "| coluna | tipo | descrição |\n"
        "|---|---|---|\n"
        "| x | int | chave |\n"
        "\n"
        "Regras de qualidade: x_positivo: x > 0; x_pequeno: x < 9"
    )


def test_to_markdown_omits_empty_sections():
    markdown = _contract().to_markdown()
    assert "Fonte:" not in markdown
    assert "Regras de qualidade" not in markdown


def test_yaml_round_trip(bcb_contract, tmp_path: Path):
    text = bcb_contract.to_yaml()
    path = tmp_path / "contract.yaml"
    path.write_text(text, encoding="utf-8")
    assert load_contract(path) == bcb_contract
    assert list(yaml.safe_load(text))[:2] == ["id", "version"]  # mantém a ordem do modelo
    assert "Observações" in text  # acentos legíveis, sem escape
