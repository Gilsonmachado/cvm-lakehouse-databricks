import pytest

from cvm_lakehouse.sources import (
    Member,
    cadastro_dir,
    is_wanted,
    landing_dir,
    parse_member,
    parse_years,
    zip_url,
)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("dfp_cia_aberta_BPA_con_2024.csv", Member("DFP", "BPA", "con", 2024)),
        ("itr_cia_aberta_DFC_MI_ind_2025.csv", Member("ITR", "DFC_MI", "ind", 2025)),
        ("dfp_cia_aberta_2019.csv", Member("DFP", None, None, 2019)),
        ("pasta/dfp_cia_aberta_DRE_con_2010.csv", Member("DFP", "DRE", "con", 2010)),
    ],
)
def test_parse_member_reconhece_arquivos_da_cvm(name, expected):
    assert parse_member(name) == expected


@pytest.mark.parametrize(
    "name",
    [
        "dfp_cia_aberta_composicao_capital_2024.csv",
        "dfp_cia_aberta_parecer_2024.csv",
        "fre_cia_aberta_2024.csv",
        "dfp_cia_aberta_BPA_con_2024.zip",
    ],
)
def test_parse_member_ignora_fora_do_padrao(name):
    assert parse_member(name) is None


def test_is_wanted_filtra_demonstracoes_e_escopos():
    assert is_wanted(Member("DFP", None, None, 2024))
    assert is_wanted(Member("DFP", "BPP", "con", 2024))
    assert not is_wanted(Member("DFP", "DMPL", "con", 2024))
    assert not is_wanted(Member("DFP", "DRE", "ind", 2024), scopes=("con",))


def test_landing_dir_separa_familia_ano_e_snapshot():
    m = Member("ITR", "DRE", "con", 2025)
    assert landing_dir("/Volumes/c/landing/cvm/", m, "2026-12-21") == (
        "/Volumes/c/landing/cvm/itr/resultado/ano=2025/snapshot=2026-12-21"
    )
    indice = Member("DFP", None, None, 2024)
    assert landing_dir("/x", indice, "2026-01-05") == "/x/dfp/indice/ano=2024/snapshot=2026-01-05"
    assert cadastro_dir("/x", "2026-01-05") == "/x/cadastro/snapshot=2026-01-05"


def test_zip_url():
    assert zip_url("dfp", 2024) == (
        "https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/DFP/DADOS/dfp_cia_aberta_2024.zip"
    )
    with pytest.raises(ValueError):
        zip_url("FRE", 2024)


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ("2022-2024", [2022, 2023, 2024]),
        ("2024,2022", [2022, 2024]),
        ("2025-", [2025, 2026]),
        ("2020, 2021-2022", [2020, 2021, 2022]),
    ],
)
def test_parse_years(spec, expected):
    assert parse_years(spec, current_year=2026) == expected


@pytest.mark.parametrize("spec", ["", "2024-2020"])
def test_parse_years_invalido(spec):
    with pytest.raises(ValueError):
        parse_years(spec, current_year=2026)
