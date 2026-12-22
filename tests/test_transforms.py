"""Testes das transformações Spark. Precisam de Java; sem Java são pulados (rodam no CI)."""

import shutil
from datetime import date
from decimal import Decimal

import pytest

pyspark = pytest.importorskip("pyspark")
if not shutil.which("java"):
    pytest.skip("Java não encontrado: testes Spark rodam no CI", allow_module_level=True)

from pyspark.sql import Row, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from cvm_lakehouse.schemas import BALANCO_COLS, RESULTADO_COLS  # noqa: E402
from cvm_lakehouse.transforms import (  # noqa: E402
    credit_ratios,
    normalize_statements,
    pivot_fundamentals,
    source_metadata,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("testes-cvm")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


META = {"tipo_doc": "DFP", "demonstracao": "BPA", "escopo": "con", "snapshot": date(2026, 12, 21),
        "_arquivo_origem": "f.csv"}


def _raw(spark, cols, rows):
    data = [dict(zip(cols, r, strict=True)) | META for r in rows]
    return spark.createDataFrame([Row(**d) for d in data])


def test_source_metadata_extrai_do_caminho(spark):
    path = "/Volumes/c/landing/cvm/itr/resultado/ano=2025/snapshot=2026-12-21/itr_cia_aberta_DFC_MI_ind_2025.csv"
    row = spark.createDataFrame([(path,)], ["p"]).select(*source_metadata(F.col("p"))).first()
    assert row.asDict() == {
        "tipo_doc": "ITR", "demonstracao": "DFC_MI", "escopo": "ind", "snapshot": date(2026, 12, 21),
    }


def test_normalize_aplica_escala_e_ordem(spark):
    rows = [
        ["00.000.000/0001-91", "2024-12-31", "2", "BANCO X", "001023", "g", "REAL", "MIL",
         "ÚLTIMO", "2024-12-31", "1", "Ativo Total", "1234.5000000000", "S"],
        ["00.000.000/0001-91", "2024-12-31", "2", "BANCO X", "001023", "g", "REAL", "UNIDADE",
         "PENÚLTIMO", "2023-12-31", "1", "Ativo Total", "99.0", "N"],
    ]
    out = normalize_statements(_raw(spark, BALANCO_COLS, rows)).orderBy("dt_fim_exerc").collect()
    assert [r.ordem_exerc for r in out] == ["PENULTIMO", "ULTIMO"]
    assert out[1].valor_brl == Decimal("1234500.00")
    assert out[0].valor_brl == Decimal("99.00")
    assert out[1].periodo == "|2024-12-31"
    assert out[1].dt_ini_exerc is None and out[1].versao == 2 and out[1].cd_cvm == 1023
    assert out[1].conta_fixa is True


def test_normalize_resultado_tem_periodo_com_inicio(spark):
    rows = [["11.111.111/0001-11", "2024-12-31", "1", "EMP", "1", "g", "REAL", "MIL", "ÚLTIMO",
             "2024-01-01", "2024-12-31", "3.01", "Receita", "10", "S"]]
    out = normalize_statements(_raw(spark, RESULTADO_COLS, rows)).first()
    assert out.periodo == "2024-01-01|2024-12-31"


def _stmt(cnpj, ano, conta, valor, ds="x", dt_ini=None, tipo="DFP", escopo="con"):
    return Row(cnpj=cnpj, cd_cvm=1, denominacao="EMP", tipo_doc=tipo, escopo=escopo,
               dt_fim_exerc=date(ano, 12, 31), dt_ini_exerc=dt_ini, cd_conta=conta,
               ds_conta=ds, valor_brl=Decimal(valor))


def test_pivot_e_indicadores(spark):
    c = "11.111.111/0001-11"
    rows = []
    for ano, receita in ((2023, "1000"), (2024, "1200")):
        rows += [
            _stmt(c, ano, "1", "5000"),
            _stmt(c, ano, "1.01", "2000"),
            _stmt(c, ano, "1.01.01", "300"),
            _stmt(c, ano, "2.01", "1000", ds="Passivo Circulante"),
            _stmt(c, ano, "2.01.04", "400"),
            _stmt(c, ano, "2.02.01", "600"),
            _stmt(c, ano, "2.03", "2500"),
            _stmt(c, ano, "3.01", receita, dt_ini=date(ano, 1, 1)),
            _stmt(c, ano, "3.05", "200", dt_ini=date(ano, 1, 1)),
            _stmt(c, ano, "3.11", "100", dt_ini=date(ano, 1, 1)),
        ]
    # ruído que deve ser ignorado: ITR, individual e DRE de período parcial
    rows += [
        _stmt(c, 2024, "3.01", "999", dt_ini=date(2024, 1, 1), tipo="ITR"),
        _stmt(c, 2024, "3.01", "999", dt_ini=date(2024, 1, 1), escopo="ind"),
        _stmt(c, 2024, "3.01", "999", dt_ini=date(2024, 10, 1)),
    ]
    # banco: modelo diferente, fica fora dos indicadores
    b = "00.000.000/0001-91"
    rows += [_stmt(b, 2024, "2.01", "1", ds="Passivos Financeiros ao Valor Justo")]

    fund = pivot_fundamentals(spark.createDataFrame(rows))
    assert fund.count() == 3
    r24 = fund.where((F.col("cnpj") == c) & (F.col("ano") == 2024)).first()
    assert r24.receita_liquida == Decimal("1200.00") and r24.modelo_empresas is True

    ind = credit_ratios(fund).orderBy("ano").collect()
    assert [r.cnpj for r in ind] == [c, c]
    i23, i24 = ind
    assert i24.divida_bruta == Decimal("1000.00")
    assert i24.divida_liquida == Decimal("700.00")
    assert i24.liquidez_corrente == pytest.approx(2.0)
    assert i24.margem_ebit == pytest.approx(200 / 1200)
    assert i24.roe == pytest.approx(100 / 2500)
    assert i24.divida_liquida_ebit == pytest.approx(700 / 200)
    assert i24.crescimento_receita == pytest.approx(0.2)
    assert i23.crescimento_receita is None
    assert i24.pl_negativo is False
