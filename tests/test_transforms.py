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
    find_conflicts,
    flag_conflicts,
    latest_cadastro,
    normalize_statements,
    pivot_fundamentals,
    risk_panel,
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


EBIT = "Resultado Antes do Resultado Financeiro e dos Tributos"


def _stmt(cnpj, ano, conta, valor, ds="x", dt_ini=None, tipo="DFP", escopo="con"):
    return Row(cnpj=cnpj, cd_cvm=1, denominacao="EMP", tipo_doc=tipo, escopo=escopo,
               dt_fim_exerc=date(ano, 12, 31), dt_ini_exerc=dt_ini, cd_conta=conta,
               ds_conta=ds, valor_brl=Decimal(valor))


STMT_SCHEMA = (
    "cnpj string, cd_cvm int, denominacao string, tipo_doc string, escopo string, "
    "dt_fim_exerc date, dt_ini_exerc date, cd_conta string, ds_conta string, "
    "valor_brl decimal(38,2)"
)


def test_pivot_e_indicadores(spark):
    c = "11.111.111/0001-11"
    rows = []
    for ano, receita in ((2023, "1000"), (2024, "1200")):
        rows += [
            _stmt(c, ano, "1", "5000"),
            _stmt(c, ano, "1.01", "2000"),
            _stmt(c, ano, "1.01.01", "300"),
            _stmt(c, ano, "2.01", "1000", ds="Passivo Circulante"),
            _stmt(c, ano, "2.01.04", "400", ds="Empréstimos e Financiamentos"),
            _stmt(c, ano, "2.02.01", "600"),
            _stmt(c, ano, "2.03", "2500"),
            _stmt(c, ano, "3.01", receita, dt_ini=date(ano, 1, 1)),
            _stmt(c, ano, "3.05", "200", ds=EBIT, dt_ini=date(ano, 1, 1)),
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


def test_exercicio_fora_do_ano_calendario_tem_receita(spark):
    base = dict(cnpj="22.222.222/0001-22", cd_cvm=2, denominacao="AGRO", tipo_doc="DFP",
                escopo="con", dt_fim_exerc=date(2024, 6, 30), ds_conta="x")
    rows = [
        Row(**base, cd_conta="1", valor_brl=Decimal("10"), dt_ini_exerc=None),
        Row(**base, cd_conta="3.01", valor_brl=Decimal("7"), dt_ini_exerc=date(2023, 7, 1)),
        Row(**base, cd_conta="3.11", valor_brl=Decimal("9"), dt_ini_exerc=date(2024, 1, 1)),
    ]
    r = pivot_fundamentals(spark.createDataFrame(rows)).first()
    assert r.receita_liquida == Decimal("7")
    assert r.lucro_liquido is None  # período de 6 meses não é resultado anual


def _cad(cnpj, cd, sit, mercado, ini, snap=date(2026, 12, 23)):
    return Row(cnpj=cnpj, cd_cvm=cd, situacao=sit, tipo_mercado=mercado,
               dt_inicio_situacao=ini, snapshot=snap)


def test_latest_cadastro_escolhe_registro_ativo_e_ultimo_snapshot(spark):
    a, b = "33.333.333/0001-33", "44.444.444/0001-44"
    rows = [
        _cad(a, 9, "CANCELADA", "BOLSA", date(2025, 1, 1)),
        _cad(a, 5, "ATIVO", "BOLSA", date(2010, 1, 1)),
        _cad(a, 5, "ATIVO", "BALCÃO ORGANIZADO", date(2010, 1, 1)),
        _cad(b, 1, "CANCELADA", "BOLSA", date(2001, 1, 1)),
        _cad(b, 2, "CANCELADA", None, date(2015, 1, 1)),
        _cad(b, 3, "ATIVO", "BOLSA", date(2000, 1, 1), snap=date(2026, 12, 1)),
    ]
    out = {r.cnpj: r for r in latest_cadastro(spark.createDataFrame(rows)).collect()}
    assert len(out) == 2
    assert (out[a].cd_cvm, out[a].situacao) == (5, "ATIVO")
    assert out[a].tipo_mercado == "BALCÃO ORGANIZADO | BOLSA"
    assert (out[b].cd_cvm, out[b].situacao) == (2, "CANCELADA")


def test_seguradora_fica_fora_do_modelo_empresas(spark):
    s = "55.555.555/0001-55"
    rows = [
        _stmt(s, 2024, "2.01", "10", ds="Passivo Circulante"),
        _stmt(s, 2024, "2.01.04", "8", ds="Provisões Técnicas"),
        _stmt(s, 2024, "3.05", "1", ds="Outras Receitas e Despesas Operacionais",
              dt_ini=date(2024, 1, 1)),
    ]
    assert pivot_fundamentals(spark.createDataFrame(rows, STMT_SCHEMA)).first().modelo_empresas is False
    # sem DRE anual, as provisões técnicas bastam para reconhecer a seguradora
    assert pivot_fundamentals(spark.createDataFrame(rows[:2], STMT_SCHEMA)).first().modelo_empresas is False


def test_balanco_de_abertura_nao_e_exercicio(spark):
    rows = [_stmt("77.777.777/0001-77", 2024, "1", "10")]
    abertura = Row(**{**rows[0].asDict(), "dt_fim_exerc": date(2024, 1, 1)})
    out = pivot_fundamentals(spark.createDataFrame([*rows, abertura], STMT_SCHEMA)).collect()
    assert [r.dt_fim_exerc for r in out] == [date(2024, 12, 31)]


def test_crescimento_ignora_exercicios_sobrepostos(spark):
    def f(fim, receita):
        return Row(cnpj="66.666.666/0001-66", dt_fim_exerc=fim, ano=fim.year, modelo_empresas=True,
                   receita_liquida=Decimal(receita), lucro_liquido=Decimal(1), ebit=Decimal(1),
                   ativo_total=Decimal(1), ativo_circulante=Decimal(1), passivo_circulante=Decimal(1),
                   patrimonio_liquido=Decimal(1), caixa_equivalentes=Decimal(1),
                   emprestimos_cp=Decimal(1), emprestimos_lp=Decimal(1))
    # mudou o fechamento de dezembro para março
    rows = [f(date(2022, 12, 31), 100), f(date(2023, 3, 31), 110), f(date(2024, 3, 31), 121)]
    out = credit_ratios(spark.createDataFrame(rows)).orderBy("dt_fim_exerc").collect()
    assert [r.crescimento_receita for r in out[:2]] == [None, None]
    assert out[2].crescimento_receita == pytest.approx(0.1)


def test_conflitos_so_da_entrega_vigente_e_marcados_no_exercicio(spark):
    c = "88.888.888/0001-88"

    def linha(conta, valor, versao=1, ano=2024):
        base = _stmt(c, ano, conta, valor).asDict()
        return Row(**base, demonstracao="BPP", periodo=f"|{ano}-12-31", versao=versao,
                   dt_refer=date(ano, 12, 31), snapshot=date(2026, 12, 29))

    schema = STMT_SCHEMA + (
        ", demonstracao string, periodo string, versao int, dt_refer date, snapshot date"
    )
    norm = [
        linha("2.03", "5"), linha("2.03", "9"),  # conflito vigente
        linha("1", "7"), linha("1", "7"),  # repetida com o mesmo valor: não é conflito
        linha("2.01", "1"), linha("2.01", "2"), linha("2.01", "3", versao=2),  # corrigida depois
    ]
    vigente = spark.createDataFrame(
        [linha("2.03", "9"), linha("1", "7"), linha("2.01", "3", versao=2),
         linha("1", "6", ano=2023)], schema)

    conf = find_conflicts(spark.createDataFrame(norm, schema), vigente)
    r, = conf.collect()
    assert (r.cd_conta, r.menor_valor, r.maior_valor, r.valor_adotado) == ("2.03", 5, 9, 9)

    fund = flag_conflicts(pivot_fundamentals(vigente), conf)
    marcas = {x.ano: x.contas_em_conflito for x in fund.collect()}
    assert marcas == {2024: ["patrimonio_liquido"], 2023: []}


def test_painel_risco_usa_o_valor_da_epoca(spark):
    b = "99.999.999/0001-99"
    PL, LUCRO = "Patrimônio Líquido Consolidado", "Lucro ou Prejuízo Líquido Consolidado do Período"

    def linha(demo, conta, ds, valor, ano=2023, refer=2023, ordem="ULTIMO", versao=1):
        ini = date(ano, 1, 1) if demo in ("DRE", "DRA") else None
        return Row(cnpj=b, denominacao=f"BANCO {refer}", tipo_doc="DFP", demonstracao=demo,
                   escopo="con", dt_refer=date(refer, 12, 31), versao=versao, dt_ini_exerc=ini,
                   dt_fim_exerc=date(ano, 12, 31), ordem_exerc=ordem, cd_conta=conta, ds_conta=ds,
                   valor_brl=Decimal(valor), snapshot=date(2026, 12, 29))

    rows = [
        linha("BPA", "1", "Ativo Total", "90"),
        linha("BPA", "1", "Ativo Total", "100", versao=2),
        linha("BPA", "1", "Ativo Total", "70", refer=2024, ordem="PENULTIMO"),  # reapresentado
        linha("BPP", "2.07", PL, "30"),
        linha("DRE", "3.11", LUCRO, "-5"),
        linha("DRE", "3.11.01", "Atribuído a Sócios da Empresa Controladora", "-4"),
        linha("DRA", "4.01", "Lucro Líquido Consolidado do Período", "0"),
        linha("BPA", "1", "Ativo Total", "60", ano=2022, ordem="PENULTIMO"),  # sem entrega própria
        linha("DRE", "3.11", LUCRO, "7", ano=2022, ordem="PENULTIMO"),  # dois valores
        linha("DRE", "3.11", LUCRO, "-900", ano=2022, ordem="PENULTIMO"),
    ]
    schema = (
        "cnpj string, denominacao string, tipo_doc string, demonstracao string, escopo string, "
        "dt_refer date, versao int, dt_ini_exerc date, dt_fim_exerc date, ordem_exerc string, "
        "cd_conta string, ds_conta string, valor_brl decimal(38,2), snapshot date"
    )
    antes, atual = risk_panel(spark.createDataFrame(rows, schema)).orderBy("ano").collect()
    assert (atual.ativo_total, atual.patrimonio_liquido, atual.lucro_liquido) == (100, 30, -5)
    assert atual.passivo_total == 70 and atual.usa_reapresentacao is False
    assert (antes.ano, antes.ativo_total, antes.usa_reapresentacao) == (2022, 60, True)
    assert antes.lucro_liquido is None  # a entrega se contradiz e não há outra
