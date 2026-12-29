"""Camada prata: tipagem, expectativas de qualidade e CDC.

- ``demonstracoes``: AUTO CDC tipo 1. Fica a entrega mais recente de cada conta e
  período, o que trata reapresentações e versões refeitas pela companhia.
- ``contas_conflitantes``: contas que a mesma entrega traz com valores diferentes.
- ``companhias``: AUTO CDC tipo 2 (histórico) a partir do snapshot mais recente do
  cadastro, com uma linha por CNPJ e sem as colunas de dados pessoais.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from cvm_lakehouse.schemas import CADASTRO_COLS, CADASTRO_COLS_PESSOAIS
from cvm_lakehouse.transforms import (
    CDC_KEYS,
    cdc_sequence,
    find_conflicts,
    latest_cadastro,
    normalize_statements,
)

spark = SparkSession.getActiveSession()

CATALOG = spark.conf.get("cvm.catalog")
BRONZE = f"{CATALOG}.{spark.conf.get('cvm.schema_bronze')}"
SILVER = f"{CATALOG}.{spark.conf.get('cvm.schema_silver')}"

CNPJ_FORMATO = "cnpj RLIKE '^[0-9]{2}[.][0-9]{3}[.][0-9]{3}/[0-9]{4}-[0-9]{2}$'"


@dp.temporary_view(name="demonstracoes_normalizadas")
@dp.expect_all_or_drop(
    {
        "cnpj_formato_valido": CNPJ_FORMATO,
        "valor_presente": "valor_brl IS NOT NULL",
        "fim_exercicio_presente": "dt_fim_exerc IS NOT NULL",
        "conta_presente": "cd_conta IS NOT NULL",
    }
)
@dp.expect_all(
    {
        "ordem_exercicio_conhecida": "ordem_exerc IS NOT NULL",
        "tipo_doc_conhecido": "tipo_doc IN ('DFP', 'ITR')",
        "escopo_conhecido": "escopo IN ('con', 'ind')",
    }
)
def demonstracoes_normalizadas():
    balanco = normalize_statements(spark.readStream.table(f"{BRONZE}.balanco"))
    resultado = normalize_statements(spark.readStream.table(f"{BRONZE}.resultado"))
    return balanco.unionByName(resultado)


dp.create_streaming_table(
    name=f"{SILVER}.demonstracoes",
    comment="Demonstrações tipadas, em reais, com a entrega mais recente por conta e período.",
    cluster_by=["cnpj", "dt_fim_exerc"],
    table_properties={"camada": "prata"},
)

dp.create_auto_cdc_flow(
    target=f"{SILVER}.demonstracoes",
    source="demonstracoes_normalizadas",
    keys=CDC_KEYS,
    sequence_by=cdc_sequence(),
    stored_as_scd_type=1,
)


@dp.materialized_view(
    name=f"{SILVER}.contas_conflitantes",
    comment=(
        "Contas publicadas com mais de um valor na mesma entrega da CVM: menor, maior e o "
        "valor adotado em demonstracoes."
    ),
    table_properties={"camada": "prata"},
)
def contas_conflitantes():
    balanco = normalize_statements(spark.read.table(f"{BRONZE}.balanco"))
    resultado = normalize_statements(spark.read.table(f"{BRONZE}.resultado"))
    vigente = spark.read.table(f"{SILVER}.demonstracoes")
    return find_conflicts(balanco.unionByName(resultado), vigente)


_CADASTRO_PUBLICO = {
    "CNPJ_CIA": "cnpj",
    "CD_CVM": "cd_cvm",
    "DENOM_SOCIAL": "denominacao_social",
    "DENOM_COMERC": "denominacao_comercial",
    "SETOR_ATIV": "setor_atividade",
    "TP_MERC": "tipo_mercado",
    "CATEG_REG": "categoria_registro",
    "SIT": "situacao",
    "DT_INI_SIT": "dt_inicio_situacao",
    "SIT_EMISSOR": "situacao_emissor",
    "CONTROLE_ACIONARIO": "controle_acionario",
    "MUN": "municipio",
    "UF": "uf",
    "CNPJ_AUDITOR": "cnpj_auditor",
    "AUDITOR": "auditor",
    "DT_REG": "dt_registro",
    "DT_CANCEL": "dt_cancelamento",
    "MOTIVO_CANCEL": "motivo_cancelamento",
}
assert not set(_CADASTRO_PUBLICO) & set(CADASTRO_COLS_PESSOAIS)
assert set(_CADASTRO_PUBLICO) <= set(CADASTRO_COLS)


@dp.temporary_view(name="cadastro_publico")
@dp.expect_or_drop("cnpj_formato_valido", CNPJ_FORMATO)
def cadastro_publico():
    df = spark.read.table(f"{BRONZE}.cadastro")
    cols = [F.col(origem).alias(destino) for origem, destino in _CADASTRO_PUBLICO.items()]
    tipado = df.select(*cols, "snapshot").withColumns(
        {
            "cd_cvm": F.col("cd_cvm").cast("int"),
            "dt_registro": F.to_date("dt_registro"),
            "dt_cancelamento": F.to_date("dt_cancelamento"),
            "dt_inicio_situacao": F.to_date("dt_inicio_situacao"),
        }
    )
    return latest_cadastro(tipado)


dp.create_streaming_table(
    name=f"{SILVER}.companhias",
    comment="Cadastro de companhias com histórico (SCD tipo 2), sem dados pessoais.",
    table_properties={"camada": "prata"},
)

# O cadastro é uma foto completa, não um fluxo de mudanças: o AUTO CDC compara cada
# foto com o estado atual e abre uma nova versão só quando uma coluna rastreada muda.
dp.create_auto_cdc_from_snapshot_flow(
    target=f"{SILVER}.companhias",
    source="cadastro_publico",
    keys=["cnpj"],
    stored_as_scd_type=2,
    track_history_column_list=[
        "denominacao_social",
        "setor_atividade",
        "categoria_registro",
        "situacao",
        "situacao_emissor",
        "controle_acionario",
        "auditor",
    ],
)
