"""Camada ouro: visões materializadas prontas para análise e para o modelo de crédito."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from cvm_lakehouse.transforms import credit_ratios, pivot_fundamentals

spark = SparkSession.getActiveSession()

CATALOG = spark.conf.get("cvm.catalog")
SILVER = f"{CATALOG}.{spark.conf.get('cvm.schema_silver')}"
GOLD = f"{CATALOG}.{spark.conf.get('cvm.schema_gold')}"


@dp.materialized_view(
    name=f"{GOLD}.fundamentos_anuais",
    comment="Contas-chave por companhia e exercício (DFP consolidada, em reais).",
    cluster_by=["cnpj"],
    table_properties={"camada": "ouro"},
)
@dp.expect("ativo_total_positivo", "ativo_total > 0")
def fundamentos_anuais():
    return pivot_fundamentals(spark.read.table(f"{SILVER}.demonstracoes"))


@dp.materialized_view(
    name=f"{GOLD}.indicadores_credito",
    comment=(
        "Indicadores de crédito por companhia e exercício, empresas não financeiras, "
        "com setor e situação atuais do cadastro."
    ),
    cluster_by=["cnpj"],
    table_properties={"camada": "ouro"},
)
@dp.expect("liquidez_nao_negativa", "liquidez_corrente IS NULL OR liquidez_corrente >= 0")
def indicadores_credito():
    fundamentos = spark.read.table(f"{GOLD}.fundamentos_anuais")
    cadastro_atual = (
        spark.read.table(f"{SILVER}.companhias")
        .where(F.col("__END_AT").isNull())
        .select("cnpj", "setor_atividade", "situacao", "situacao_emissor", "categoria_registro")
    )
    return credit_ratios(fundamentos).join(cadastro_atual, "cnpj", "left")
