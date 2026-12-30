"""Camada bronze: CSVs da landing lidos com Auto Loader, sem transformação de conteúdo.

Lakeflow Declarative Pipelines (API ``pyspark.pipelines``; equivale ao antigo ``import dlt``).
Cada família de layout tem a própria tabela porque o leitor CSV com schema explícito
associa colunas por posição, e balanço e resultado têm colunas diferentes.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from cvm_lakehouse import schemas
from cvm_lakehouse.governance import mask_function_name
from cvm_lakehouse.transforms import snapshot_from_path, source_metadata

spark = SparkSession.getActiveSession()

CATALOG = spark.conf.get("cvm.catalog")
BRONZE = f"{CATALOG}.{spark.conf.get('cvm.schema_bronze')}"
LANDING = spark.conf.get("cvm.landing_path")


def read_landing(path_glob: str, schema: StructType) -> DataFrame:
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        # Confere o cabeçalho contra o schema: se a CVM mudar o layout, falha alto.
        .option("enforceSchema", "false")
        .schema(schema)
        .load(path_glob)
    )
    return stream.select(
        "*",
        F.col("_metadata.file_path").alias("_arquivo_origem"),
        F.current_timestamp().alias("_ingerido_em"),
    )


@dp.table(
    name=f"{BRONZE}.balanco",
    comment="BPA e BPP (DFP e ITR), como publicados pela CVM.",
    cluster_by=["CNPJ_CIA"],
    table_properties={"camada": "bronze"},
)
def balanco():
    df = read_landing(f"{LANDING}/*/balanco/*/*/*.csv", schemas.BALANCO)
    return df.select("*", *source_metadata(F.col("_arquivo_origem")))


@dp.table(
    name=f"{BRONZE}.resultado",
    comment="DRE e DFC pelo método indireto (DFP e ITR), como publicados pela CVM.",
    cluster_by=["CNPJ_CIA"],
    table_properties={"camada": "bronze"},
)
def resultado():
    df = read_landing(f"{LANDING}/*/resultado/*/*/*.csv", schemas.RESULTADO)
    return df.select("*", *source_metadata(F.col("_arquivo_origem")))


@dp.table(
    name=f"{BRONZE}.documentos",
    comment="Índice de entregas DFP/ITR: versão, data de recebimento e link do documento.",
    table_properties={"camada": "bronze"},
)
def documentos():
    df = read_landing(f"{LANDING}/*/indice/*/*/*.csv", schemas.INDICE)
    return df.select("*", snapshot_from_path(F.col("_arquivo_origem")).alias("snapshot"))


@dp.table(
    name=f"{BRONZE}.cadastro",
    comment=(
        "Cadastro de companhias abertas, um snapshot por mudança. Contém nomes e contatos "
        "de responsáveis, mascarados para quem não é do grupo autorizado; a camada prata "
        "remove essas colunas."
    ),
    schema=schemas.cadastro_ddl(
        mask_function_name(CATALOG, spark.conf.get("cvm.schema_bronze"))
    ),
    table_properties={"camada": "bronze", "contem_dados_pessoais": "true"},
)
def cadastro():
    df = read_landing(f"{LANDING}/cadastro/*/*.csv", schemas.CADASTRO)
    return df.select("*", snapshot_from_path(F.col("_arquivo_origem")).alias("snapshot"))
