"""Layouts dos CSVs da CVM.

A camada bronze lê tudo como texto; a tipagem acontece na camada prata.
"""

from __future__ import annotations

from pyspark.sql.types import StringType, StructField, StructType

_HEAD = [
    "CNPJ_CIA", "DT_REFER", "VERSAO", "DENOM_CIA", "CD_CVM",
    "GRUPO_DFP", "MOEDA", "ESCALA_MOEDA", "ORDEM_EXERC",
]
_TAIL = ["CD_CONTA", "DS_CONTA", "VL_CONTA", "ST_CONTA_FIXA"]

BALANCO_COLS = [*_HEAD, "DT_FIM_EXERC", *_TAIL]
RESULTADO_COLS = [*_HEAD, "DT_INI_EXERC", "DT_FIM_EXERC", *_TAIL]
INDICE_COLS = [
    "CNPJ_CIA", "DT_REFER", "VERSAO", "DENOM_CIA", "CD_CVM",
    "CATEG_DOC", "ID_DOC", "DT_RECEB", "LINK_DOC",
]
CADASTRO_COLS = [
    "CNPJ_CIA", "DENOM_SOCIAL", "DENOM_COMERC", "DT_REG", "DT_CONST", "DT_CANCEL",
    "MOTIVO_CANCEL", "SIT", "DT_INI_SIT", "CD_CVM", "SETOR_ATIV", "TP_MERC", "CATEG_REG",
    "DT_INI_CATEG", "SIT_EMISSOR", "DT_INI_SIT_EMISSOR", "CONTROLE_ACIONARIO", "TP_ENDER",
    "LOGRADOURO", "COMPL", "BAIRRO", "MUN", "UF", "PAIS", "CEP", "DDD_TEL", "TEL", "DDD_FAX",
    "FAX", "EMAIL", "TP_RESP", "RESP", "DT_INI_RESP", "LOGRADOURO_RESP", "COMPL_RESP",
    "BAIRRO_RESP", "MUN_RESP", "UF_RESP", "PAIS_RESP", "CEP_RESP", "DDD_TEL_RESP", "TEL_RESP",
    "DDD_FAX_RESP", "FAX_RESP", "EMAIL_RESP", "CNPJ_AUDITOR", "AUDITOR",
]

# Colunas do cadastro que identificam pessoas físicas ou contatos diretos.
# Ficam só na camada bronze (acesso restrito) e não passam para a camada prata.
CADASTRO_COLS_PESSOAIS = [
    "DDD_TEL", "TEL", "DDD_FAX", "FAX", "EMAIL", "RESP", "DT_INI_RESP", "LOGRADOURO_RESP",
    "COMPL_RESP", "BAIRRO_RESP", "MUN_RESP", "UF_RESP", "PAIS_RESP", "CEP_RESP",
    "DDD_TEL_RESP", "TEL_RESP", "DDD_FAX_RESP", "FAX_RESP", "EMAIL_RESP",
]


def string_schema(columns: list[str]) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in columns])



def cadastro_ddl(mask_function: str) -> str:
    """Colunas da tabela bronze do cadastro, com a máscara nas que têm dados pessoais."""
    colunas = [
        f"{c} STRING MASK {mask_function}" if c in CADASTRO_COLS_PESSOAIS else f"{c} STRING"
        for c in CADASTRO_COLS
    ]
    return ",\n".join(
        [*colunas, "_arquivo_origem STRING", "_ingerido_em TIMESTAMP", "snapshot DATE"]
    )


BALANCO = string_schema(BALANCO_COLS)
RESULTADO = string_schema(RESULTADO_COLS)
INDICE = string_schema(INDICE_COLS)
CADASTRO = string_schema(CADASTRO_COLS)
