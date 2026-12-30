"""Governança: cria a função de máscara dos dados pessoais do cadastro.

O pipeline não pode criar funções do Unity Catalog, só usá-las. Por isso esta tarefa do
job (entry point ``governanca``) roda antes dele.
"""

from __future__ import annotations

import argparse
import re

FUNCAO_MASCARA = "mascara_dado_pessoal"
VALOR_MASCARADO = "***"

_NOME = re.compile(r"\w+")
_GRUPO = re.compile(r"[\w .@-]+")


def mask_function_name(catalog: str, schema: str) -> str:
    for nome in (catalog, schema):
        if not _NOME.fullmatch(nome):
            raise ValueError(f"nome inválido: {nome!r}")
    return f"{catalog}.{schema}.{FUNCAO_MASCARA}"


def mask_function_sql(catalog: str, schema: str, group: str) -> str:
    """SQL da função: só o grupo da conta vê o valor; se o grupo não existe, ninguém vê."""
    if not _GRUPO.fullmatch(group):
        raise ValueError(f"grupo inválido: {group!r}")
    return (
        f"CREATE OR REPLACE FUNCTION {mask_function_name(catalog, schema)}(valor STRING)\n"
        "RETURNS STRING\n"
        "COMMENT 'Mostra o dado pessoal só para o grupo autorizado.'\n"
        f"RETURN CASE WHEN valor IS NULL OR is_account_group_member('{group}') THEN valor "
        f"ELSE '{VALOR_MASCARADO}' END"
    )


def main(argv: list[str] | None = None) -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalogo", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--grupo", required=True, help="grupo da conta que vê os valores reais")
    args = parser.parse_args(argv)
    SparkSession.builder.getOrCreate().sql(
        mask_function_sql(args.catalogo, args.schema, args.grupo)
    )
    print(f"função {mask_function_name(args.catalogo, args.schema)} atualizada")
