import pytest

from cvm_lakehouse.governance import mask_function_sql


def test_funcao_libera_so_o_grupo_informado():
    sql = mask_function_sql("cvm_dev", "bronze", "cvm_dados_pessoais")
    assert "FUNCTION cvm_dev.bronze.mascara_dado_pessoal(valor STRING)" in sql
    assert "is_account_group_member('cvm_dados_pessoais')" in sql
    assert "ELSE '***'" in sql


@pytest.mark.parametrize("args", [("c", "s", "g') OR (true"), ("c", "s", ""), ("c.x", "s", "g")])
def test_nomes_invalidos_sao_recusados(args):
    with pytest.raises(ValueError):
        mask_function_sql(*args)


def test_schema_do_cadastro_mascara_exatamente_as_colunas_pessoais():
    pytest.importorskip("pyspark")
    from cvm_lakehouse import schemas

    linhas = schemas.cadastro_ddl("c.s.f").split(",\n")
    mascaradas = [linha.split()[0] for linha in linhas if linha.endswith("MASK c.s.f")]
    assert mascaradas == schemas.CADASTRO_COLS_PESSOAIS
    assert [linha.split()[0] for linha in linhas] == [
        *schemas.CADASTRO_COLS, "_arquivo_origem", "_ingerido_em", "snapshot",
    ]
