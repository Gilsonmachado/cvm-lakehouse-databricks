"""Transformações em PySpark, sem dependência do runtime de pipelines.

Ficam fora dos arquivos de pipeline para poderem ser testadas com pyspark local
(pytest no CI), sem precisar de um workspace Databricks.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from cvm_lakehouse.accounts import CONTAS_ANCORA, CONTAS_EMPRESAS

_SNAPSHOT_RE = r"snapshot=(\d{4}-\d{2}-\d{2})"
_FILE_RE = r"(dfp|itr)_cia_aberta_([A-Z][A-Z_]*?)_(con|ind)_(\d{4})\.csv$"


def source_metadata(path: Column) -> list[Column]:
    """Colunas derivadas do caminho do arquivo na landing."""
    return [
        F.upper(F.regexp_extract(path, _FILE_RE, 1)).alias("tipo_doc"),
        F.regexp_extract(path, _FILE_RE, 2).alias("demonstracao"),
        F.regexp_extract(path, _FILE_RE, 3).alias("escopo"),
        F.to_date(F.regexp_extract(path, _SNAPSHOT_RE, 1)).alias("snapshot"),
    ]


def snapshot_from_path(path: Column) -> Column:
    return F.to_date(F.regexp_extract(path, _SNAPSHOT_RE, 1))


def safe_div(num: Column, den: Column) -> Column:
    """Divisão que devolve nulo quando o denominador é nulo ou zero.

    Converte para double antes de dividir: a divisão entre decimais no Spark
    arredonda o resultado para 6 casas, o que distorce indicadores pequenos.
    """
    num, den = num.cast("double"), den.cast("double")
    return F.when(den.isNotNull() & (den != 0), num / den)


def normalize_statements(df: DataFrame) -> DataFrame:
    """Tipa e padroniza linhas de demonstrações (balanço ou resultado) vindas da camada bronze.

    - valores convertidos para reais (ESCALA_MOEDA = MIL multiplica por 1000);
    - ORDEM_EXERC sem acento (ULTIMO / PENULTIMO), imune a problemas de encoding;
    - ``periodo`` identifica o intervalo do exercício e entra na chave do CDC.
    """
    if "DT_INI_EXERC" not in df.columns:
        df = df.withColumn("DT_INI_EXERC", F.lit(None).cast("string"))

    escala = F.when(F.upper("ESCALA_MOEDA") == "MIL", F.lit(1000)).otherwise(F.lit(1))
    ordem = F.upper(F.col("ORDEM_EXERC"))
    dt_ini = F.to_date("DT_INI_EXERC")
    dt_fim = F.to_date("DT_FIM_EXERC")

    return df.select(
        F.col("CNPJ_CIA").alias("cnpj"),
        F.col("CD_CVM").cast("int").alias("cd_cvm"),
        F.col("DENOM_CIA").alias("denominacao"),
        "tipo_doc",
        "demonstracao",
        "escopo",
        F.to_date("DT_REFER").alias("dt_refer"),
        F.col("VERSAO").cast("int").alias("versao"),
        dt_ini.alias("dt_ini_exerc"),
        dt_fim.alias("dt_fim_exerc"),
        F.concat_ws("|", F.coalesce(dt_ini.cast("string"), F.lit("")), dt_fim.cast("string"))
        .alias("periodo"),
        F.when(ordem.startswith("PEN"), "PENULTIMO")
        .when(ordem.endswith("LTIMO"), "ULTIMO")
        .alias("ordem_exerc"),
        F.col("CD_CONTA").alias("cd_conta"),
        F.col("DS_CONTA").alias("ds_conta"),
        (F.col("VL_CONTA").cast("decimal(28,6)") * escala.cast("decimal(10,0)"))
        .cast("decimal(38,2)")
        .alias("valor_brl"),
        (F.col("ST_CONTA_FIXA") == "S").alias("conta_fixa"),
        "snapshot",
        "_arquivo_origem",
    )


CDC_KEYS = ["cnpj", "tipo_doc", "escopo", "demonstracao", "periodo", "cd_conta"]
"""Chave da camada prata: um valor por conta, período e demonstração.

A mesma chave aparece como ULTIMO no arquivo de um ano e como PENULTIMO no do ano
seguinte. O CDC fica com a entrega mais recente (dt_refer, versao, snapshot), ou
seja, com o valor reapresentado quando a companhia refaz o balanço.
"""


def cdc_sequence() -> Column:
    return F.struct("dt_refer", "versao", "snapshot")


def latest_cadastro(df: DataFrame) -> DataFrame:
    """Uma linha por CNPJ no snapshot mais recente do cadastro.

    A CVM repete o CNPJ quando a companhia tem mais de um mercado ou registro.
    Fica o registro ativo; em empate, a situação mais recente e o maior código CVM.
    Os mercados de todos os registros ativos (ou de todos, se nenhum está ativo)
    são reunidos em ``tipo_mercado``.
    """
    recente = df.withColumn("_ultimo", F.max("snapshot").over(Window.partitionBy()))
    recente = recente.where(F.col("snapshot") == F.col("_ultimo")).drop("_ultimo")

    ativo = F.coalesce(F.col("situacao") == "ATIVO", F.lit(False))
    por_cnpj = Window.partitionBy("cnpj")
    ordem = por_cnpj.orderBy(
        F.col("_ativo").desc(),
        F.col("dt_inicio_situacao").desc_nulls_last(),
        F.col("cd_cvm").desc_nulls_last(),
        F.col("tipo_mercado").asc_nulls_last(),
    )
    return (
        recente.withColumn("_ativo", ativo)
        .withColumn("_ordem", F.row_number().over(ordem))
        .withColumn("_tem_ativo", F.max("_ativo").over(por_cnpj))
        .withColumn(
            "_mercados",
            F.collect_set(
                F.when(F.col("_ativo") == F.col("_tem_ativo"), F.col("tipo_mercado"))
            ).over(por_cnpj),
        )
        .where(F.col("_ordem") == 1)
        .withColumn("tipo_mercado", F.array_join(F.array_sort("_mercados"), " | "))
        .drop("_ativo", "_ordem", "_tem_ativo", "_mercados")
    )


def find_conflicts(normalized: DataFrame, current: DataFrame) -> DataFrame:
    """Contas que a mesma entrega traz com valores diferentes.

    A CVM não indica qual valor vale, e o CDC fica com um deles. Só entram conflitos da
    entrega vigente na prata (``current``): se uma entrega posterior corrigiu a conta, o
    conflito deixou de importar.
    """
    entrega = [*CDC_KEYS, "dt_refer", "versao", "snapshot"]
    conflitos = (
        normalized.groupBy(*entrega)
        .agg(
            F.count_distinct("valor_brl").alias("valores_distintos"),
            F.min("valor_brl").alias("menor_valor"),
            F.max("valor_brl").alias("maior_valor"),
        )
        .where(F.col("valores_distintos") > 1)
    )
    vigente = current.select(
        *entrega,
        "denominacao",
        "ds_conta",
        "dt_ini_exerc",
        "dt_fim_exerc",
        F.col("valor_brl").alias("valor_adotado"),
    )
    return conflitos.join(vigente, entrega)


def _contas_do_exercicio(df: DataFrame) -> DataFrame:
    """Contas-chave da DFP consolidada em exercícios anuais."""
    return df.where(
        (F.col("tipo_doc") == "DFP")
        & (F.col("escopo") == "con")
        & F.col("cd_conta").isin(list(CONTAS_EMPRESAS))
        # balanço de abertura (1º de janeiro), publicado em reapresentações: não é exercício
        & (F.date_format("dt_fim_exerc", "MM-dd") != "01-01")
        # resultado anual pela duração, e não por começar em 1º de janeiro: algumas
        # companhias fecham o exercício em fevereiro, março ou junho
        & (F.col("dt_ini_exerc").isNull()
           | F.datediff("dt_fim_exerc", "dt_ini_exerc").between(350, 380))
    )


def flag_conflicts(fund: DataFrame, conflicts: DataFrame) -> DataFrame:
    """Acrescenta ``contas_em_conflito``: colunas do exercício com valor incerto na fonte."""
    nome = F.create_map(*[F.lit(x) for par in CONTAS_EMPRESAS.items() for x in par])
    por_exercicio = (
        _contas_do_exercicio(conflicts)
        .groupBy("cnpj", "dt_fim_exerc")
        .agg(F.array_sort(F.collect_set(nome[F.col("cd_conta")])).alias("contas_em_conflito"))
    )
    vazio = F.array().cast("array<string>")
    return fund.join(por_exercicio, ["cnpj", "dt_fim_exerc"], "left").withColumn(
        "contas_em_conflito", F.coalesce("contas_em_conflito", vazio)
    )


def pivot_fundamentals(statements: DataFrame) -> DataFrame:
    """Uma linha por companhia e fim de exercício (DFP consolidada), com as contas-chave.

    A chave é (cnpj, dt_fim_exerc): quem muda a data do exercício pode ter dois
    fechamentos no mesmo ano.

    Usa agregação condicional em vez de ``pivot`` porque os códigos de conta têm
    ponto ("1.01") e virariam nomes de coluna ruins.
    """
    base = _contas_do_exercicio(statements)
    # É do modelo "empresas" quem tem a 2.01 com a descrição esperada e nenhuma âncora
    # com outra descrição (a 3.05 pode faltar em quem não entregou a DRE anual).
    tem_passivo = F.lit(False)
    outra_descricao = F.lit(False)
    for codigo, descricao in CONTAS_ANCORA.items():
        e_conta = F.col("cd_conta") == codigo
        outra_descricao = outra_descricao | (e_conta & (F.col("ds_conta") != descricao))
        if codigo == "2.01":
            tem_passivo = e_conta & (F.col("ds_conta") == descricao)
    aggs = [
        F.max(F.when(F.col("cd_conta") == codigo, F.col("valor_brl"))).alias(nome)
        for codigo, nome in CONTAS_EMPRESAS.items()
    ]
    return (
        base.groupBy("cnpj", "dt_fim_exerc")
        .agg(
            F.max("cd_cvm").alias("cd_cvm"),
            F.max("denominacao").alias("denominacao"),
            (F.max(tem_passivo) & ~F.max(outra_descricao)).alias("modelo_empresas"),
            *aggs,
        )
        .withColumn("ano", F.year("dt_fim_exerc"))
    )


def credit_ratios(fund: DataFrame) -> DataFrame:
    """Indicadores de crédito por companhia e exercício (só modelo de empresas não financeiras)."""
    f = fund.where(F.col("modelo_empresas"))
    divida_bruta = F.coalesce("emprestimos_cp", F.lit(0)) + F.coalesce("emprestimos_lp", F.lit(0))
    pl = F.col("patrimonio_liquido")
    ebit = F.col("ebit")
    janela = Window.partitionBy("cnpj").orderBy("dt_fim_exerc")
    receita_ant = F.lag("receita_liquida").over(janela)
    fim_ant = F.lag("dt_fim_exerc").over(janela)

    return (
        f.withColumn("divida_bruta", divida_bruta)
        .withColumn("divida_liquida", divida_bruta - F.coalesce("caixa_equivalentes", F.lit(0)))
        .withColumn("margem_ebit", safe_div(ebit, F.col("receita_liquida")))
        .withColumn("margem_liquida", safe_div(F.col("lucro_liquido"), F.col("receita_liquida")))
        .withColumn("roe", F.when(pl > 0, safe_div(F.col("lucro_liquido"), pl)))
        .withColumn("roa", safe_div(F.col("lucro_liquido"), F.col("ativo_total")))
        .withColumn(
            "liquidez_corrente",
            safe_div(F.col("ativo_circulante"), F.col("passivo_circulante")),
        )
        .withColumn("divida_liquida_pl", F.when(pl > 0, safe_div(F.col("divida_liquida"), pl)))
        .withColumn(
            "divida_liquida_ebit", F.when(ebit > 0, safe_div(F.col("divida_liquida"), ebit))
        )
        .withColumn("pl_negativo", pl <= 0)
        # crescimento só entre exercícios com um ano de distância, para não comparar
        # com lacunas nem com períodos sobrepostos
        .withColumn(
            "crescimento_receita",
            F.when(
                F.datediff("dt_fim_exerc", fim_ant).between(350, 380),
                safe_div(F.col("receita_liquida") - receita_ant, F.abs(receita_ant)),
            ),
        )
    )


def risk_panel(normalized: DataFrame) -> DataFrame:
    """Ativo, patrimônio líquido e lucro por companhia e ano, como publicados na época.

    Entrada do modelo de risco. Ao contrário da camada prata, que guarda o valor mais
    recente, aqui vale a entrega do próprio exercício (ULTIMO); o valor reapresentado no
    ano seguinte (PENULTIMO) só entra quando ela não existe. Usar a reapresentação levaria
    para o passado uma informação que ninguém tinha na data da previsão.

    As contas são achadas pela descrição porque o código muda entre os planos de empresas,
    bancos e seguradoras (o patrimônio líquido é 2.03, 2.07 ou 2.08). O lucro vem da DRE:
    na DRA, a linha 4.01 está zerada em centenas de entregas de 2009 a 2011.

    Valor que a própria entrega contradiz é descartado: vale a próxima entrega disponível
    e, se não houver, a conta fica nula.
    """
    com, sem = "áàâãéêíóôõúç", "aaaaeeiooouc"
    ds = F.translate(F.lower(F.trim("ds_conta")), com, sem)
    conta = (
        F.when((F.col("demonstracao") == "BPA") & (F.col("cd_conta") == "1"), "ativo_total")
        .when(
            (F.col("demonstracao") == "BPP") & (ds == "patrimonio liquido consolidado"),
            "patrimonio_liquido",
        )
        .when(
            (F.col("demonstracao") == "DRE")
            & ds.startswith("lucro")
            & ds.contains("consolidado do periodo")
            & F.col("cd_conta").rlike(r"^3\.\d+$"),
            "lucro_liquido",
        )
    )
    linhas = (
        normalized.where(
            (F.col("tipo_doc") == "DFP")
            & (F.col("escopo") == "con")
            & (F.date_format("dt_fim_exerc", "MM-dd") != "01-01")
        )
        .withColumn("_conta", conta)
        .where(F.col("_conta").isNotNull())
        .withColumn("ano", F.year("dt_fim_exerc"))
    )
    entrega = Window.partitionBy(
        "cnpj", "_conta", "dt_refer", "versao", "snapshot", "dt_ini_exerc", "dt_fim_exerc"
    )
    linhas = linhas.withColumn(
        "_conflito", F.min("valor_brl").over(entrega) != F.max("valor_brl").over(entrega)
    ).where(~F.col("_conflito"))
    preferencia = Window.partitionBy("cnpj", "ano", "_conta").orderBy(
        (F.col("ordem_exerc") == "ULTIMO").desc(),
        F.col("dt_fim_exerc").desc(),
        F.col("dt_refer").desc(),
        F.col("versao").desc(),
        F.col("snapshot").desc(),
        F.datediff("dt_fim_exerc", "dt_ini_exerc").desc(),
        F.col("valor_brl"),
    )
    escolhida = linhas.withColumn("_n", F.row_number().over(preferencia)).where("_n = 1")

    def valor(nome: str) -> Column:
        return F.max(F.when(F.col("_conta") == nome, F.col("valor_brl"))).alias(nome)

    return (
        escolhida.groupBy("cnpj", "ano")
        .agg(
            F.max_by("denominacao", "dt_refer").alias("denominacao"),
            F.max("dt_fim_exerc").alias("dt_fim_exerc"),
            valor("ativo_total"),
            valor("patrimonio_liquido"),
            valor("lucro_liquido"),
            F.max(F.col("ordem_exerc") == "PENULTIMO").alias("usa_reapresentacao"),
        )
        .withColumn("passivo_total", F.col("ativo_total") - F.col("patrimonio_liquido"))
    )
