"""Plano de contas usado na camada ouro.

Os códigos valem para o modelo de DFP de empresas não financeiras. Bancos e
seguradoras usam outro modelo (por exemplo, 2.01 é "Passivos Financeiros ao Valor
Justo" num banco), então a camada ouro identifica o modelo pela descrição de contas
âncora e calcula indicadores só para empresas não financeiras.
"""

from __future__ import annotations

CONTAS_EMPRESAS: dict[str, str] = {
    "1": "ativo_total",
    "1.01": "ativo_circulante",
    "1.01.01": "caixa_equivalentes",
    "2.01": "passivo_circulante",
    "2.01.04": "emprestimos_cp",
    "2.02.01": "emprestimos_lp",
    "2.03": "patrimonio_liquido",
    "3.01": "receita_liquida",
    "3.05": "ebit",
    "3.11": "lucro_liquido",
}

# Descrições que o modelo "empresas" usa nestas contas. A 2.01 separa os bancos; as
# outras separam as seguradoras, que também têm "Passivo Circulante" na 2.01.
CONTAS_ANCORA: dict[str, str] = {
    "2.01": "Passivo Circulante",
    "2.01.04": "Empréstimos e Financiamentos",
    "3.05": "Resultado Antes do Resultado Financeiro e dos Tributos",
}
