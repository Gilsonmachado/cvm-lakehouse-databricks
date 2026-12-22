"""Fontes de dados abertos da CVM e convenções de nomes de arquivo.

Não depende de Spark: é usado pela ingestão (job Python) e pelos testes locais.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

BASE_URL = "https://dados.cvm.gov.br/dados/CIA_ABERTA"
CADASTRO_URL = f"{BASE_URL}/CAD/DADOS/cad_cia_aberta.csv"
CADASTRO_ARQUIVO = "cad_cia_aberta.csv"

DOC_TYPES = ("DFP", "ITR")

# Demonstrações ingeridas e a "família" de layout de cada uma.
# Balanço (BPA/BPP) não tem DT_INI_EXERC; resultado e fluxo de caixa têm.
STATEMENT_FAMILY = {
    "BPA": "balanco",
    "BPP": "balanco",
    "DRE": "resultado",
    "DFC_MI": "resultado",
}
SCOPES = ("con", "ind")

_MEMBER_RE = re.compile(
    r"^(?P<doc>dfp|itr)_cia_aberta_"
    r"(?:(?P<stmt>[A-Z][A-Z_]*?)_(?P<scope>con|ind)_)?"
    r"(?P<year>\d{4})\.csv$"
)


@dataclass(frozen=True)
class Member:
    """Um CSV dentro do zip anual da CVM."""

    doc: str  # "DFP" ou "ITR"
    statement: str | None  # "BPA", "DRE"... ou None para o índice de documentos
    scope: str | None  # "con" (consolidado) ou "ind" (individual)
    year: int

    @property
    def is_index(self) -> bool:
        return self.statement is None

    @property
    def family(self) -> str:
        if self.is_index:
            return "indice"
        return STATEMENT_FAMILY[self.statement]


def parse_member(filename: str) -> Member | None:
    """Interpreta o nome de um CSV do zip; retorna None para arquivos fora do padrão."""
    name = filename.rsplit("/", 1)[-1]
    m = _MEMBER_RE.match(name)
    if not m:
        return None
    return Member(
        doc=m["doc"].upper(),
        statement=m["stmt"],
        scope=m["scope"],
        year=int(m["year"]),
    )


def is_wanted(member: Member, scopes: tuple[str, ...] = SCOPES) -> bool:
    """Índice de documentos e as demonstrações de STATEMENT_FAMILY nos escopos pedidos."""
    if member.is_index:
        return True
    return member.statement in STATEMENT_FAMILY and member.scope in scopes


def zip_url(doc: str, year: int) -> str:
    doc = doc.upper()
    if doc not in DOC_TYPES:
        raise ValueError(f"documento desconhecido: {doc}")
    return f"{BASE_URL}/DOC/{doc}/DADOS/{doc.lower()}_cia_aberta_{year}.zip"


def landing_dir(root: str, member: Member, snapshot: str) -> str:
    """Pasta de destino no volume: <raiz>/<doc>/<família>/ano=<ano>/snapshot=<data>."""
    return (
        f"{root.rstrip('/')}/{member.doc.lower()}/{member.family}"
        f"/ano={member.year}/snapshot={snapshot}"
    )


def cadastro_dir(root: str, snapshot: str) -> str:
    return f"{root.rstrip('/')}/cadastro/snapshot={snapshot}"


def parse_years(spec: str, current_year: int) -> list[int]:
    """Converte "2010-2024", "2023,2024" ou "2010-" (até o ano corrente) em lista de anos."""
    years: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            start, _, end = part.partition("-")
            first = int(start)
            last = int(end) if end else current_year
            if first > last:
                raise ValueError(f"intervalo invertido: {part}")
            years.update(range(first, last + 1))
        else:
            years.add(int(part))
    if not years:
        raise ValueError("nenhum ano informado")
    return sorted(years)
