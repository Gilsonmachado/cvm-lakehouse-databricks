"""Ingestão: baixa os dados abertos da CVM para a camada landing (volume do Unity Catalog).

Roda como tarefa python_wheel_task do job (entry point ``ingest``). Também roda
localmente, apontando --landing para uma pasta qualquer.

Exemplo:
    ingest --landing /Volumes/cvm_dev/landing/cvm --anos-dfp 2010- --anos-itr 2024-
"""

from __future__ import annotations

import argparse
import io
import json
import time
import urllib.error
import urllib.request
import zipfile
from datetime import date
from pathlib import Path

from cvm_lakehouse.manifest import Manifest, sha256
from cvm_lakehouse.sources import (
    CADASTRO_ARQUIVO,
    CADASTRO_URL,
    cadastro_dir,
    is_wanted,
    landing_dir,
    parse_member,
    parse_years,
    zip_url,
)

USER_AGENT = "cvm-lakehouse/0.1 (+https://github.com/Gilsonmachado/cvm-lakehouse-databricks)"


def download(url: str, retries: int = 3, timeout: int = 120) -> bytes | None:
    """Baixa a URL; retorna None se o arquivo não existe (404)."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as err:
            if err.code == 404:
                return None
            if attempt == retries:
                raise
        except urllib.error.URLError:
            if attempt == retries:
                raise
        time.sleep(2**attempt)
    return None


def _write(dest_dir: str, name: str, data: bytes) -> None:
    folder = Path(dest_dir)
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_bytes(data)


def ingest_zip(doc: str, year: int, landing: str, snapshot: str, manifest: Manifest,
               scopes: tuple[str, ...]) -> dict[str, int]:
    stats = {"gravados": 0, "sem_mudanca": 0}
    payload = download(zip_url(doc, year))
    if payload is None:
        stats["ausente"] = 1
        return stats
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        for info in archive.infolist():
            member = parse_member(info.filename)
            if member is None or not is_wanted(member, scopes):
                continue
            content = archive.read(info)
            digest = sha256(content)
            if manifest.is_unchanged(info.filename, digest):
                stats["sem_mudanca"] += 1
                continue
            _write(landing_dir(landing, member, snapshot), info.filename, content)
            manifest.record(info.filename, digest)
            stats["gravados"] += 1
    return stats


def ingest_cadastro(landing: str, snapshot: str, manifest: Manifest) -> dict[str, int]:
    content = download(CADASTRO_URL)
    if content is None:
        raise RuntimeError(f"cadastro indisponível em {CADASTRO_URL}")
    digest = sha256(content)
    if manifest.is_unchanged(CADASTRO_ARQUIVO, digest):
        return {"gravados": 0, "sem_mudanca": 1}
    _write(cadastro_dir(landing, snapshot), CADASTRO_ARQUIVO, content)
    manifest.record(CADASTRO_ARQUIVO, digest)
    return {"gravados": 1, "sem_mudanca": 0}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--landing", required=True, help="raiz da landing, ex.: /Volumes/...")
    parser.add_argument("--anos-dfp", default="2010-", help='anos dos zips DFP, ex.: "2010-"')
    parser.add_argument("--anos-itr", default="", help='anos dos zips ITR; vazio = não baixar')
    parser.add_argument("--escopos", default="con,ind", help="con, ind ou ambos")
    parser.add_argument("--snapshot", default=date.today().isoformat(), help="data do snapshot")
    return parser


def run(argv: list[str] | None = None) -> dict:
    """Executa a ingestão e devolve o resumo por arquivo."""
    args = build_parser().parse_args(argv)
    current_year = date.today().year
    scopes = tuple(s.strip() for s in args.escopos.split(",") if s.strip())
    manifest_path = Path(args.landing) / "_manifest" / "hashes.json"
    manifest = Manifest.load(manifest_path)

    summary: dict[str, dict] = {}
    plan = [("DFP", y) for y in parse_years(args.anos_dfp, current_year)]
    if args.anos_itr:
        plan += [("ITR", y) for y in parse_years(args.anos_itr, current_year)]

    try:
        for doc, year in plan:
            summary[f"{doc}_{year}"] = ingest_zip(
                doc, year, args.landing, args.snapshot, manifest, scopes
            )
        summary["cadastro"] = ingest_cadastro(args.landing, args.snapshot, manifest)
    finally:
        # Salva o que já foi gravado mesmo se um download falhar no meio.
        manifest.save(manifest_path)

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return summary


def main(argv: list[str] | None = None) -> None:
    """Entry point do wheel: o retorno precisa ser None para o processo sair com código 0."""
    run(argv)


if __name__ == "__main__":
    main()
