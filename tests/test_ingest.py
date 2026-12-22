"""Ingestão de ponta a ponta com um zip falso, sem rede."""

import io
import json
import zipfile

import pytest

from cvm_lakehouse import ingest
from cvm_lakehouse.manifest import Manifest, sha256


def _zip(files: dict[str, str]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, text in files.items():
            z.writestr(name, text.encode("latin-1"))
    return buf.getvalue()


@pytest.fixture
def fake_cvm(monkeypatch):
    payloads = {
        "dfp_cia_aberta_2024.zip": _zip(
            {
                "dfp_cia_aberta_2024.csv": "CNPJ_CIA;DT_REFER\n",
                "dfp_cia_aberta_BPA_con_2024.csv": "CNPJ_CIA;ORDEM_EXERC\nx;ÚLTIMO\n",
                "dfp_cia_aberta_DMPL_con_2024.csv": "ignorado\n",
                "dfp_cia_aberta_parecer_2024.csv": "ignorado\n",
            }
        ),
        "cad_cia_aberta.csv": b"CNPJ_CIA;DENOM_SOCIAL\n",
    }

    def fake_download(url, retries=3, timeout=120):
        return payloads.get(url.rsplit("/", 1)[-1])  # None simula 404

    monkeypatch.setattr(ingest, "download", fake_download)
    return payloads


def test_grava_so_arquivos_desejados(tmp_path, fake_cvm):
    resumo = ingest.run(["--landing", str(tmp_path), "--anos-dfp", "2024", "--snapshot", "2026-12-21"])

    assert resumo["DFP_2024"] == {"gravados": 2, "sem_mudanca": 0}
    assert (tmp_path / "dfp/balanco/ano=2024/snapshot=2026-12-21/dfp_cia_aberta_BPA_con_2024.csv").exists()
    assert (tmp_path / "dfp/indice/ano=2024/snapshot=2026-12-21/dfp_cia_aberta_2024.csv").exists()
    assert (tmp_path / "cadastro/snapshot=2026-12-21/cad_cia_aberta.csv").exists()
    assert not list(tmp_path.rglob("*DMPL*"))
    # bytes gravados sem recodificar (a camada bronze lê como ISO-8859-1)
    bpa = next(tmp_path.rglob("*BPA_con_2024.csv")).read_bytes()
    assert "ÚLTIMO".encode("latin-1") in bpa


def test_segunda_execucao_nao_regrava(tmp_path, fake_cvm):
    ingest.run(["--landing", str(tmp_path), "--anos-dfp", "2024", "--snapshot", "2026-12-21"])
    resumo = ingest.run(["--landing", str(tmp_path), "--anos-dfp", "2024", "--snapshot", "2026-12-28"])

    assert resumo["DFP_2024"] == {"gravados": 0, "sem_mudanca": 2}
    assert resumo["cadastro"] == {"gravados": 0, "sem_mudanca": 1}
    assert not list(tmp_path.rglob("snapshot=2026-12-28"))


def test_ano_ausente_nao_quebra(tmp_path, fake_cvm):
    resumo = ingest.run(["--landing", str(tmp_path), "--anos-dfp", "2023-2024", "--snapshot", "2026-12-21"])
    assert resumo["DFP_2023"]["ausente"] == 1
    manifesto = json.loads((tmp_path / "_manifest/hashes.json").read_text(encoding="utf-8"))
    assert "dfp_cia_aberta_BPA_con_2024.csv" in manifesto


def test_main_retorna_none_para_sair_com_codigo_zero(tmp_path, fake_cvm):
    assert ingest.main(["--landing", str(tmp_path), "--anos-dfp", "2024"]) is None


def test_manifest_detecta_mudanca(tmp_path):
    m = Manifest()
    m.record("a.csv", sha256(b"v1"))
    assert m.is_unchanged("a.csv", sha256(b"v1"))
    assert not m.is_unchanged("a.csv", sha256(b"v2"))
    m.save(tmp_path / "m.json")
    assert Manifest.load(tmp_path / "m.json").entries == m.entries
