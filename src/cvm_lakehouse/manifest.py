"""Manifesto de hashes: grava um arquivo no volume só quando o conteúdo mudou.

A CVM republica o zip do ano corrente toda semana com novas entregas. Guardar o
SHA-256 de cada CSV evita gravar cópias idênticas e mantém a ingestão idempotente:
rodar o job duas vezes seguidas não cria arquivos novos para o Auto Loader.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Manifest:
    def __init__(self, entries: dict[str, str] | None = None) -> None:
        self.entries: dict[str, str] = dict(entries or {})

    @classmethod
    def load(cls, path: Path) -> Manifest:
        if path.exists():
            return cls(json.loads(path.read_text(encoding="utf-8")))
        return cls()

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.entries, indent=2, sort_keys=True), encoding="utf-8")

    def is_unchanged(self, key: str, digest: str) -> bool:
        return self.entries.get(key) == digest

    def record(self, key: str, digest: str) -> None:
        self.entries[key] = digest
