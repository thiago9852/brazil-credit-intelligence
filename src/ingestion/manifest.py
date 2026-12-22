"""Contrato puro do manifesto Bronze SCR, sem dependências de rede ou nuvem."""

import re
from typing import Any
import json

from src.validation.scr import months


def manifest_entries(body: bytes) -> dict[int, dict[str, Any]]:
    manifest = json.loads(body)
    entries = manifest["competencies"]
    if not entries or manifest["months"] != len(entries):
        raise ValueError("Manifesto sem cobertura coerente")
    results = {}
    for key, entry in entries.items():
        month = int(key)
        months(month, month)
        year, number = divmod(month, 100)
        checksum = entry["sha256"]
        if not re.fullmatch(r"[0-9a-f]{64}", checksum):
            raise ValueError(f"Hash inválido no manifesto para {month}")
        path = f"bronze/scr/year={year}/month={number:02}/{checksum}.json"
        if key != str(month) or entry["path"] != path:
            raise ValueError(f"Caminho inválido no manifesto para {month}")
        if any(type(entry[field]) is not int or entry[field] <= 0 for field in ("rows", "bytes")):
            raise ValueError(f"Contagem ou tamanho inválido no manifesto para {month}")
        results[month] = entry
    if sum(entry["rows"] for entry in results.values()) != manifest["rows"]:
        raise ValueError("Contagem total do manifesto diverge")
    return results
