"""Política de autorização de manifestos Silver.

Etapas separadas: integridade, contrato, linhagem e qualidade (verificações), elegibilidade
metodológica, autorização de processamento e autorização de publicação. As referências oficiais
continuam fixadas no código (``REFERENCES``, ``SILVER``/``BRONZE``) e não passam por esta política.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any

POLICY_PATH = Path(__file__).resolve().parents[2] / "analytics/manifest_policy.v1.json"
if not POLICY_PATH.is_file():
    POLICY_PATH = Path(__file__).with_name("manifest_policy.v1.json")


def load() -> tuple[dict[str, Any], str]:
    payload = POLICY_PATH.read_bytes()
    policy = json.loads(payload)
    if policy["version"] != 1:
        raise ValueError("Versão da política de manifestos não suportada")
    return policy, hashlib.sha256(payload).hexdigest()


def expected_document(source: str, origin: str, environment: str, bronze: str, silver: str) -> dict[str, Any]:
    """Documento determinístico de autorização; também compõe a identidade Gold da entrada."""
    policy, digest = load()
    if environment not in policy["environments"] or source not in policy["sources"]:
        raise ValueError("Ambiente ou fonte fora da política")
    env = policy["environments"][environment]
    if origin not in env["origins"]:
        raise ValueError(f"Origem {origin} não autorizada no ambiente {environment}")
    rules = policy["sources"][source]
    if rules["processing"].get(origin) != "authorized":
        raise ValueError("Processamento não autorizado pela política")
    return {"policy": {"version": policy["version"], "sha256": digest}, "source": source, "origin": origin,
            "environment": environment, "purpose": env["purpose"], "bronze": bronze, "silver": silver,
            "checks": dict.fromkeys(policy["checks"], "passed"), "eligibility": rules["eligibility"],
            "processing": "authorized", "publication": env["publication"]}


def official_hashes() -> set[str]:
    from src.analytics.silver_manifest import REFERENCES

    hashes = {value for ref in REFERENCES.values() for value in (ref.bronze, ref.silver)}
    return hashes | {"3650a578ec53b352b5ef75d101a2dc7a3698ea8c07798955c10379a1453207fe",
                     "fd710b309919b4638815a2382a9a4b49653eda654ea7d51f660f26db2a281d83"}


def check_isolation(environment: str, root: Path) -> None:
    """Impede que fixtures alcancem raízes oficiais ou rodem com credenciais Azure."""
    policy, _ = load()
    root = root.resolve()
    official = os.environ.get("BCI_OFFICIAL_DATA")
    if environment == "isolated_test":
        rules = policy["environments"]["isolated_test"]
        if rules["required_path_part"] not in root.parts:
            raise ValueError("Ambiente de teste exige raiz de fixtures")
        present = sorted(name for name in rules["forbidden_variables"] if os.environ.get(name))
        if present:
            raise ValueError(f"Credenciais Azure presentes no ambiente de teste: {', '.join(present)}")
        if official and root.is_relative_to(Path(official).resolve()):
            raise ValueError("Raiz de teste dentro dos dados oficiais")
    elif environment == "official":
        if "fixtures" in root.parts:
            raise ValueError("Raiz de fixtures não recebe autorização oficial")
    else:
        raise ValueError("Ambiente desconhecido")


def check_destination(environment: str, root: Path, destination: Path) -> None:
    """Publicação local de teste só é aceita sob os prefixos isolados da raiz de fixtures."""
    if environment != "isolated_test":
        return
    check_isolation(environment, root)
    policy, _ = load()
    root, target = root.resolve(), destination.resolve()
    if not target.is_relative_to(root):
        raise ValueError("Destino de teste fora da raiz isolada")
    parts = target.relative_to(root).parts
    if not any(tuple(parts[:len(prefix)]) == tuple(prefix)
               for prefix in policy["environments"]["isolated_test"]["allowed_local_prefixes"]):
        raise ValueError("Destino de teste fora dos prefixos locais permitidos")


def check_eligibility(source: str) -> None:
    """A política não pode ampliar a elegibilidade dos catálogos metodológicos vigentes."""
    policy, _ = load()
    rules = policy["sources"][source]["eligibility"]
    if rules["automatic_promotion"] is not False:
        raise ValueError("Promoção automática proibida")
    if source == "scr":
        from src.analytics.gold import PRODUCTS
        from src.analytics.metrics import publication_metrics

        if set(rules["publishable"]) != set(PRODUCTS) or publication_metrics() != PRODUCTS:
            raise ValueError("Elegibilidade SCR diverge do catálogo")
    else:
        from src.analytics.sgs_gold import STATUSES, check_catalog

        check_catalog()
        if rules["statuses"] != STATUSES or (rules["point_in_time"], rules["prospective"]) != ("blocked", "blocked"):
            raise ValueError("Elegibilidade SGS diverge do catálogo")


def _scr_checks(root: Path, bronze: Path, silver: Path, bronze_hash: str) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from src.analytics.silver_manifest import SCHEMA, inside
    from src.ingestion.manifest import manifest_entries
    from src.transformation.silver import transform_rows
    from src.validation.scr import parse_response

    if silver != root / f"silver/manifests/v1-t1-{bronze_hash}.json":
        raise ValueError("Silver SCR fora da linhagem selecionada")
    entries = manifest_entries(bronze.read_bytes())
    manifest = json.loads(silver.read_bytes())
    competencies = manifest["competencies"]
    if ((manifest["schema_version"], manifest["transform_version"], manifest["bronze_manifest_sha256"])
            != ("1", "1", bronze_hash) or sorted(map(int, competencies)) != sorted(entries)
            or manifest["months"] != len(entries) or manifest["rows"] != sum(e["rows"] for e in entries.values())):
        raise ValueError("Contrato do manifesto Silver SCR incompatível")
    for month, upstream in entries.items():
        entry = competencies[str(month)]
        body = inside(root, upstream["path"]).read_bytes()
        if (len(body), hashlib.sha256(body).hexdigest()) != (upstream["bytes"], upstream["sha256"]):
            raise ValueError(f"Integridade Bronze inválida em {month}")
        content = inside(root, entry["path"]).read_bytes()
        if (len(content), hashlib.sha256(content).hexdigest(), entry["bronze_sha256"]) != (
                entry["bytes"], entry["sha256"], upstream["sha256"]):
            raise ValueError(f"Integridade Parquet inválida em {month}")
        with pq.ParquetFile(pa.BufferReader(content), page_checksum_verification=True) as parquet:
            table = parquet.read()
        table.validate(full=True)
        if not table.schema.remove_metadata().equals(SCHEMA):
            raise ValueError(f"Contrato Parquet inválido em {month}")
        reconstructed, quality = transform_rows(parse_response(body, month), month, upstream["sha256"])
        if quality != entry["quality"] or not table.equals(reconstructed, check_metadata=True):
            raise ValueError(f"Silver diverge do Bronze em {month}")


def authorize(source: str, root: Path, bronze: Path, silver: Path, *, origin: str, environment: str):
    """Verifica a entrada e registra a autorização; retorna a seleção fixada por hash."""
    from src.ingestion.scr import write_once
    from src.orchestration.selection import Selection
    from src.storage.local import file_sha256

    check_isolation(environment, root)
    root = root.resolve(strict=True)
    bronze, silver = bronze.resolve(strict=True), silver.resolve(strict=True)
    if any(not path.is_relative_to(root) for path in (bronze, silver)):
        raise ValueError("Manifesto fora da raiz autorizada")
    selection = Selection(source, bronze, silver, file_sha256(bronze), file_sha256(silver), origin, environment)
    if {selection.bronze_hash, selection.silver_hash} & official_hashes():
        raise ValueError("Referência oficial não passa pela política incremental")
    document = expected_document(source, origin, environment, selection.bronze_hash, selection.silver_hash)
    check_eligibility(source)
    if source == "scr":
        _scr_checks(root, bronze, silver, selection.bronze_hash)
    else:
        from src.analytics.sgs_build import verified_source

        verified_source(root, selection=selection, authorizing=True)
    token = root / "authorizations" / f"{selection.silver_hash}.json"
    write_once(token, json.dumps(document, sort_keys=True).encode())
    selection.verify(root, source)
    return selection


def state_root() -> Path:
    """Diretório de estado do Airflow; caminhos relativos são recusados para não cair em área efêmera."""
    root = Path(os.environ.get("SCR_AIRFLOW_DATA_DIR", "/opt/airflow/state/data"))
    if not root.is_absolute():
        raise ValueError("SCR_AIRFLOW_DATA_DIR deve ser absoluto")
    return root
