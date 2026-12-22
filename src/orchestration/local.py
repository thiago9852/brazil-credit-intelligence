"""Operações locais compartilhadas pelas DAGs."""

import hashlib
import json
from pathlib import Path
from time import perf_counter

from src.analytics.gold import canonical, sha
from src.analytics.sanitize import clean, review
from src.ingestion.scr import write_once
from src.orchestration.selection import Selection


def publish_sgs_fixture(root: Path, selection: Selection) -> dict:
    from src.orchestration.policy import check_destination

    selection.verify(root, "sgs")
    if selection.origin != "fixture":
        raise ValueError("Simulação Bronze e Silver exclusiva de fixtures")
    check_destination("isolated_test", root, root / "published")
    bronze = json.loads(selection.bronze.read_bytes())
    silver = json.loads(selection.silver.read_bytes())
    if silver["bronze_manifest_sha256"] != selection.bronze_hash:
        raise ValueError("Linhagem Bronze e Silver SGS divergente")
    result = {}
    for layer, entries, marker in (("bronze", bronze["chunks"], selection.bronze),
                                   ("silver", silver["series"].values(), selection.silver)):
        inventory = {entry["path"]: entry["sha256"] for entry in entries}
        inventory[marker.relative_to(root.resolve()).as_posix()] = sha(marker)
        destination = root / "published" / layer
        created = 0
        for relative, digest in inventory.items():
            source = (root / relative).resolve(strict=True)
            target = destination / relative
            if (not source.is_relative_to(root.resolve()) or not target.resolve().is_relative_to(destination.resolve())):
                raise ValueError("Objeto de fixture fora do destino isolado")
            content = source.read_bytes()
            if hashlib.sha256(content).hexdigest() != digest:
                raise ValueError("Objeto SGS divergente")
            created += not target.exists()
            write_once(target, content)
        result[layer] = {"created": created, "reused": len(inventory) - created}
    return result


def verified_plan(snapshot: Path, source: str):
    manifest = snapshot / "manifest.json"
    doc = json.loads(manifest.read_bytes())
    if source == "sgs":
        stable = doc["stable"]
        identity = stable["identity"]
        files = doc["files"]
        products = stable["products"]
        digest = stable["snapshot_id"]
        marker = snapshot / "publication-manifest.json"
        publication = json.loads(marker.read_bytes())
        publication_id = publication.pop("id")
        if (hashlib.sha256(canonical(publication)).hexdigest() != publication_id
            or publication["stable"] != stable or publication["source_snapshot"] != digest):
            raise ValueError("Identidade sanitizada SGS inválida")
        selected = publication["files"]
        if any(files.get(name) != checksum for name, checksum in selected.items()):
            raise ValueError("Inventário de publicação SGS divergente")
    else:
        identity, products, digest = (doc[k] for k in ("identity", "products", "snapshot_id"))
        files = {p["file"]: p["sha256"] for p in products.values()}
        files.update({"evidence/manifest.json": doc["dbt"]["manifest_sha256"],
                      "evidence/run_results.json": doc["dbt"]["run_results_sha256"]})
        selected = {p["file"]: p["sha256"] for p in products.values()}
        marker = manifest
    if snapshot.name != digest or hashlib.sha256(canonical(identity)).hexdigest() != digest:
        raise ValueError("Identidade Gold inválida")
    for relative, expected in files.items():
        path = (snapshot / relative).resolve(strict=True)
        if not path.is_relative_to(snapshot.resolve()) or sha(path) != expected:
            raise ValueError("Objeto Gold divergente")
    return marker, selected


def publish_local(snapshot: Path, source: str, destination: Path, *, isolated_root: Path | None = None) -> dict:
    started = perf_counter()
    if isolated_root is not None:
        from src.orchestration.policy import check_destination

        check_destination("isolated_test", isolated_root, destination)
    marker, files = verified_plan(snapshot, source)
    objects = dict(files)
    # SCR usa manifesto de simulação que referencia apenas o inventário local selecionado.
    if source == "scr":
        sanitized = {}
        for name in ("manifest.json", "run_results.json"):
            relative = f"evidence/{name}"
            document = json.loads((snapshot / relative).read_bytes())
            document.get("metadata", {}).pop("env", None)
            if name == "run_results.json":
                document["args"] = {k: v for k, v in document["args"].items() if k in {"vars", "target", "which"}}
            sanitized[relative] = canonical(clean(document))
            review(sanitized[relative])
        identity = json.loads(marker.read_bytes())["identity"]
        manifest = canonical({"source": source, "snapshot": snapshot.name,
                              **({"local_input": identity["local_input"]} if "local_input" in identity else {}),
                              "files": {
            **objects, **{name: hashlib.sha256(body).hexdigest() for name, body in sanitized.items()},
        }})
    else:
        manifest = marker.read_bytes()
    review(manifest)
    previous = destination / "manifest.json"
    if previous.exists() and previous.read_bytes() != manifest:
        raise ValueError("Manifesto de publicação local divergente")
    reused = created = 0
    if source == "scr":
        for name, body in sanitized.items():
            target = destination / name
            exists = target.exists()
            write_once(target, body)
            reused += exists
            created += not exists
    for name, digest in objects.items():
        content = (snapshot / name).read_bytes()
        if name.endswith(".json"):
            review(content)
        if hashlib.sha256(content).hexdigest() != digest:
            raise ValueError("Objeto mudou durante publicação")
        target = destination / name
        exists = target.exists()
        write_once(target, content)
        reused += exists
        created += not exists
    exists = (destination / "manifest.json").exists()
    write_once(destination / "manifest.json", manifest)
    return {"created": created + (not exists), "reused": reused + exists, "azure_put": 0,
            "seconds": round(perf_counter() - started, 3)}


def resolve_gold(source: str, data: Path, state: Path, snapshot: str, silver: str | None, *, selection=None) -> dict:
    if selection is not None:
        from src.orchestration.policy import check_eligibility

        selection.verify(data, source)
        check_eligibility(source)
        if not state.resolve().is_relative_to(data.resolve()) or state.resolve() == data.resolve():
            raise ValueError("Saída analítica deve ficar abaixo da raiz autorizada")
    if source == "scr":
        from src.analytics import gold
        if silver is not None and sha(Path(silver)) != gold.REFERENCES[snapshot].silver:
            return {"status": "awaiting_approved_silver", "silver": sha(Path(silver))}
        expected = gold.identity(snapshot, selection)
        parent = state / "gold/scr/v1" / snapshot
        build = lambda: gold.export(data, state / "warehouse", state / "gold", snapshot, selection=selection)
    else:
        from src.analytics import sgs_gold as gold
        if silver is not None and sha(Path(silver)) != gold.SILVER:
            return {"status": "awaiting_approved_silver", "silver": sha(Path(silver))}
        expected = gold.fingerprint(selection)
        parent = state / "gold/v1"
        build = lambda: gold.export(data, state / "warehouse", state / "gold", "docker", selection=selection)
    digest = hashlib.sha256(canonical(expected)).hexdigest()
    path = parent / digest
    if path.exists():
        if source == "scr":
            from src.analytics.silver_manifest import resolve
            resolve(data, snapshot, selection=selection)
        else:
            from src.analytics.sgs_build import verified_source
            verified_source(data, selection=selection)
        verified_plan(path, source)
        return {"status": "unchanged", "snapshot_path": str(path), "snapshot_id": digest}
    built = build()
    verified_plan(built, source)
    return {"status": "built", "snapshot_path": str(built), "snapshot_id": built.name}
