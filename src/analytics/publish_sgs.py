"""Publicação condicional do inventário SGS v1 aprovado."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit

from azure.core.pipeline.transport import RequestsTransport
from azure.identity import AzureCliCredential
from azure.storage.blob import ContainerClient, ExponentialRetry
import pyarrow.parquet as pq

from src.analytics.gold import canonical, sha
from src.analytics.publish_gold import APPROVED, OFFICIAL, official
from src.analytics.sanitize import review
from src.analytics.sgs_build import BRONZE, SILVER, verified_source
from src.analytics.sgs_gold import COUNTS, FORECAST, POLICY, checked_forecast
from src.storage.azure_blob import AzureBlobStorage
from src.storage.publish_scr import transfer_isolated

SNAPSHOT = "e5b839833a2cb484dee514bdabd343b704de665b41f3b2270a3f9273ed6ee584"
PUBLICATION = "0aff48ae08da81b42af32b6bd2c6dce3d42344e8d33f4fbc178471fe18c98e48"
LAYERS = {
    "bronze": (f"bronze/sgs/v1/{BRONZE}", 217, 230308),
    "silver": (f"silver/sgs/v1/{SILVER}", 10, 192269),
    "gold": (f"gold/sgs/v1/{SNAPSHOT}/{PUBLICATION}", 9, 1466697),
}


class MeasuredTransport(RequestsTransport):
    def __init__(self):
        super().__init__()
        self.counts = Counter()
        self.statuses = Counter()

    def send(self, request, **kwargs):
        query = urlsplit(request.url).query.split("&")
        operation = "LIST" if "comp=list" in query else request.method
        self.counts[operation] += 1
        response = super().send(request, **kwargs)
        self.statuses[f"{operation}:{response.status_code}"] += 1
        return response


def plan(data: Path):
    root = data / "sgs"
    if verified_source(root).num_rows != 2549:
        raise ValueError("Contagem Silver inesperada")
    release = root / "gold/v1" / SNAPSHOT
    original = release / "manifest.json"
    if sha(original) != "9ce18988afdbe7369ea7a35d8b3e2a2dd6cdb42ea93a6cabedff47c73c12cdbf":
        raise ValueError("Manifesto Gold local divergente")
    local = json.loads(original.read_bytes())
    originals = {original: sha(original)}
    for relative, digest in local["files"].items():
        path = release / relative
        if sha(path) != digest:
            raise ValueError("Arquivo Gold local divergente")
        originals[path] = digest
    pubpath = release / "publication-manifest.json"
    publication = json.loads(pubpath.read_bytes())
    identifier = publication.pop("id")
    if (identifier != PUBLICATION or hashlib.sha256(canonical(publication)).hexdigest() != PUBLICATION
        or publication["source_snapshot"] != SNAPSHOT or publication["stable"] != local["stable"]
        or publication["stable"]["identity"]["silver"] != SILVER
        or publication["stable"]["identity"]["bronze"] != BRONZE
        or publication["stable"]["research_policy"] != POLICY):
        raise ValueError("Linhagem ou identidade Gold incompatível")
    approved = json.loads((data / "reports/sgs-gold-inventory.json").read_bytes())
    outputs = {}
    for layer, (prefix, count, size) in LAYERS.items():
        if layer == "gold":
            products = publication["stable"]["products"]
            if {name: value["rows"] for name, value in products.items()} != COUNTS:
                raise ValueError("Produtos Gold incompatíveis")
            files = {value["path"]: (release / value["path"], value["sha256"]) for value in products.values()}
            for name, (path, _) in files.items():
                with pq.ParquetFile(path, page_checksum_verification=True) as pf:
                    table = pf.read()
                review(json.dumps(table.to_pylist(), default=str).encode())
                if name == f"research/{FORECAST}.parquet":
                    checked_forecast(table.to_pylist())
                    if json.loads(table.schema.metadata[b"sgs_usage_policy"]) != POLICY:
                        raise ValueError("Política Parquet divergente")
            for name in ("manifest.json", "run_results.json"):
                relative = f"evidence/sanitized/{name}"
                files[relative] = (release / relative, publication["files"][relative])
            if {name: pair[1] for name, pair in files.items()} != publication["files"]:
                raise ValueError("Referências Gold divergentes")
            manifests = {"manifest.json": (pubpath, sha(pubpath))}
        else:
            digest = BRONZE if layer == "bronze" else SILVER
            relative = f"manifests/{digest}.json"
            path = root / layer / relative
            m = json.loads(path.read_bytes())
            refs = m["chunks"] if layer == "bronze" else m["series"].values()
            files = {e["path"].removeprefix(layer + "/"): (root / e["path"], e["sha256"]) for e in refs}
            manifests = {relative: (path, digest)}
        inventory = {}
        for name, (path, digest) in (files | manifests).items():
            if sha(path) != digest:
                raise ValueError("Hash SGS divergente")
            if path.suffix == ".json":
                review(path.read_bytes())
            inventory[f"{prefix}/{name}"] = {"bytes": path.stat().st_size, "sha256": digest}
        if inventory != approved[layer] or len(inventory) != count or sum(i["bytes"] for i in inventory.values()) != size:
            raise ValueError(f"Inventário autorizado divergente: {layer}")
        outputs[layer] = (files, manifests, inventory)
    return outputs, originals


def scr_audit(data: Path, storage) -> dict:
    hashes = official(data, storage)
    receipt = json.loads((data / "reports/gold-publication-v1-receipt.json").read_bytes())
    for name, item in receipt["objects"].items():
        hashes[name] = storage.verify(name, expected_sha256=item["sha256"])
    for layer, (name, bronze, silver) in OFFICIAL.items():
        source = data / "gold/scr/v1" / layer / APPROVED[layer][0]
        gold = source / "manifest.json"
        if sha(gold) != APPROVED[layer][1]:
            raise ValueError("Gold SCR local divergente")
        doc = json.loads(gold.read_bytes())
        files = {i["file"]: i["sha256"] for i in doc["products"].values()}
        files.update({"evidence/manifest.json": doc["dbt"]["manifest_sha256"],
                      "evidence/run_results.json": doc["dbt"]["run_results_sha256"]})
        if any(sha(source / filename) != digest for filename, digest in files.items()):
            raise ValueError("Arquivo Gold SCR local divergente")
    return hashes


def publish(data: Path, storage, transport: MeasuredTransport, outputs, originals, receipt: Path):
    started = perf_counter()
    before = scr_audit(data, storage)
    for layer, (prefix, _, _) in LAYERS.items():
        present = set(storage.list_blobs(prefix + "/"))
        inventory = outputs[layer][2]
        if present - inventory.keys():
            raise ValueError(f"Objeto não autorizado no prefixo {layer}")
        for name in present:
            storage.verify(name, expected_sha256=inventory[name]["sha256"])
    runs = []
    for attempt in (1, 2):
        layers = {}
        for layer, (prefix, _, _) in LAYERS.items():
            start = perf_counter()
            files, manifests, inventory = outputs[layer]
            network = transport.counts.copy()
            items = transfer_isolated(storage, files, manifests, prefix)
            if {i["name"] for i in items} != inventory.keys():
                raise ValueError("Recibo SGS incompleto")
            summary = {"items": items, "seconds": round(perf_counter() - start, 3),
                       "sent_bytes": sum(r["bytes"] * r["put"] for r in items),
                       **{k: sum(i[k] for i in items) for k in ("put", "head", "get")},
                       "sdk_requests": dict(transport.counts - network)}
            layers[layer] = summary
            print(json.dumps({"attempt": attempt, "layer": layer,
                              **{k: v for k, v in summary.items() if k != "items"}}), flush=True)
        runs.append(layers)
    if any(item["put"] for item in runs[1].values()):
        raise ValueError("Reexecução realizou PUT")
    for layer, (prefix, _, _) in LAYERS.items():
        if set(storage.list_blobs(prefix + "/")) != outputs[layer][2].keys():
            raise ValueError("Listagem final diverge do inventário")
    if before != scr_audit(data, storage) or any(sha(p) != digest for p, digest in originals.items()):
        raise ValueError("Artefato oficial mudou")
    plan(data)
    receipt.write_bytes(canonical({
        "runs": runs, "scr_before_after": before, "local_gold_verified": len(originals),
        "local_sgs_manifests": [BRONZE, SILVER], "sdk_requests": dict(transport.counts),
        "sdk_statuses": dict(transport.statuses), "seconds": round(perf_counter() - started, 3),
        "logical_list": 6,
    }))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--receipt", type=Path)
    args = parser.parse_args()
    data = Path("data")
    outputs, originals = plan(data)
    print(json.dumps({layer: {"objects": n, "bytes": size} for layer, (_, n, size) in LAYERS.items()}), flush=True)
    if args.publish:
        if args.receipt is None or args.receipt.exists():
            parser.error("Informe um caminho novo para o recibo")
        with AzureCliCredential() as credential, MeasuredTransport() as transport, ContainerClient(
            "https://live_disabled_account.blob.core.windows.net", "live-disabled-container", credential=credential,
            transport=transport, retry_policy=ExponentialRetry(retry_total=3),
            connection_timeout=10, read_timeout=30,
        ) as client:
            publish(data, AzureBlobStorage(client), transport, outputs, originals, args.receipt)


if __name__ == "__main__":
    main()
