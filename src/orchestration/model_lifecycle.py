"""Política local de validação retrospectiva do SGS."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from decimal import Decimal
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import ProxyHandler, HTTPRedirectHandler, Request, build_opener
from time import sleep

from src.api import config
from src.ingestion.scr import write_once

POLICY = 1
SNAPSHOT = "e5b839833a2cb484dee514bdabd343b704de665b41f3b2270a3f9273ed6ee584"
CONTRACT = "0d23bc7c1c8a760ad535c8c5932fa9e2300e2ec9450bb8283c65a17ed6811fbf"
SELECTION = "83131d266b3f727f52fbd6b516a201225032c5595bc6f439ee17faabe8c31b39"
MODES = {"retrospective", "changes", "recover", "fixture"}
TARGETS = ("2025-11", "2025-12", "2026-01")
SHA = re.compile(r"[a-f0-9]{64}")
LIMITATIONS = {"point_in_time_verified": False, "uniform_comparability_verified": False,
               "prediction_intervals": False, "configuration_frozen": True,
               "usage": "retrospective_univariate_revised_only"}


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def parameters(conf):
    mode = conf.get("mode", "changes")
    if not isinstance(mode, str) or mode not in MODES or set(conf) - {"mode", "snapshot", "manifest_sha256", "fixture_case"}:
        raise ValueError("Solicitação bloqueada pela política")
    snapshot = conf.get("snapshot", SNAPSHOT)
    expected = conf.get("manifest_sha256")
    if (not isinstance(snapshot, str) or not SHA.fullmatch(snapshot)
        or (snapshot != SNAPSHOT and mode != "changes")
        or (expected is not None and (mode != "changes" or not isinstance(expected, str)
                                      or not SHA.fullmatch(expected)))
        or (snapshot != SNAPSHOT and expected is None)):
        raise ValueError("Snapshot fora da política")
    selected = {"mode": mode, "snapshot": snapshot, "manifest_sha256": expected}
    if "fixture_case" in conf:
        case = conf["fixture_case"]
        if mode not in {"fixture", "recover"} or not isinstance(case, str) or not re.fullmatch("[a-z0-9-]{1,48}", case):
            raise ValueError("Fixture de recuperação inválida")
        selected["fixture_case"] = case
    return selected


def recovery_fixture(root, case, *, recover):
    folder = root / case
    if folder.resolve() != folder.absolute():
        raise ValueError("Fixture redirecionada")
    checkpoint = folder / "checkpoint.json"
    content = canonical({"policy": POLICY, "case": case, "stage": "inputs_verified",
                         "observations": {"2026-10": "1"}})
    identity = hashlib.sha256(content).hexdigest()
    if recover:
        if not checkpoint.is_file() or checkpoint.is_symlink() or digest(checkpoint) != identity:
            raise ValueError("Checkpoint ausente ou divergente")
    else:
        write_once(checkpoint, content)
    return identity


def finalize_fixture(root, case, identity):
    if recovery_fixture(root, case, recover=True) != identity:
        raise ValueError("Identidade do checkpoint divergente")
    payload = canonical({"identity": identity, "result": "recovered", "prospective_authorized": False})
    write_once(root / case / "final.json", payload)
    return identity


def classify(previous, candidate):
    return {"nova_competencia": sorted(candidate.keys() - previous.keys()),
            "revisao": sorted(k for k in previous.keys() & candidate.keys() if previous[k] != candidate[k]),
            "competencia_removida": sorted(previous.keys() - candidate.keys())}


def verify_files(folder, files):
    for name, checksum in files.items():
        file = (folder / name).resolve(strict=True)
        if not file.is_relative_to(folder.resolve()) or digest(file) != checksum:
            raise ValueError("Arquivo divergente")


def verified_experiment(folder, expected=None):
    path = folder / "manifest.json"
    if expected is not None and digest(path) != expected:
        raise ValueError("Manifesto experimental divergente")
    document = json.loads(path.read_bytes())
    # Os manifestos de forecasting usam JSON indentado e uma quebra de linha final.
    identity = (json.dumps(document["identity"], ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    if document["id"] != folder.name or hashlib.sha256(identity).hexdigest() != folder.name:
        raise ValueError("Identidade experimental divergente")
    verify_files(folder, document["files"])
    return document["identity"]


def inspect_inputs(root, selected):
    import pyarrow.parquet as pq
    output = root / "data/forecasting/v1"
    selection = output / "selection" / SELECTION
    path = selection / "seleção.json"
    if digest(path) != CONTRACT:
        raise ValueError("Contrato congelado divergente")
    contract = json.loads(path.read_bytes())
    protocol_path = root / "analytics/forecasting_protocol.v1.json"
    if digest(protocol_path) != contract["protocol_sha256"]:
        raise ValueError("Configuração experimental divergente")
    protocol = json.loads(protocol_path.read_bytes())
    if verified_experiment(selection)["selection"] != contract["id"] or protocol["snapshot"] != SNAPSHOT:
        raise ValueError("Identidade de seleção divergente")
    for identifier, checksum in contract["sources"].values():
        identity = verified_experiment(output / identifier, checksum)
        if identity["lineage"] != contract["lineage"] or identity["protocol_sha256"] != contract["protocol_sha256"]:
            raise ValueError("Linhagem experimental divergente")
    gold = root / "data/sgs/gold/v1" / SNAPSHOT
    if digest(gold / "manifest.json") != protocol["manifest_sha256"]:
        raise ValueError("Manifesto oficial SGS divergente")
    stable = json.loads((gold / "manifest.json").read_bytes())["stable"]
    verify_files(gold, {item["path"]: item["sha256"] for item in stable["products"].values()})
    official = gold / stable["products"][protocol["product"]]["path"]
    bundle = output / "packages" / config.PACKAGE
    integrity = bundle / "integrity.json"
    if digest(integrity) != config.PACKAGE_HASH:
        raise ValueError("Pacote local divergente")
    package = json.loads(integrity.read_bytes())
    verify_files(bundle, package["files"])
    if package["identity"]["contract_sha256"] != CONTRACT or package["identity"]["snapshot"] != SNAPSHOT:
        raise ValueError("Linhagem do pacote divergente")
    final = output / "final" / package["identity"]["final"]
    verified_experiment(final, config.FINAL_MANIFEST)
    metrics = json.loads((final / "metricas.json").read_bytes(), parse_float=lambda value: str(Decimal(value)))
    if digest(final / "previsoes.parquet") != "71d6a81406dfaeba0c3aa4251dd568896f922a18de563e829ba1369c2f5d4ee3":
        raise ValueError("Parquet final divergente")
    rows = pq.read_table(final / "previsoes.parquet", columns=["modelo", "origem", "alvo", "h", "previsto", "status"],
                         filters=[("modelo", "=", "hw_mul"), ("origem", "=", "2025-10")]).to_pylist()
    rows.sort(key=lambda row: row["h"])
    if [(r["h"], r["alvo"], r["status"]) for r in rows] != [(i, month, "ok") for i, month in enumerate(TARGETS, 1)]:
        raise ValueError("Referência final inválida")
    gold_root = (root / "data/sgs/gold/v1").resolve()
    folder = gold_root / selected["snapshot"]
    if folder.resolve() != folder:
        raise ValueError("Snapshot redirecionado")
    expected = selected["manifest_sha256"] or protocol["manifest_sha256"]
    if digest(folder / "manifest.json") != expected:
        raise ValueError("Manifesto SGS divergente")
    baseline = observations(official, forecast=True)
    if sorted(baseline) != [f"{year:04}-{month:02}" for year in range(2007, 2027)
                            for month in range(1, 13) if "2007-03" <= f"{year:04}-{month:02}" <= "2026-10"]:
        raise ValueError("Calendário oficial divergente")
    changes = classify(baseline, baseline)
    if selected["snapshot"] != SNAPSHOT:
        stable = json.loads((folder / "manifest.json").read_bytes())["stable"]
        if stable["snapshot_id"] != selected["snapshot"]:
            raise ValueError("Identidade SGS divergente")
        # Uma entrada nova é observada sem substituir a referência do modelo.
        sources = {}
        for name, item in stable["products"].items():
            path = (folder / item["path"]).resolve(strict=True)
            if not path.is_relative_to(folder.resolve()) or digest(path) != item["sha256"]:
                raise ValueError("Parquet candidato divergente")
            sources[name] = path
        changes = classify(baseline, observations(sources["mart_sgs_credit_stock"]))
    return {"contract": contract["id"], "snapshot_sha256": expected,
            "changes": changes, "reference": [str(r["previsto"]) for r in rows],
            "metrics_sha256": hashlib.sha256(canonical(metrics)).hexdigest()}


def observations(path, forecast=False):
    import pyarrow as pa
    import pyarrow.parquet as pq
    schema = pq.read_schema(path)
    # Os marts usam a mesma unidade para o saldo total.
    if not schema.field("value").type.equals(pa.decimal128(38, 12)):
        raise ValueError("Precisão divergente")
    rows = pq.read_table(path, filters=None if forecast else [("series_code", "=", 20539)]).to_pylist()
    values = {}
    for row in rows:
        month = str(row["competence"])[:7]
        if month < "2007-03":
            continue
        if row["unit"] not in {"R$ milhões", "R$ milhões nominais"} or month in values:
            raise ValueError("Cobertura ou unidade divergente")
        value = row["value"]
        if value is None or not Decimal(value).is_finite() or value <= 0:
            raise ValueError("Valor inválido")
        if forecast and (row["usage"] != "retrospective_univariate_revised_only"
                         or row["point_in_time_eligible"] is not False
                         or row["prospective_eligible"] is not False):
            raise ValueError("Elegibilidade divergente")
        values[month] = str(value)
    return values


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def get(base, path, params=None, binary=False):
    opener = build_opener(ProxyHandler({}), NoRedirect())
    query = "?" + urlencode(params) if params else ""
    host = "127.0.0.1:5000" if base.endswith(":5000") else "127.0.0.1:8000"
    for attempt in range(2):
        try:
            with opener.open(Request(base + path + query, headers={"Host": host}), timeout=5) as response:
                raw = response.read(2_000_001)
                if len(raw) > 2_000_000:
                    raise ValueError("Resposta acima do limite")
                return raw if binary else json.loads(raw)
        except HTTPError as exc:
            if exc.code not in {502, 503, 504} or attempt:
                raise
        except (URLError, TimeoutError):
            if attempt:
                raise
        sleep(0.5)


def registry(base):
    uri = config.registry_artifact_uri()
    name = {"name": config.NAME}
    explicit = get(base, "/api/2.0/mlflow/model-versions/get", name | {"version": config.VERSION})["model_version"]
    alias = get(base, "/api/2.0/mlflow/registered-models/alias", name | {"alias": config.ALIAS})["model_version"]
    for item in (explicit, alias):
        if str(item["version"]) != config.VERSION or item["run_id"] != config.RUN:
            raise ValueError("Versão ou alias divergente")
    run = get(base, "/api/2.0/mlflow/runs/get", {"run_id": config.RUN})["run"]["info"]
    tags = {item["key"]: item["value"] for item in explicit["tags"]}
    if (run["artifact_uri"] != uri or run["status"] != "FINISHED"
        or explicit["source"] != f"runs:/{config.RUN}/model" or tags.get("package_id") != config.PACKAGE):
        raise ValueError("Rastreabilidade do Registry divergente")
    prefix = "/api/2.0/mlflow-artifacts/artifacts/" + uri.removeprefix("mlflow-artifacts:/") + "/model/"
    manifest = get(base, prefix + "integrity.json", binary=True)
    if hashlib.sha256(manifest).hexdigest() != config.PACKAGE_HASH:
        raise ValueError("Manifesto remoto do pacote divergente")
    for name, checksum in json.loads(manifest)["files"].items():
        if hashlib.sha256(get(base, prefix + quote(name), binary=True)).hexdigest() != checksum:
            raise ValueError("Arquivo remoto do pacote divergente")
    return {"version": config.VERSION, "alias": config.ALIAS, "run": config.RUN}


def retrospective(base, evidence):
    if get(base, "/health")["status"] != "ok" or get(base, "/ready")["status"] != "pronto":
        raise ValueError("API indisponível")
    info = get(base, "/api/v1/models/info")
    if (info["versao"], info["run"], info["pacote"], info["prospectivo"]) != (config.VERSION, config.RUN, config.PACKAGE, False):
        raise ValueError("Identidade servida divergente")
    if hashlib.sha256(canonical(get(base, "/api/v1/models/metrics")["metricas"]["final"])).hexdigest() != evidence["metrics_sha256"]:
        raise ValueError("Métricas servidas divergentes")
    verified = []
    for h, target in enumerate(TARGETS, 1):
        result = get(base, "/api/v1/forecast/portfolio", {"horizonte": h})
        delta = abs(Decimal(result["previsto"]) - Decimal(evidence["reference"][h - 1]))
        if ((result["serie"], result["modelo"], result["origem"], result["alvo"], result["horizonte"],
             result["unidade"], result["prospectivo"]) != (20539, "hw_mul", "2025-10", target, h, "R$ milhões nominais", False)
            or not delta.is_finite() or delta > Decimal("0.000001")):
            raise ValueError("Previsão retrospectiva divergente")
        verified.append({"target": target, "abs_error": str(delta), "prediction": result["previsto"]})
    return verified


def inspect_subprocess(root, selected):
    result = subprocess.run([sys.executable,
                             "-m", "src.orchestration.model_lifecycle",
                             str(root), canonical(selected).decode()],
                            cwd=Path(__file__).resolve().parents[2], capture_output=True, timeout=150)
    if result.returncode:
        raise ValueError("Dados, contrato ou artefatos rejeitados")
    return json.loads(result.stdout)


def persist(state, run, selected, evidence, report):
    stable = {"policy": POLICY, "snapshot": selected["snapshot"], "manifest": evidence.get("snapshot_sha256"),
              "contract_sha256": CONTRACT, "package": config.PACKAGE, "version": config.VERSION,
              "configuration": selected}
    identity = hashlib.sha256(canonical(stable)).hexdigest()
    mode = selected.get("mode", "blocked")
    root = state / ("fixtures" if mode == "fixture" or "fixture_case" in selected else "official")
    run_key = hashlib.sha256(run.encode()).hexdigest()
    result = {"identity": identity, "inputs": stable, "dag_run": run, "limitations": LIMITATIONS, **report}
    # Cada tentativa tem seu recibo. Uma recuperação não substitui o diagnóstico anterior.
    attempt = hashlib.sha256(canonical(result)).hexdigest()
    write_once(root / "runs" / run_key / f"{attempt}.json", canonical(result))
    return identity


if __name__ == "__main__":
    print(canonical(inspect_inputs(Path(sys.argv[1]), json.loads(sys.argv[2]))).decode())
