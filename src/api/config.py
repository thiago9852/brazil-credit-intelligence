"""Identidades autorizadas e configuração externa da API."""
import os
from pathlib import Path
import re

ROOT = Path(os.getenv("BCI_API_ROOT", str(Path.cwd())))
TRACKING = os.getenv("BCI_API_TRACKING", "http://127.0.0.1:5000")
NAME = "brazil-credit-portfolio-forecast"
VERSION = "1"
ALIAS = "retrospective-validated"
RUN = os.getenv("BCI_API_RUN_ID", "")
EXPERIMENT_ID = os.getenv("BCI_API_EXPERIMENT_ID", "")
PACKAGE = "4acc0aa058a323c5b69ddfbaf13d48b6cbc017232234fc1babd51daaaf86b2b0"
PACKAGE_HASH = "d9d99d6fb629ea22f75b50b919c32899aa8994b58c6868eb691bf6b65989f855"
FINAL_MANIFEST = "afffd002d9bb86a04289038a016b18b70c9ad03b1bc2bc709491d2df7f36ca4b"


def registry_artifact_uri() -> str:
    """Exige a identidade autorizada antes de consultar artefatos do Registry."""
    if not re.fullmatch(r"[0-9a-f]{32}", RUN) or not re.fullmatch(r"[0-9]+", EXPERIMENT_ID):
        raise ValueError("Identidade do Registry ausente ou inválida")
    return f"mlflow-artifacts:/{EXPERIMENT_ID}/{RUN}/artifacts"
