import os
from pathlib import Path
from urllib.parse import quote

password = quote(Path("/run/secrets/tracking_password").read_text().strip(), safe="")
if not password:
    raise ValueError("Senha do backend ausente")
os.environ["MLFLOW_BACKEND_STORE_URI"] = f"postgresql+psycopg2://mlflow:{password}@tracking-db/mlflow"
os.execvp("mlflow", [
    "mlflow", "server", "--host", "0.0.0.0", "--port", "5000", "--workers", "1",
    "--allowed-hosts", "127.0.0.1:5000,localhost:5000,tracking:5000",
    "--cors-allowed-origins", "http://127.0.0.1:5000,http://localhost:5000",
    "--serve-artifacts", "--artifacts-destination", "/artifacts",
    "--default-artifact-root", "mlflow-artifacts:/",
])
