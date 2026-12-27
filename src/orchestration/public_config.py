"""Gera configurações e credenciais descartáveis para o Compose local."""

import argparse
import os
from pathlib import Path
from secrets import token_hex


def create_config(directory: Path) -> Path:
    directory = directory.resolve()
    checkout = Path(__file__).resolve().parents[2]
    if directory.is_relative_to(checkout):
        raise ValueError("Escolha um diretório novo, fora do checkout")
    if any(character in directory.as_posix() for character in ("'", "\r", "\n")):
        raise ValueError("Use um caminho de configuração sem apóstrofos ou quebras de linha")
    directory.mkdir(mode=0o700)
    password = directory / "tracking-password"
    with password.open("x", encoding="utf-8") as stream:
        stream.write(token_hex(32) + "\n")
    # O segredo é montado também para o usuário não privilegiado do Tracking.
    password.chmod(0o444)
    config = directory / "compose.env"
    entries = {
        "BCI_PUBLIC_AIRFLOW_DB_PASSWORD": token_hex(32),
        "BCI_PUBLIC_AIRFLOW_UI_PASSWORD": token_hex(24),
        "BCI_PUBLIC_AIRFLOW_API_SECRET": token_hex(32),
        "BCI_PUBLIC_AIRFLOW_JWT": token_hex(32),
        "BCI_PUBLIC_TRACKING_PASSWORD_FILE": f"'{password.as_posix()}'",
    }
    descriptor = os.open(config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        stream.writelines(f"{name}={value}\n" for name, value in entries.items())
    return config


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(create_config(args.directory))
    except (ValueError, OSError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
