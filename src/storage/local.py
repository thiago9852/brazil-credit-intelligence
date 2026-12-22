"""Publicação de arquivos completos sem substituir versões existentes."""

import hashlib
import os
from pathlib import Path


def file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def publish_file(temporary: Path, destination: Path, checksum: str) -> None:
    """Publica um arquivo temporário verificado no mesmo sistema de arquivos."""
    try:
        if os.name == "nt":
            temporary.rename(destination)
        else:
            os.link(temporary, destination)
    except FileExistsError:
        if file_sha256(destination) != checksum:
            raise ValueError(f"Conteúdo divergente no arquivo existente {destination}") from None
