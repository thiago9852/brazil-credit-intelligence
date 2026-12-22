"""Transferências imutáveis e verificadas em um container privado existente."""

import hashlib
import logging
import os
import re
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryFile

from azure.core import MatchConditions
from azure.core.exceptions import AzureError, ResourceExistsError, ResourceNotFoundError
from azure.identity import CertificateCredential, DefaultAzureCredential
from azure.storage.blob import ContainerClient, ExponentialRetry

from src.storage.local import publish_file

LOG = logging.getLogger(__name__)
SHA256 = re.compile(r"[0-9a-f]{64}")
ACCOUNT_NAME = re.compile(r"[a-z0-9]{3,24}")
CONTAINER_NAME = re.compile(r"[a-z0-9](?:[a-z0-9]|-(?=[a-z0-9])){1,61}[a-z0-9]")


class StorageError(RuntimeError):
    """Falha do armazenamento ou conflito de conteúdo."""


class BlobMissing(StorageError):
    """O Azure confirmou que o objeto solicitado está ausente."""


def validate_name(name: str) -> None:
    if (any(part in {"", ".", ".."} for part in name.split("/"))
            or any(character in name for character in "\\?#")
            or any(not character.isprintable() for character in name)):
        raise ValueError("Informe um nome de blob relativo, com separadores /")


@contextmanager
def azure_operation(operation: str) -> Iterator[None]:
    try:
        yield
    except AzureError as exc:
        # Mensagens do SDK podem incluir URLs ou detalhes de autenticação.
        status = getattr(exc, "status_code", None)
        detail = type(exc).__name__ if status is None else f"{type(exc).__name__}, HTTP {status}"
        LOG.error("Azure Blob: %s falhou (%s)", operation, detail)
        raise StorageError(f"{operation} falhou no Azure Blob ({detail})") from None


class AzureBlobStorage:
    def __init__(self, container: ContainerClient) -> None:
        self._container = container

    @classmethod
    @contextmanager
    def from_env(cls) -> Iterator["AzureBlobStorage"]:
        with DefaultAzureCredential(exclude_interactive_browser_credential=True) as credential:
            with cls._connect(credential) as storage:
                yield storage

    @classmethod
    @contextmanager
    def from_airflow_certificate(cls) -> Iterator["AzureBlobStorage"]:
        tenant = os.getenv("AZURE_TENANT_ID", "")
        client = os.getenv("AZURE_CLIENT_ID", "")
        path = os.getenv("AZURE_CLIENT_CERTIFICATE_PATH", "")
        guid = r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"
        if not re.fullmatch(guid, tenant) or not re.fullmatch(guid, client):
            raise StorageError("Tenant ID e Client ID dedicados são obrigatórios")
        if not path or not Path(path).is_file():
            raise StorageError("Arquivo do certificado dedicado ausente")
        with azure_operation("autenticação por certificado"):
            try:
                credential = CertificateCredential(tenant, client, certificate_path=path)
            except (ValueError, OSError):
                raise StorageError("Certificado dedicado inválido ou ilegível") from None
            with credential:
                credential.get_token("https://storage.azure.com/.default")
                with cls._connect(credential) as storage:
                    yield storage

    @classmethod
    @contextmanager
    def _connect(cls, credential) -> Iterator["AzureBlobStorage"]:
        account = os.environ.get("AZURE_STORAGE_ACCOUNT", "")
        container = os.environ.get("AZURE_STORAGE_CONTAINER", "scr-credit-data")
        if not ACCOUNT_NAME.fullmatch(account) or not CONTAINER_NAME.fullmatch(container):
            raise ValueError("Configure AZURE_STORAGE_ACCOUNT e AZURE_STORAGE_CONTAINER com nomes válidos")
        retry = ExponentialRetry(
            initial_backoff=1, increment_base=2, random_jitter_range=1,
            retry_total=3, retry_connect=3, retry_read=3, retry_status=3,
        )
        with ContainerClient(
            account_url=f"https://{account}.blob.core.windows.net",
            container_name=container,
            credential=credential,
            retry_policy=retry,
            connection_timeout=10,
            read_timeout=30,
        ) as client:
            yield cls(client)

    def upload(self, source: Path, name: str, *, expected_sha256: str | None = None) -> str:
        """Cria o blob ou confirma que o blob existente contém os mesmos bytes."""
        validate_name(name)
        blob = self._container.get_blob_client(name)
        # O snapshot mantém o hash associado ao fluxo mesmo se a origem mudar.
        with TemporaryFile() as snapshot:
            with source.open("rb") as stream:
                shutil.copyfileobj(stream, snapshot)
            length = snapshot.tell()
            snapshot.seek(0)
            checksum = hashlib.file_digest(snapshot, "sha256").hexdigest()
            if expected_sha256 is not None and checksum != expected_sha256:
                raise StorageError(f"SHA-256 da origem diverge do aprovado: {name}")
            snapshot.seek(0)
            with azure_operation("upload"):
                try:
                    blob.upload_blob(
                        snapshot, length=length, overwrite=False,
                        metadata={"sha256": checksum}, validate_content=True,
                    )
                except ResourceExistsError:
                    LOG.info("Verificando blob existente %s", name)
            self.verify(name, expected_sha256=checksum)
        LOG.info("Upload confirmado para %s", name)
        return checksum

    def list_blobs(self, prefix: str = "") -> Iterator[str]:
        with azure_operation("listagem"):
            for blob in self._container.list_blobs(name_starts_with=prefix):
                yield blob.name

    def _read_verified(
        self, name: str, expected_sha256: str | None, write: Callable[[bytes], int] | None = None,
    ) -> str:
        validate_name(name)
        blob = self._container.get_blob_client(name)
        with azure_operation("leitura"):
            try:
                properties = blob.get_blob_properties()
            except ResourceNotFoundError as exc:
                if exc.error_code == "BlobNotFound":
                    raise BlobMissing(f"Blob ausente: {name}") from None
                raise
            checksum = (properties.metadata or {}).get("sha256", "")
            if not SHA256.fullmatch(checksum):
                raise StorageError(f"Blob sem metadado SHA-256 válido: {name}")
            if expected_sha256 is not None and checksum != expected_sha256:
                raise StorageError(f"SHA-256 esperado diverge do metadado do blob: {name}")
            downloader = blob.download_blob(
                etag=properties.etag, match_condition=MatchConditions.IfNotModified,
                validate_content=True,
            )
            digest = hashlib.sha256()
            for chunk in downloader.chunks():
                digest.update(chunk)
                if write is not None:
                    write(chunk)
            if digest.hexdigest() != checksum:
                raise StorageError(f"SHA-256 divergente após transferência: {name}")
            return checksum

    def verify(self, name: str, *, expected_sha256: str | None = None) -> str:
        """Verifica os bytes remotos e devolve o SHA-256 calculado."""
        return self._read_verified(name, expected_sha256)

    def download(self, name: str, destination: Path, *, expected_sha256: str | None = None) -> str:
        """Grava localmente após validar a transferência e preserva arquivos divergentes."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        stream = NamedTemporaryFile(dir=destination.parent, delete=False)
        temporary = Path(stream.name)
        try:
            with stream:
                checksum = self._read_verified(name, expected_sha256, stream.write)
            publish_file(temporary, destination, checksum)
        finally:
            temporary.unlink(missing_ok=True)
        LOG.info("Download confirmado para %s", name)
        return checksum
