"""Seleção de manifestos Silver fixada por hash e autorizada pela política de manifestos."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path

from src.orchestration import policy
from src.storage.local import file_sha256


@dataclass(frozen=True)
class Selection:
    source: str
    bronze: Path
    silver: Path
    bronze_hash: str
    silver_hash: str
    origin: str
    environment: str = "isolated_test"

    def document(self) -> dict:
        return policy.expected_document(self.source, self.origin, self.environment,
                                        self.bronze_hash, self.silver_hash)

    def as_list(self) -> list[str]:
        return [self.source, str(self.bronze), str(self.silver), self.bronze_hash, self.silver_hash,
                self.origin, self.environment]

    @classmethod
    def from_list(cls, values: list[str]) -> "Selection":
        source, bronze, silver, bronze_hash, silver_hash, origin, environment = values
        return cls(source, Path(bronze), Path(silver), bronze_hash, silver_hash, origin, environment)

    def verify(self, root: Path, source: str, *, token: bool = True) -> None:
        """Reverifica isolamento, caminhos, hashes e o token de autorização da entrada fixada."""
        policy.check_isolation(self.environment, root)
        root = root.resolve(strict=True)
        if (source != self.source
                or any(not p.is_relative_to(root) or p.resolve(strict=True) != p for p in (self.bronze, self.silver))):
            raise ValueError("Origem ou caminhos da seleção Silver inválidos")
        expected = self.document()
        if file_sha256(self.silver) != self.silver_hash or file_sha256(self.bronze) != self.bronze_hash:
            raise ValueError("Hash da seleção Silver divergente")
        if token:
            path = root / "authorizations" / f"{self.silver_hash}.json"
            if path.resolve(strict=True) != path or json.loads(path.read_bytes()) != expected:
                raise ValueError("Autorização da seleção Silver ausente ou divergente")


def select_fixture(source: str, root: Path, bronze: Path, silver: Path) -> Selection:
    return policy.authorize(source, root, bronze, silver, origin="fixture", environment="isolated_test")


def select_incremental(source: str, root: Path, bronze: Path, silver: Path) -> Selection:
    return policy.authorize(source, root, bronze, silver, origin="approved_incremental", environment="official")
