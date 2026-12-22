import json
import re

PERSONAL = re.compile(r"(?i)[a-z]:[\\/]users[\\/]|/(?:home|mnt/c/users)/|[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}")
SECRET = re.compile(
    r"-----BEGIN [^-]*PRIVATE KEY-----|"
    r"(?:AccountKey|SharedAccessSignature|client_secret|password|access_token|authorization)"
    r"\s*[\"']?\s*[:=]\s*[\"']?[^\s;\x22\x27]{8,}|[?&]sig=[A-Za-z0-9%]{12,}|"
    r"eyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}", re.I
)


def clean(value):
    if isinstance(value, dict):
        return {key: clean(item) for key, item in value.items()}
    if isinstance(value, list):
        return [clean(item) for item in value]
    if isinstance(value, str) and PERSONAL.search(value):
        return "[caminho local omitido]"
    return value


def review(payload: bytes) -> None:
    def strings(value):
        if isinstance(value, dict):
            for key, item in value.items():
                yield key
                yield from strings(item)
        elif isinstance(value, list):
            for item in value:
                yield from strings(item)
        elif isinstance(value, str):
            yield value

    if any(PERSONAL.search(item) or SECRET.search(item) for item in strings(json.loads(payload))):
        raise ValueError("A revisão detectou conteúdo potencialmente pessoal ou sensível")


