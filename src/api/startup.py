"""Medições de startup com rótulos fixos e sem dados de entrada."""
from contextlib import contextmanager
import logging
from time import perf_counter


@contextmanager
def stage(name: str):
    logger = logging.getLogger("uvicorn.error")
    started = perf_counter()
    logger.info("startup stage=%s status=start", name)
    try:
        yield
    except Exception as exc:
        logger.warning("startup stage=%s status=failed duration_ms=%.1f error=%s",
                       name, (perf_counter() - started) * 1000, type(exc).__name__)
        raise
    else:
        logger.info("startup stage=%s status=ok duration_ms=%.1f",
                    name, (perf_counter() - started) * 1000)
