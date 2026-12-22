"""Ciclo de vida e fronteira HTTP local."""
from contextlib import asynccontextmanager
import logging
from src.api.startup import stage

with stage("imports"):
    from fastapi import FastAPI, HTTPException, Request
    from fastapi.exceptions import RequestValidationError
    from fastapi.responses import JSONResponse
    from starlette.middleware.trustedhost import TrustedHostMiddleware
    from src.api import config, repository
    from src.api.routes import router

logger=logging.getLogger(__name__)


def create_app(repo=repository):
    @asynccontextmanager
    async def lifespan(app):
        state=app.state.components={}
        for name in ("gold","experiments","model"):
            try:
                if name=="model":
                    if "experiments" not in state:
                        continue
                    state[name]=repo.model(state["experiments"],config.TRACKING)
                else:
                    state[name]=getattr(repo,name)(config.ROOT)
            except Exception as exc:
                logger.warning("Componente indisponível: %s (%s)",name,type(exc).__name__)
        with stage("startup_lifespan"):
            pass
        yield

    app=FastAPI(title="Brazil Credit Intelligence",version="1.0.0",lifespan=lifespan,debug=False)
    app.add_middleware(TrustedHostMiddleware,allowed_hosts=["127.0.0.1","localhost"])
    app.include_router(router)

    @app.middleware("http")
    async def query_limits(request:Request, call_next):
        pairs=request.query_params.multi_items()
        if (len(request.scope["query_string"])>1024 or len({k for k,_ in pairs})!=len(pairs)
            or (pairs and request.url.path in {"/health","/ready"})):
            return JSONResponse({"erro":"Parâmetros inválidos"},422)
        try:
            return await call_next(request)
        except Exception as exc:
            logger.error("Falha interna (%s)", type(exc).__name__)
            return JSONResponse({"erro": "Falha interna"}, 500)

    @app.exception_handler(RequestValidationError)
    async def invalid(request,exc):
        return JSONResponse({"erro":"Parâmetros inválidos"},422)

    @app.exception_handler(HTTPException)
    async def http_error(request,exc):
        return JSONResponse({"erro":exc.detail},exc.status_code)

    @app.get("/health")
    def health():
        return {"status":"ok"}

    @app.get("/ready")
    def ready(request:Request):
        components={name:name in request.app.state.components for name in ("gold","experiments","model")}
        return JSONResponse({"status":"pronto" if all(components.values()) else "degradado",
                             "componentes":components,"mlflow":"verificado_no_startup" if components["model"] else "modelo_nao_validado"},
                            200 if all(components.values()) else 503)
    return app


app=create_app()
