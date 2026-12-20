from fastapi import FastAPI
from orchestra_common.health import health_app, load
from .config import Settings


def create_app() -> FastAPI:
    settings = load(Settings)
    return health_app("api", settings, settings.cache_host)
