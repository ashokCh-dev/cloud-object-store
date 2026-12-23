"""Which certificates to trust when calling workers and other controllers."""
import ssl

from . import config


def context() -> ssl.SSLContext | bool:
    return ssl.create_default_context(cafile=config.TLS_CA) if config.TLS_CA else True
