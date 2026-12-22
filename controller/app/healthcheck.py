"""Container health check: is this server answering on its own port?"""
import ssl
import urllib.request

from . import config

# Only talks to itself over loopback, where the certificate's host name does not apply.
ctx = ssl._create_unverified_context() if config.TLS_CERT else None
scheme = "https" if config.TLS_CERT else "http"
urllib.request.urlopen(f"{scheme}://127.0.0.1:{config.PORT}/health", timeout=2, context=ctx)
