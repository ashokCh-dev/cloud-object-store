"""Start the server, with TLS when TLS_CERT and TLS_KEY are set."""
import uvicorn

from . import config

if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=config.PORT, access_log=False,
                ssl_certfile=config.TLS_CERT or None, ssl_keyfile=config.TLS_KEY or None, timeout_graceful_shutdown=5,
                timeout_keep_alive=75)  # longer than the controller reuses an idle connection
