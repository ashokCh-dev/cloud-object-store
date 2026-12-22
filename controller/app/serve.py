"""Start the server, with TLS when TLS_CERT and TLS_KEY are set."""
import uvicorn

from . import config

if __name__ == "__main__":
    # One process only: the maintenance loop and its locks live in this process.
    uvicorn.run("app.main:app", host="0.0.0.0", port=config.PORT,
                ssl_certfile=config.TLS_CERT or None, ssl_keyfile=config.TLS_KEY or None,
                timeout_graceful_shutdown=5,
                timeout_keep_alive=75)  # longer than clients reuse an idle connection, or a request can meet a closing one
