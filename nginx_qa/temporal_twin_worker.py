"""Read-only reference model for the operator smoke / integration contract.

This is not a physiological or predictive model. It proves authenticated
delivery of a pinned node's parameters and links, without logging their values.
"""
import os
import time

from fastapi import FastAPI
from fastapi.responses import JSONResponse
import uvicorn

from .temporal_twin import TwinError, name, sha
from .temporal_twin_client import Client
from .temporal_twin_organs import model
from .temporal_twin_physiology import check_local


def main():
    client = Client(os.environ["TWIN_ENDPOINT"], os.environ["TWIN_NODE_TOKEN_FILE"], allow_plaintext=True)
    twin, node, snapshot = name(os.environ["TWIN_ID"]), name(os.environ["TWIN_NODE"]), sha(os.environ["TWIN_SNAPSHOT"])
    path = f"/v1/twins/{twin}/snapshots/{snapshot}/nodes/{node}"
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/healthz")
    def health():
        try:
            data = client.call("GET", path)
            if data["snapshot"] != snapshot or data["node"] != node:
                raise TwinError("PROJECTION_MISMATCH")
            if data["state"]["kind"] == "organ-model":
                projection = data["organ_model"]
                if (projection["model"] != "synthetic-organ-v1" or projection["validated"] is not False
                        or not 1 <= len(projection["inputs"]) <= 32
                        or [model(data["state"], signal) for signal in projection["inputs"]] != projection["outputs"]):
                    raise TwinError("ORGAN_MODEL_MISMATCH")
                if "physiology" in data:
                    check_local(data["physiology"], node, data["state"]["module"],
                                organ=data["state"], inputs=projection["inputs"])
        except (TwinError, KeyError, ValueError):
            return JSONResponse({"ready": False}, status_code=503)
        return {"ready": True}
    uvicorn.run(app, host="0.0.0.0", port=8080, access_log=False, log_level="warning")


if __name__ == "__main__":
    main()
