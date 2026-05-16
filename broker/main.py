import os

import uvicorn

if __name__ == "__main__":
    host = os.environ.get("BROKER_HOST", "0.0.0.0")
    port = int(os.environ.get("BROKER_PORT", "8080"))
    uvicorn.run(
        "broker.api:app",
        host=host,
        port=port,
        reload=os.environ.get("BROKER_RELOAD", "0") == "1",
    )
