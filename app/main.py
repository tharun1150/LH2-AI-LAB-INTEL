from fastapi import FastAPI

app = FastAPI(title="LH2 AI Lab Intel")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
