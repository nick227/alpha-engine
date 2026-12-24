"""Run: python -m app.research.research_api"""
from __future__ import annotations

import os

import uvicorn

if __name__ == "__main__":
    host = os.environ.get("RESEARCH_API_HOST", "127.0.0.1")
    port = int(os.environ.get("RESEARCH_API_PORT", "8091"))
    uvicorn.run("app.research.research_api.app:app", host=host, port=port, factory=False)
