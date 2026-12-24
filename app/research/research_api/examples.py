"""Starter catalog comparison examples."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException

from app.research.research_examples import list_examples, load_example

router = APIRouter()


@router.get("/examples")
def api_list_examples() -> dict[str, Any]:
    return {"examples": list_examples()}


@router.get("/examples/{example_id}")
def api_get_example(example_id: str) -> dict[str, Any]:
    example = load_example(example_id)
    if example is None:
        raise HTTPException(404, "example not found")
    return example
