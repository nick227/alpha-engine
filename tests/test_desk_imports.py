"""Private upload tasks stay owner-scoped on the local research host."""
from __future__ import annotations

from app.research.desk_imports import apply_task

pytest_plugins = ["tests.research_api_support"]


def test_preview_and_import_task(api_env, monkeypatch, tmp_path) -> None:
    monkeypatch.setattr("app.research.owner_store.PRIVATE_ROOT", tmp_path / "private")
    csv = "date,value\n2018-01-02,1\n2018-01-03,2\n2018-01-04,3\n"
    preview = apply_task({
        "owner_id": "alice", "kind": "preview",
        "body": {"filename": "a.csv", "content": csv, "pasted": True},
    })
    assert preview["ok"] is True
    imported = apply_task({
        "owner_id": "alice", "kind": "import",
        "body": {"filename": "a.csv", "content": csv, "pasted": True, "name": "owned",
                 "confirm": True, "mapping": preview["payload"]["proposal"]["mapping"]},
    })
    assert imported["ok"] is True
    dataset_id = imported["payload"]["datasets"][0]["dataset_id"]
    denied = apply_task({"owner_id": "bob", "kind": "delete", "dataset_id": dataset_id, "body": {}})
    assert denied["ok"] is False
    deleted = apply_task({"owner_id": "alice", "kind": "delete", "dataset_id": dataset_id, "body": {}})
    assert deleted["ok"] is True
