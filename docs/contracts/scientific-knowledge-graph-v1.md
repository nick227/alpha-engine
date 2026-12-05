# Scientific Knowledge Graph Contract (`alpha-engine-scientific-knowledge-graph/v1`)

Read-only directed knowledge graph connecting datasets, pre-registered & commissioned hypotheses, experiments, empirical findings, negative results, and follow-up open questions (`app/research/knowledge_graph.py`).

## Endpoint

- `GET /api/research/graph` (requires `X-Internal-Key`, read-only)
- Query parameters:
  - `node_type`: `dataset | hypothesis | experiment | finding | discovery | open_question`
  - `focus_node`: exact node ID for BFS ego-subgraph traversal
  - `depth`: `1 | 2` (default `1`)
  - `family`: filter nodes by research family
  - `status`: filter nodes by verdict/status (`supported`, `not_supported`, `tentative`, `open`, `published`, etc.)

## Referential Integrity & Provenance

- Every edge endpoint (`source`, `target`) is guaranteed to exist in the node index, and every evidence node carries a reproducible `source_ref`.
- Live commissioned experiments in SQLite (`commissioned_experiments`, `commissioned_experiment_results`) automatically join the graph as `hypothesis`, `experiment`, `finding`, `tested_by`, `uses_dataset`, `supports`/`contradicts`/`inconclusive_on` edges.
