import json
import math
import re
import threading
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pgmpy.factors.discrete import TabularCPD
from pgmpy.inference import VariableElimination
from pgmpy.models import DiscreteBayesianNetwork
from pydantic import BaseModel

from network import (
    NetworkError,
    check_complete,
    column_count,
    remap_child_cpt,
    validate_node,
    zero_cpt,
)

# ── Project storage ──────────────────────────────────────────────────────────

PROJECTS_DIR = Path("projects")
PROJECTS_DIR.mkdir(exist_ok=True)

_connections: dict[str, duckdb.DuckDBPyConnection] = {}
DEFAULT_PROJECT = "default"

# Endpoints run in a thread pool but share one connection per project, so
# requests must not interleave inside each other's transactions.
_lock = threading.RLock()


def _init_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Create tables in a freshly opened (or existing) project DB."""
    # Migration: drop legacy single-table schema if present
    conn.execute("DROP TABLE IF EXISTS nodes")

    # Migration: rename category column/table → label
    try:
        conn.execute("ALTER TABLE node RENAME COLUMN category TO label")
    except Exception:
        pass
    try:
        conn.execute("ALTER TABLE category RENAME TO label")
    except Exception:
        pass

    conn.execute("CREATE SEQUENCE IF NOT EXISTS node_id_seq START 1")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS node (
            id         INTEGER DEFAULT nextval('node_id_seq') PRIMARY KEY,
            name       VARCHAR UNIQUE NOT NULL,
            states     VARCHAR[],
            label      VARCHAR DEFAULT '',
            properties VARCHAR DEFAULT '{}'
        )
    """)
    conn.execute("ALTER TABLE node ADD COLUMN IF NOT EXISTS label VARCHAR DEFAULT ''")
    conn.execute("ALTER TABLE node ADD COLUMN IF NOT EXISTS properties VARCHAR DEFAULT '{}'")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS relation (
            source   INTEGER NOT NULL,
            target   INTEGER NOT NULL,
            position INTEGER NOT NULL DEFAULT 0,
            label    VARCHAR DEFAULT '',
            PRIMARY KEY (source, target)
        )
    """)
    conn.execute("ALTER TABLE relation ADD COLUMN IF NOT EXISTS label VARCHAR DEFAULT ''")
    conn.execute("ALTER TABLE relation ADD COLUMN IF NOT EXISTS properties VARCHAR DEFAULT '{}'")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS cpt (
            node_id     INTEGER NOT NULL,
            col_index   INTEGER NOT NULL,
            state_index INTEGER NOT NULL,
            probability DOUBLE  NOT NULL DEFAULT 0.0,
            PRIMARY KEY (node_id, col_index, state_index)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS label (
            name  VARCHAR PRIMARY KEY,
            color VARCHAR NOT NULL DEFAULT '#ffffcc'
        )
    """)


def _validate_project(name: str) -> None:
    if not re.match(r'^[a-zA-Z0-9_-]+$', name):
        raise HTTPException(status_code=400, detail=f"Invalid project name: '{name}'")


def _get_conn(project: str) -> duckdb.DuckDBPyConnection:
    _validate_project(project)
    if project not in _connections:
        db_path = PROJECTS_DIR / f"{project}.duckdb"
        conn = duckdb.connect(str(db_path))
        _init_schema(conn)
        _connections[project] = conn
    return _connections[project]


@contextmanager
def _open_project(project: str):
    """Exclusive access to a project; all changes are committed or none are."""
    with _lock:
        conn = _get_conn(project)
        conn.execute("BEGIN TRANSACTION")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")


# ── App lifecycle ────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(_app: FastAPI):
    _get_conn(DEFAULT_PROJECT)    # ensure at least one project exists on startup
    yield
    for c in _connections.values():
        c.close()


app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(NetworkError)
def network_error_handler(_request: Request, exc: NetworkError):
    return JSONResponse(status_code=422, content={"detail": str(exc)})


# ── Helpers ──────────────────────────────────────────────────────────────────

def normalize_cpt(cpt: list) -> list:
    """Scale each column to sum to 1. Columns must not be empty (see check_complete)."""
    sums = [sum(col) for col in zip(*cpt)]
    return [[p / total for p, total in zip(row, sums)] for row in cpt]


def _write_cpt(conn: duckdb.DuckDBPyConnection, node_int_id: int, cpt: list) -> None:
    conn.execute("DELETE FROM cpt WHERE node_id = ?", (node_int_id,))
    conn.executemany(
        "INSERT INTO cpt (node_id, col_index, state_index, probability) VALUES (?, ?, ?, ?)",
        [
            (node_int_id, c, r, float(prob))
            for r, row in enumerate(cpt)
            for c, prob in enumerate(row)
        ],
    )


def _node_id(conn: duckdb.DuckDBPyConnection, name: str) -> int | None:
    row = conn.execute("SELECT id FROM node WHERE name = ?", (name,)).fetchone()
    return row[0] if row else None


def _detach_parent(conn: duckdb.DuckDBPyConnection, parent: str, child: str, graph: dict) -> dict:
    """Remove one parent and reset the child's CPT, whose columns no longer apply."""
    parents = [p for p in graph[child]["parents"] if p != parent]
    states = {p: graph[p]["states"] for p in parents}
    cpt = zero_cpt(len(graph[child]["states"]), column_count(parents, states))
    child_id = _node_id(conn, child)
    conn.execute(
        "DELETE FROM relation WHERE source = ? AND target = ?",
        (_node_id(conn, parent), child_id),
    )
    _write_cpt(conn, child_id, cpt)
    return {"parents": parents, "cpt": cpt}


def _load_graph(conn: duckdb.DuckDBPyConnection) -> tuple[dict, list, dict, dict]:
    """
    Read all nodes, relations, and CPT rows from a project connection.

    Returns:
        node_dict: {name -> {states, parents, cpt, label, properties}} where cpt is a 2D list.
                   CPT dimensions are derived from current parent cardinalities;
                   missing entries are zero-filled (preserves what fits).
        relations_raw: list of (source_name, target_name) tuples.
    """
    nodes_raw = conn.execute("SELECT id, name, states, label, properties FROM node").fetchall()
    # ORDER BY position preserves the parent ordering used when CPT was created
    relations_raw = conn.execute("""
        SELECT n1.name, n2.name, r.label, r.properties
        FROM relation r
        JOIN node n1 ON r.source = n1.id
        JOIN node n2 ON r.target = n2.id
        ORDER BY r.target, r.position
    """).fetchall()
    cpt_raw = conn.execute("""
        SELECT n.name, c.col_index, c.state_index, c.probability
        FROM cpt c
        JOIN node n ON c.node_id = n.id
    """).fetchall()

    node_states = {row[1]: list(row[2]) for row in nodes_raw}

    edge_labels: dict[tuple[str, str], str] = {}
    edge_props: dict[tuple[str, str], dict] = {}
    parent_map: dict[str, list[str]] = {}
    for source, target, edge_lbl, edge_props_json in relations_raw:
        parent_map.setdefault(target, []).append(source)
        edge_labels[(source, target)] = edge_lbl or ""
        edge_props[(source, target)] = json.loads(edge_props_json or '{}')

    cpt_map: dict[str, dict[tuple, float]] = {}
    for name, col_idx, state_idx, prob in cpt_raw:
        cpt_map.setdefault(name, {})[(col_idx, state_idx)] = prob

    node_dict: dict[str, dict] = {}
    for _, name, states, lbl, properties_json in nodes_raw:
        states = list(states)
        parents = parent_map.get(name, [])

        n_cols = 1
        for p in parents:
            card = len(node_states.get(p, []))
            n_cols *= card if card > 0 else 1

        stored = cpt_map.get(name, {})
        cpt = [
            [stored.get((c, r), 0.0) for c in range(n_cols)]
            for r in range(len(states))
        ]
        props = json.loads(properties_json or '{}')
        node_dict[name] = {
            "states": states,
            "parents": parents,
            "cpt": cpt,
            "label": lbl or "",
            "properties": props,
        }

    return node_dict, relations_raw, edge_labels, edge_props


# ── Pydantic models ──────────────────────────────────────────────────────────

class NodeData(BaseModel):
    id: str
    states: list[str]
    parents: list[str]
    cpt: list[list[float]]
    label: str = ""
    properties: dict = {}


class InferenceRequest(BaseModel):
    evidence: dict[str, str]


class ProjectCreate(BaseModel):
    name: str


class LabelData(BaseModel):
    name: str
    color: str


class EdgeData(BaseModel):
    from_id: str
    to_id: str
    label: str = ""
    properties: dict = {}


# ── Project endpoints ────────────────────────────────────────────────────────

@app.get("/projects")
def list_projects():
    """Return all project names (one per .duckdb file in projects/)."""
    names = sorted(p.stem for p in PROJECTS_DIR.glob("*.duckdb"))
    if not names:
        names = [DEFAULT_PROJECT]
    return names


@app.post("/projects")
def create_project(body: ProjectCreate):
    with _lock:
        _get_conn(body.name)   # creates the file + schema if new
    return {"status": "created", "name": body.name}


@app.delete("/projects/{name}")
def delete_project(name: str):
    _validate_project(name)
    if name == DEFAULT_PROJECT:
        raise HTTPException(status_code=400, detail="Cannot delete the default project")
    with _lock:
        if name in _connections:
            _connections[name].close()
            del _connections[name]
        db_path = PROJECTS_DIR / f"{name}.duckdb"
        db_path.unlink(missing_ok=True)
    return {"status": "deleted", "name": name}


# ── Network endpoints ────────────────────────────────────────────────────────

@app.get("/labels")
def get_labels(project: str = Query(DEFAULT_PROJECT)):
    with _open_project(project) as conn:
        return dict(conn.execute("SELECT name, color FROM label").fetchall())


@app.post("/label")
def save_label(lbl: LabelData, project: str = Query(DEFAULT_PROJECT)):
    with _open_project(project) as conn:
        conn.execute(
            "INSERT INTO label (name, color) VALUES (?, ?)"
            " ON CONFLICT (name) DO UPDATE SET color = EXCLUDED.color",
            (lbl.name, lbl.color),
        )
    return {"status": "success"}


@app.post("/edge")
def save_edge(edge: EdgeData, project: str = Query(DEFAULT_PROJECT)):
    with _open_project(project) as conn:
        updated = conn.execute(
            "UPDATE relation SET label = ?, properties = ? WHERE source = ? AND target = ?"
            " RETURNING source",
            (
                edge.label,
                json.dumps(edge.properties),
                _node_id(conn, edge.from_id),
                _node_id(conn, edge.to_id),
            ),
        ).fetchall()
        if not updated:
            raise HTTPException(status_code=404, detail="Edge not found")
    return {"status": "success"}


@app.get("/network")
def get_network(project: str = Query(DEFAULT_PROJECT)):
    with _open_project(project) as conn:
        node_dict, relations_raw, edge_labels, edge_props = _load_graph(conn)
        label_colors = dict(conn.execute("SELECT name, color FROM label").fetchall())
    nodes, edges = [], []

    for name, data in node_dict.items():
        lbl = data["label"]
        node_color = label_colors.get(lbl, "#ffffcc") if lbl else "#ffffcc"
        nodes.append({
            "id": name,
            "states": data["states"],
            "parents": data["parents"],
            "cpt": data["cpt"],
            "label": lbl,
            "properties": data["properties"],
            "shape": "box",
            "color": node_color,
            "font": {"align": "left", "face": "monospace"},
        })

    for source, target, *_ in relations_raw:
        edge_lbl = edge_labels.get((source, target), "")
        edges.append({
            "from": source,
            "to": target,
            "arrows": "to",
            "title": f"{source} ➔ {target}" + (f" [{edge_lbl}]" if edge_lbl else ""),
            "edgeLabel": edge_lbl,
            "properties": edge_props.get((source, target), {}),
        })

    return {"nodes": nodes, "edges": edges, "labels": label_colors}


@app.post("/node")
def save_node(node: NodeData, project: str = Query(DEFAULT_PROJECT)):
    """Create or update a node.

    If its states changed, the CPTs of its children are realigned; those are
    returned in `updated_nodes`.
    """
    with _open_project(project) as conn:
        graph, *_ = _load_graph(conn)
        # Names are unique case-insensitively
        conflict = next(
            (n for n in graph if n != node.id and n.lower() == node.id.lower()), None
        )
        if node.id not in graph and conflict:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Node name '{node.id}' conflicts with existing node '{conflict}'. "
                    "Node names must be unique case-insensitively."
                ),
            )
        validate_node(node.id, node.states, node.parents, node.cpt, graph)

        updated_nodes = {}
        if node.id in graph:
            node_int_id = _node_id(conn, node.id)
            if node.states != graph[node.id]["states"]:
                for name, child in graph.items():
                    if node.id in child["parents"]:
                        cpt = remap_child_cpt(child, node.id, node.states, graph)
                        _write_cpt(conn, _node_id(conn, name), cpt)
                        updated_nodes[name] = {"parents": child["parents"], "cpt": cpt}
            conn.execute(
                "UPDATE node SET states = ?, label = ?, properties = ? WHERE id = ?",
                (node.states, node.label, json.dumps(node.properties), node_int_id),
            )
        else:
            node_int_id = conn.execute(
                "INSERT INTO node (name, states, label, properties) VALUES (?, ?, ?, ?) RETURNING id",
                (node.id, node.states, node.label, json.dumps(node.properties)),
            ).fetchone()[0]

        # Edge labels and properties are set via POST /edge and must survive a node save.
        edge_data = {
            src: (lbl or "", props or "{}")
            for src, lbl, props in conn.execute(
                "SELECT source, label, properties FROM relation WHERE target = ?",
                (node_int_id,),
            ).fetchall()
        }
        conn.execute("DELETE FROM relation WHERE target = ?", (node_int_id,))
        for pos, parent in enumerate(node.parents):
            parent_id = _node_id(conn, parent)
            lbl, props = edge_data.get(parent_id, ("", "{}"))
            conn.execute(
                "INSERT INTO relation (source, target, position, label, properties)"
                " VALUES (?, ?, ?, ?, ?)",
                (parent_id, node_int_id, pos, lbl, props),
            )
        _write_cpt(conn, node_int_id, node.cpt)

    return {"status": "success", "updated_nodes": updated_nodes}


@app.delete("/edge")
def delete_edge(from_id: str, to_id: str, project: str = Query(DEFAULT_PROJECT)):
    """Delete an edge. The child's CPT is reset and returned in `updated_nodes`."""
    with _open_project(project) as conn:
        graph, *_ = _load_graph(conn)
        if to_id not in graph or from_id not in graph[to_id]["parents"]:
            return {"status": "not found", "updated_nodes": {}}
        updated_nodes = {to_id: _detach_parent(conn, from_id, to_id, graph)}
    return {"status": "success", "updated_nodes": updated_nodes}


@app.delete("/node/{node_id}")
def delete_node(node_id: str, project: str = Query(DEFAULT_PROJECT)):
    """Delete a node. Its children's CPTs are reset and returned in `updated_nodes`."""
    with _open_project(project) as conn:
        graph, *_ = _load_graph(conn)
        if node_id not in graph:
            return {"status": "not found", "updated_nodes": {}}
        updated_nodes = {
            name: _detach_parent(conn, node_id, name, graph)
            for name, child in graph.items()
            if node_id in child["parents"]
        }
        int_id = _node_id(conn, node_id)
        conn.execute("DELETE FROM cpt WHERE node_id = ?", (int_id,))
        conn.execute("DELETE FROM relation WHERE target = ?", (int_id,))
        conn.execute("DELETE FROM node WHERE id = ?", (int_id,))
    return {"status": "success", "updated_nodes": updated_nodes}


@app.post("/inference")
def run_inference(req: InferenceRequest, project: str = Query(DEFAULT_PROJECT)):
    with _open_project(project) as conn:
        node_dict, *_ = _load_graph(conn)
    if not node_dict:
        return {}

    for name, state in req.evidence.items():
        if name not in node_dict:
            raise NetworkError(f"Evidence refers to unknown node '{name}'.")
        if state not in node_dict[name]["states"]:
            raise NetworkError(f"'{state}' is not a state of node '{name}'.")
    check_complete(node_dict)

    try:
        return _infer(node_dict, req.evidence)
    except NetworkError:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


def _infer(node_dict: dict, evidence: dict[str, str]) -> dict:
    model = DiscreteBayesianNetwork()
    model.add_nodes_from(node_dict)
    for node_id, data in node_dict.items():
        for p in data["parents"]:
            model.add_edge(p, node_id)

    for node_id, data in node_dict.items():
        parents = data["parents"]
        model.add_cpds(TabularCPD(
            variable=node_id,
            variable_card=len(data["states"]),
            values=normalize_cpt(data["cpt"]),
            evidence=parents or None,
            evidence_card=[len(node_dict[p]["states"]) for p in parents] or None,
            state_names={n: node_dict[n]["states"] for n in [node_id, *parents]},
        ))

    infer = VariableElimination(model)
    results = {}
    for node_id, data in node_dict.items():
        if node_id in evidence:
            results[node_id] = {
                s: (1.0 if s == evidence[node_id] else 0.0) for s in data["states"]
            }
            continue
        values = infer.query(variables=[node_id], evidence=evidence, show_progress=False).values
        if not all(math.isfinite(v) for v in values):
            raise NetworkError("This combination of evidence has zero probability.")
        results[node_id] = {s: round(float(v), 4) for s, v in zip(data["states"], values)}
    return results
