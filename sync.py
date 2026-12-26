#!/usr/bin/env python3
"""
sync.py – Publish the Bayesian projects into one central knowledge graph.

The project files are the source of truth. Publishing rebuilds the central
database from all of them, so never edit it by hand: change a project and
publish again.

Usage
-----
  python sync.py publish            # all projects → central.duckdb
  python sync.py restore <project>  # recreate a missing project file from central
  python sync.py restore --all      # recreate every missing project file
  python sync.py status             # what is in central and in projects/

Stop the server first: DuckDB locks the project files it has open.

Identity
--------
Nodes of different projects become one graph node if they have the same name,
ignoring case. To override this, give nodes a property called "iri", e.g.
http://purl.obolibrary.org/obo/HP_0012378: nodes with the same iri are the same
thing whatever their names, and a node with an iri is never matched by name.

If merged nodes disagree on their label or on a property, the alphabetically
first project wins and a warning is printed.

Central tables
--------------
Graph, for DuckPGQ and PuppyGraph:
  one table per node label  (id, name, label, properties, bayesian_network)
  one table per edge label  (from_id, to_id, label, properties, bayesian_network)
  Unlabeled nodes and edges are in "node" and "edge". bayesian_network lists the
  projects a row comes from. An edge label that connects several kinds of nodes
  gets one table per kind, e.g. CAUSES__Factor__Disease, because a graph edge
  table can only reference one source and one destination table.

Exact copy of each project, for restore:
  project_node, relation, cpt, label
"""

import argparse
import json
import os
import re
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

import duckdb

from schema import init_project_schema

PROJECTS_DIR = Path("projects")
CENTRAL_DB = Path("central.duckdb")
PROPERTY_GRAPH_NAME = "bayesian_kg"

PROJECT_TABLES = """
    CREATE TABLE project_node (
        project    VARCHAR NOT NULL,
        node_name  VARCHAR NOT NULL,
        node_id    VARCHAR NOT NULL,   -- id in the graph tables
        states     VARCHAR[] NOT NULL,
        label      VARCHAR NOT NULL,
        properties VARCHAR NOT NULL,
        PRIMARY KEY (project, node_name),
        UNIQUE (project, node_id)
    );
    CREATE TABLE relation (
        project    VARCHAR NOT NULL,
        source     VARCHAR NOT NULL,
        target     VARCHAR NOT NULL,
        position   INTEGER NOT NULL,
        label      VARCHAR NOT NULL,
        properties VARCHAR NOT NULL,
        PRIMARY KEY (project, source, target)
    );
    CREATE TABLE cpt (
        project     VARCHAR NOT NULL,
        node_name   VARCHAR NOT NULL,
        col_index   INTEGER NOT NULL,
        state_index INTEGER NOT NULL,
        probability DOUBLE NOT NULL,
        PRIMARY KEY (project, node_name, col_index, state_index)
    );
    CREATE TABLE label (
        project VARCHAR NOT NULL,
        name    VARCHAR NOT NULL,
        color   VARCHAR NOT NULL,
        PRIMARY KEY (project, name)
    );
"""
RESERVED_TABLES = {"project_node", "relation", "cpt", "label", "node", "edge"}


class SyncError(Exception):
    """The operation was refused; nothing was changed."""


def _warn(message: str) -> None:
    print(f"Warning: {message}", file=sys.stderr)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _project_files(projects_dir: Path) -> dict[str, Path]:
    return {p.stem: p for p in sorted(projects_dir.glob("*.duckdb"))}


@contextmanager
def _new_database(path: Path):
    """Build a database out of sight and move it to `path` only if all went well."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent, prefix=".sync-") as tmp:
        # Same file name, because DuckDB names the catalog after it
        building = Path(tmp) / path.name
        conn = duckdb.connect(str(building))
        try:
            yield conn
        finally:
            conn.close()
        os.replace(building, path)


# ── Publish: read the projects ─────────────────────────────────────────────────

def _node_id(name: str, properties: dict) -> str:
    for key, prop in properties.items():
        if key.lower() == "iri":
            iri = str(prop.get("value", "") if isinstance(prop, dict) else prop).strip()
            if iri:
                return iri
    return name.lower()


def _copy_project(conn: duckdb.DuckDBPyConnection, project: str, path: Path) -> None:
    """Copy one project file into the per-project tables."""
    try:
        conn.execute(f"ATTACH '{str(path).replace(chr(39), chr(39) * 2)}' AS src (READ_ONLY)")
    except duckdb.IOException as exc:
        raise SyncError(
            f"Cannot open {path}. If the server is running, stop it first.\n  {exc}"
        ) from exc
    try:
        seen: dict[str, str] = {}
        for name, states, label, props in conn.execute(
            "SELECT name, states, label, properties FROM src.node ORDER BY name"
        ).fetchall():
            node_id = _node_id(name, json.loads(props or "{}"))
            if node_id in seen:
                raise SyncError(
                    f"Project '{project}': nodes '{seen[node_id]}' and '{name}' have the same "
                    f"identity '{node_id}'. Rename one or give them different iri properties."
                )
            seen[node_id] = name
            conn.execute(
                "INSERT INTO project_node VALUES (?, ?, ?, ?, ?, ?)",
                (project, name, node_id, states or [], label or "", props or "{}"),
            )
        conn.execute("""
            INSERT INTO relation
            SELECT ?, s.name, t.name, r.position, coalesce(r.label, ''), coalesce(r.properties, '{}')
            FROM src.relation r
            JOIN src.node s ON s.id = r.source
            JOIN src.node t ON t.id = r.target
        """, (project,))
        conn.execute("""
            INSERT INTO cpt
            SELECT ?, n.name, c.col_index, c.state_index, c.probability
            FROM src.cpt c JOIN src.node n ON n.id = c.node_id
        """, (project,))
        conn.execute("INSERT INTO label SELECT ?, name, color FROM src.label", (project,))
    except (duckdb.BinderException, duckdb.CatalogException) as exc:
        raise SyncError(
            f"{path} has an outdated layout. Open the project in the app once to upgrade it."
            f"\n  {exc}"
        ) from exc
    finally:
        conn.execute("DETACH src")


# ── Publish: build the graph ───────────────────────────────────────────────────

def _merge_properties(what: str, merged: dict, new: dict, project: str) -> None:
    """Add new properties; on conflict keep what an earlier project said."""
    for key, value in new.items():
        if merged.setdefault(key, value) != value:
            _warn(f"{what}: project '{project}' has a different value for property '{key}'; ignored.")


def _merged_nodes(conn: duckdb.DuckDBPyConnection) -> dict[str, dict]:
    nodes: dict[str, dict] = {}
    ids_by_name: dict[str, set[str]] = {}
    for project, name, node_id, label, props in conn.execute(
        "SELECT project, node_name, node_id, label, properties FROM project_node"
        " ORDER BY project, node_name"
    ).fetchall():
        ids_by_name.setdefault(name.lower(), set()).add(node_id)
        node = nodes.setdefault(
            node_id, {"name": name, "label": label, "properties": {}, "projects": []}
        )
        if label and node["label"] and label != node["label"]:
            _warn(
                f"Node '{name}' is '{node['label']}' in project '{node['projects'][0]}' but "
                f"'{label}' in '{project}'; using '{node['label']}'. If they are different "
                "things, give them different iri properties."
            )
        node["label"] = node["label"] or label
        _merge_properties(f"Node '{name}'", node["properties"], json.loads(props), project)
        node["projects"].append(project)
    for name, ids in ids_by_name.items():
        if len(ids) > 1:
            _warn(f"'{name}' stays {len(ids)} separate nodes: {', '.join(sorted(ids))}")
    return nodes


def _merged_edges(conn: duckdb.DuckDBPyConnection) -> dict[tuple[str, str, str], dict]:
    edges: dict[tuple[str, str, str], dict] = {}
    for project, from_id, to_id, label, props in conn.execute("""
        SELECT r.project, s.node_id, t.node_id, r.label, r.properties
        FROM relation r
        JOIN project_node s ON s.project = r.project AND s.node_name = r.source
        JOIN project_node t ON t.project = r.project AND t.node_name = r.target
        ORDER BY ALL
    """).fetchall():
        edge = edges.setdefault((from_id, to_id, label), {"properties": {}, "projects": []})
        _merge_properties(
            f"Edge '{from_id}' → '{to_id}'", edge["properties"], json.loads(props), project
        )
        edge["projects"].append(project)
    return edges


class _TableNames:
    """Hands out table names; DuckDB compares them ignoring case."""

    def __init__(self):
        self._used = set(RESERVED_TABLES)

    def claim(self, wanted: str) -> str:
        name, n = wanted, 2
        while name.lower() in self._used:
            name, n = f"{wanted}_{n}", n + 1
        self._used.add(name.lower())
        return name


def _build_graph(conn: duckdb.DuckDBPyConnection) -> tuple[list[str], list[tuple[str, str, str]]]:
    """Create the per-label tables.

    Returns the node tables and the edge tables as (table, source, destination).
    """
    nodes, edges = _merged_nodes(conn), _merged_edges(conn)
    names = _TableNames()

    node_table = {
        label: names.claim(label) if label else "node"
        for label in sorted({n["label"] for n in nodes.values()})
    }
    for label, table in node_table.items():
        conn.execute(f"""
            CREATE TABLE {_quote(table)} (
                id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, label VARCHAR,
                properties VARCHAR, bayesian_network VARCHAR[])
        """)
        conn.executemany(
            f"INSERT INTO {_quote(table)} VALUES (?, ?, ?, ?, ?)",
            [
                (node_id, n["name"], label, json.dumps(n["properties"]), n["projects"])
                for node_id, n in nodes.items() if n["label"] == label
            ],
        )

    # label → (source table, destination table) → rows
    groups: dict[str, dict[tuple[str, str], list[tuple]]] = {}
    for (from_id, to_id, label), e in edges.items():
        ends = (node_table[nodes[from_id]["label"]], node_table[nodes[to_id]["label"]])
        groups.setdefault(label, {}).setdefault(ends, []).append(
            (from_id, to_id, label, json.dumps(e["properties"]), e["projects"])
        )
    edge_tables = []
    for label, by_ends in sorted(groups.items()):
        for (src, dst), rows in sorted(by_ends.items()):
            if len(by_ends) > 1:
                table = names.claim(f"{label or 'edge'}__{src}__{dst}")
            else:
                table = names.claim(label) if label else "edge"
            conn.execute(f"""
                CREATE TABLE {_quote(table)} (
                    from_id VARCHAR, to_id VARCHAR, label VARCHAR,
                    properties VARCHAR, bayesian_network VARCHAR[],
                    PRIMARY KEY (from_id, to_id))
            """)
            conn.executemany(f"INSERT INTO {_quote(table)} VALUES (?, ?, ?, ?, ?)", rows)
            edge_tables.append((table, src, dst))
    return list(node_table.values()), edge_tables


def _create_property_graph(
    conn: duckdb.DuckDBPyConnection, node_tables: list[str], edge_tables: list[tuple[str, str, str]]
) -> None:
    """Optional: the tables are complete without it, so problems are only warnings."""
    if not edge_tables:
        return
    vertices = ", ".join(_quote(t) for t in node_tables)
    edges = ", ".join(
        f"{_quote(table)} SOURCE KEY (from_id) REFERENCES {_quote(src)} (id)"
        f" DESTINATION KEY (to_id) REFERENCES {_quote(dst)} (id) LABEL {_quote(table)}"
        for table, src, dst in edge_tables
    )
    try:
        conn.execute("INSTALL duckpgq FROM community")
        conn.execute("LOAD duckpgq")
        conn.execute(
            f"CREATE PROPERTY GRAPH {PROPERTY_GRAPH_NAME}"
            f" VERTEX TABLES ({vertices}) EDGE TABLES ({edges})"
        )
    except duckdb.Error as exc:
        _warn(f"property graph '{PROPERTY_GRAPH_NAME}' was not created: {exc}")


def _check_nothing_is_lost(central: Path, projects: dict[str, Path]) -> None:
    """Refuse to replace a central database holding data that no project file has."""
    if not central.exists():
        return
    try:
        conn = duckdb.connect(str(central))
    except duckdb.IOException as exc:
        raise SyncError(f"Cannot open {central}; is another program using it?\n  {exc}") from exc
    try:
        columns: dict[str, set[str]] = {}
        for table, column in conn.execute(
            "SELECT table_name, column_name FROM duckdb_columns()"
            " WHERE database_name = current_database() AND NOT internal"
        ).fetchall():
            columns.setdefault(table, set()).add(column)

        problems = []
        if "project_node" in columns:
            stored = {p for (p,) in conn.execute("SELECT DISTINCT project FROM project_node").fetchall()}
            problems += [f"project '{p}' has no project file" for p in sorted(stored - set(projects))]
        for table, cols in sorted(columns.items()):
            if "bayesian_network" in cols:
                n = conn.execute(
                    f"SELECT count(*) FROM {_quote(table)}"
                    " WHERE coalesce(len(bayesian_network), 0) = 0"
                ).fetchone()[0]
                if n:
                    problems.append(f"table '{table}' has {n} row(s) that belong to no project")
            elif table not in RESERVED_TABLES and not table.startswith("__duckpgq"):
                problems.append(f"table '{table}' was not created by sync.py")
    finally:
        conn.close()
    if problems:
        raise SyncError(
            f"Publishing would delete data from {central}:\n  - " + "\n  - ".join(problems)
            + "\nRestore missing projects with 'restore', or use --force to discard this data."
        )


def publish(central: Path, projects_dir: Path, force: bool = False) -> None:
    """Rebuild the central database from all project files, or change nothing."""
    projects = _project_files(projects_dir)
    if not projects:
        raise SyncError(f"No project files in {projects_dir}/.")
    if not force:
        _check_nothing_is_lost(central, projects)
    with _new_database(central) as conn:
        conn.execute(PROJECT_TABLES)
        for project, path in projects.items():
            _copy_project(conn, project, path)
        node_tables, edge_tables = _build_graph(conn)
        _create_property_graph(conn, node_tables, edge_tables)
    print(
        f"Published {len(projects)} project(s) to {central}: "
        f"{len(node_tables)} node table(s), {len(edge_tables)} edge table(s)."
    )


# ── Restore ────────────────────────────────────────────────────────────────────

def _open_central(central: Path) -> duckdb.DuckDBPyConnection:
    if not central.exists():
        raise SyncError(f"{central} does not exist.")
    try:
        conn = duckdb.connect(str(central), read_only=True)
    except duckdb.IOException as exc:
        raise SyncError(f"Cannot open {central}; is another program using it?\n  {exc}") from exc
    if not conn.execute(
        "SELECT 1 FROM duckdb_columns() WHERE database_name = current_database()"
        " AND table_name = 'project_node' AND column_name = 'node_id'"
    ).fetchone():
        conn.close()
        raise SyncError(
            f"{central} was written by the old two-way sync. Run 'publish' on a machine that has"
            " the project files, or restore with the old sync.py from git (63c6cbf)."
        )
    return conn


def restore(central: Path, projects_dir: Path, project: str | None = None) -> None:
    """Recreate one project file, or all missing ones. Never overwrites a file."""
    conn = _open_central(central)
    try:
        stored = [
            p for (p,) in conn.execute("SELECT DISTINCT project FROM project_node ORDER BY 1").fetchall()
        ]
        existing = _project_files(projects_dir)
        if project is None:
            wanted = [p for p in stored if p not in existing]
        elif project not in stored:
            raise SyncError(f"Project '{project}' is not in {central}.")
        elif project in existing:
            raise SyncError(f"{existing[project]} already exists; restore never overwrites a project.")
        else:
            wanted = [project]

        for name in wanted:
            if not re.fullmatch(r"[a-zA-Z0-9_-]+", name):  # becomes a file name
                raise SyncError(f"Invalid project name in {central}: '{name}'")
            path = projects_dir / f"{name}.duckdb"
            with _new_database(path) as target:
                _restore_project(conn, target, name)
            print(f"Restored {path}")
        if not wanted:
            print("Nothing to restore: every project in central has a file.")
    finally:
        conn.close()


def _restore_project(
    central: duckdb.DuckDBPyConnection, target: duckdb.DuckDBPyConnection, project: str
) -> None:
    init_project_schema(target)

    def rows(sql: str) -> list[tuple]:
        return central.execute(sql, (project,)).fetchall()

    ids: dict[str, int] = {}
    for name, *rest in rows(
        "SELECT node_name, states, label, properties FROM project_node WHERE project = ? ORDER BY 1"
    ):
        ids[name] = target.execute(
            "INSERT INTO node (name, states, label, properties) VALUES (?, ?, ?, ?) RETURNING id",
            (name, *rest),
        ).fetchone()[0]

    def insert(sql: str, values: list[tuple]) -> None:
        if values:
            target.executemany(sql, values)

    insert(
        "INSERT INTO relation (source, target, position, label, properties) VALUES (?, ?, ?, ?, ?)",
        [
            (ids[source], ids[dest], *rest) for source, dest, *rest in rows(
                "SELECT source, target, position, label, properties FROM relation WHERE project = ?"
            )
        ],
    )
    insert(
        "INSERT INTO cpt (node_id, col_index, state_index, probability) VALUES (?, ?, ?, ?)",
        [
            (ids[name], *rest) for name, *rest in rows(
                "SELECT node_name, col_index, state_index, probability FROM cpt WHERE project = ?"
            )
        ],
    )
    insert(
        "INSERT INTO label (name, color) VALUES (?, ?)",
        rows("SELECT name, color FROM label WHERE project = ?"),
    )


# ── Status and command line ────────────────────────────────────────────────────

def status(central: Path, projects_dir: Path) -> None:
    conn = _open_central(central)
    try:
        published = dict(conn.execute(
            "SELECT project, count(*) FROM project_node GROUP BY project"
        ).fetchall())
        tables = conn.execute(
            "SELECT DISTINCT table_name FROM duckdb_columns()"
            " WHERE database_name = current_database() AND column_name = 'bayesian_network' ORDER BY 1"
        ).fetchall()
        print(f"{central}:")
        for (table,) in tables:
            print(f"  {table}: {conn.execute(f'SELECT count(*) FROM {_quote(table)}').fetchone()[0]} rows")
    finally:
        conn.close()
    files = _project_files(projects_dir)
    print("Projects:")
    for name in sorted(set(published) | set(files)):
        in_central = f"{published[name]} nodes in central" if name in published else "no nodes in central"
        print(f"  {name}: {in_central}, {'has a project file' if name in files else 'NO PROJECT FILE'}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Publish Bayesian projects into the central knowledge graph",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--central", type=Path, default=CENTRAL_DB, metavar="PATH",
                        help=f"central database (default: {CENTRAL_DB})")
    parser.add_argument("--projects", type=Path, default=PROJECTS_DIR, metavar="DIR",
                        help=f"project folder (default: {PROJECTS_DIR})")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_publish = sub.add_parser("publish", help="rebuild central from all projects")
    p_publish.add_argument("--force", action="store_true",
                           help="discard central data that no project file has")
    p_restore = sub.add_parser("restore", help="recreate missing project files from central")
    which = p_restore.add_mutually_exclusive_group(required=True)
    which.add_argument("project", nargs="?")
    which.add_argument("--all", action="store_true", help="every missing project")
    sub.add_parser("status", help="show what is in central and in the project folder")
    args = parser.parse_args()

    try:
        if args.cmd == "publish":
            publish(args.central, args.projects, args.force)
        elif args.cmd == "restore":
            restore(args.central, args.projects, args.project)
        else:
            status(args.central, args.projects)
    except SyncError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
