"""
The table layout of a project database, shared by the server, importer and sync.

Change the schema only here: update TABLES and, for a column added to an
existing table, ADDED_COLUMNS so that older project files are upgraded.
"""

import duckdb

TABLES = """
    CREATE SEQUENCE IF NOT EXISTS node_id_seq START 1;

    CREATE TABLE IF NOT EXISTS node (
        id         INTEGER DEFAULT nextval('node_id_seq') PRIMARY KEY,
        name       VARCHAR UNIQUE NOT NULL,
        states     VARCHAR[],
        label      VARCHAR DEFAULT '',
        properties VARCHAR DEFAULT '{}'
    );

    -- position is the parent's place in the child's CPT column order
    CREATE TABLE IF NOT EXISTS relation (
        source     INTEGER NOT NULL,
        target     INTEGER NOT NULL,
        position   INTEGER NOT NULL DEFAULT 0,
        label      VARCHAR DEFAULT '',
        properties VARCHAR DEFAULT '{}',
        PRIMARY KEY (source, target)
    );

    CREATE TABLE IF NOT EXISTS cpt (
        node_id     INTEGER NOT NULL,
        col_index   INTEGER NOT NULL,
        state_index INTEGER NOT NULL,
        probability DOUBLE  NOT NULL DEFAULT 0.0,
        PRIMARY KEY (node_id, col_index, state_index)
    );

    CREATE TABLE IF NOT EXISTS label (
        name  VARCHAR PRIMARY KEY,
        color VARCHAR NOT NULL DEFAULT '#ffffcc'
    );
"""

# Columns that older project files may lack: (table, column, definition)
ADDED_COLUMNS = [
    ("node", "label", "VARCHAR DEFAULT ''"),
    ("node", "properties", "VARCHAR DEFAULT '{}'"),
    ("relation", "label", "VARCHAR DEFAULT ''"),
    ("relation", "properties", "VARCHAR DEFAULT '{}'"),
]


def _columns(conn: duckdb.DuckDBPyConnection) -> dict[str, set[str]]:
    columns: dict[str, set[str]] = {}
    for table, column in conn.execute(
        "SELECT table_name, column_name FROM duckdb_columns()"
        " WHERE database_name = current_database() AND NOT internal"
    ).fetchall():
        columns.setdefault(table, set()).add(column)
    return columns


def init_project_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Create the project tables, or upgrade those of an older file. Repeatable."""
    existing = _columns(conn)

    conn.execute("DROP TABLE IF EXISTS nodes")  # original single-table layout
    # "category" was renamed to "label"
    if "category" in existing.get("node", set()) and "label" not in existing["node"]:
        conn.execute("ALTER TABLE node RENAME COLUMN category TO label")
    if "category" in existing and "label" not in existing:
        conn.execute("ALTER TABLE category RENAME TO label")

    conn.execute(TABLES)
    for table, column, definition in ADDED_COLUMNS:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {definition}")
