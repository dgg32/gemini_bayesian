from pathlib import Path

import duckdb
import pytest
from pgmpy.readwrite import BIFReader

import main
import neo4j_exporter
import sync
from import_bif import import_bif
from schema import init_project_schema

HEPAR2 = str(Path(__file__).resolve().parent.parent / "bif" / "hepar2.bif")


def test_older_files_are_upgraded_without_losing_data():
    conn = duckdb.connect()
    conn.execute("""
        CREATE TABLE nodes (id VARCHAR);
        CREATE SEQUENCE node_id_seq START 2;
        CREATE TABLE node (id INTEGER DEFAULT nextval('node_id_seq') PRIMARY KEY,
                           name VARCHAR UNIQUE NOT NULL, states VARCHAR[], category VARCHAR);
        CREATE TABLE category (name VARCHAR PRIMARY KEY, color VARCHAR NOT NULL);
        CREATE TABLE relation (source INTEGER, target INTEGER, position INTEGER,
                               PRIMARY KEY (source, target));
        INSERT INTO node VALUES (1, 'A', ['y', 'n'], 'Disease');
        INSERT INTO category VALUES ('Disease', '#ff0000');
        INSERT INTO relation VALUES (1, 1, 0);
    """)
    for _ in range(2):  # opening a file again must change nothing
        init_project_schema(conn)
        assert conn.execute("SELECT * FROM node").fetchall() == [
            (1, "A", ["y", "n"], "Disease", "{}")
        ]
        assert conn.execute("SELECT * FROM label").fetchall() == [("Disease", "#ff0000")]
        assert conn.execute("SELECT * FROM relation").fetchall() == [(1, 1, 0, "", "{}")]
    tables = {t for (t,) in conn.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
    assert tables == {"node", "relation", "cpt", "label"}


@pytest.fixture
def imported(tmp_path, monkeypatch):
    """Working folder whose project 'hepar2' was imported but never opened by the server."""
    monkeypatch.chdir(tmp_path)
    Path("projects").mkdir()
    import_bif(HEPAR2, "projects/hepar2.duckdb")


def load(path):
    with duckdb.connect(path, read_only=True) as conn:
        return main._load_graph(conn)[0]


def test_bif_import_preserves_the_network(imported):
    graph = load("projects/hepar2.duckdb")
    cpds = BIFReader(HEPAR2).get_model().cpds
    assert len(graph) == len(cpds) == 70
    for cpd in cpds:
        node = graph[cpd.variable]
        assert node["parents"] == list(cpd.variables[1:])
        assert node["states"] == list(cpd.state_names[cpd.variable])
        assert node["cpt"] == cpd.get_values().tolist()


def test_imported_project_can_be_exported_to_neo4j(imported):
    neo4j_exporter.export("hepar2", "out")
    edges = Path("out/edges/_unlabeled.csv").read_text().splitlines()
    assert len(edges) == 1 + 123


def test_sync_round_trip_restores_the_network(imported):
    central = duckdb.connect()
    sync._ensure_central_base(central)
    sync.sync_b2c("hepar2", central, Path("projects"))
    sync.sync_c2b("hepar2", central, Path("restored"))
    assert load("restored/hepar2.duckdb") == load("projects/hepar2.duckdb")
