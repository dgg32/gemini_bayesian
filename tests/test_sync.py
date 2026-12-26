import json
from pathlib import Path

import duckdb
import pytest

import main
import puppygraph_schema_exporter
import sync
import sync_ducklake
from schema import init_project_schema
from sync import SyncError, publish, restore

CENTRAL = Path("central.duckdb")
PROJECTS = Path("projects")


@pytest.fixture(autouse=True)
def workspace(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    PROJECTS.mkdir()
    # Creating the property graph downloads an extension
    monkeypatch.setattr(sync, "_create_property_graph", lambda *args: None)


def prop(value):
    return {"value": value, "type": "VARCHAR"}


def project(name, nodes, edges=()):
    """nodes: {name: (label, properties)}, edges: [(source, target, label, properties)]"""
    path = PROJECTS / f"{name}.duckdb"
    path.unlink(missing_ok=True)
    with duckdb.connect(str(path)) as conn:
        init_project_schema(conn)
        ids = {}
        for node, (label, props) in nodes.items():
            ids[node] = conn.execute(
                "INSERT INTO node (name, states, label, properties) VALUES (?, ['y', 'n'], ?, ?)"
                " RETURNING id", (node, label, json.dumps(props)),
            ).fetchone()[0]
            conn.execute("INSERT INTO cpt VALUES (?, 0, 0, 0.25), (?, 0, 1, 0.75)", (ids[node],) * 2)
        for pos, (source, target, label, props) in enumerate(edges):
            conn.execute(
                "INSERT INTO relation VALUES (?, ?, ?, ?, ?)",
                (ids[source], ids[target], pos, label, json.dumps(props)),
            )
        conn.execute("INSERT INTO label VALUES ('Disease', '#ff0000')")


def query(sql, path=CENTRAL):
    with duckdb.connect(str(path), read_only=True) as conn:
        return conn.execute(sql).fetchall()


def tables(path=CENTRAL):
    return {t for (t,) in query("SELECT table_name FROM duckdb_tables()", path)}


def load(name):
    with duckdb.connect(str(PROJECTS / f"{name}.duckdb"), read_only=True) as conn:
        colors = conn.execute("SELECT * FROM label ORDER BY ALL").fetchall()
        return main._load_graph(conn), colors


FLU = {"Flu": ("Disease", {}), "Fatigue": ("Symptom", {"note": prop("tired")})}
HAS = ("Flu", "Fatigue", "HAS_SYMPTOM", {})


def test_projects_are_merged_by_name():
    project("a", FLU, [HAS])
    project("b", {"fatigue": ("Symptom", {}), "Anemia": ("Disease", {})},
            [("Anemia", "fatigue", "HAS_SYMPTOM", {})])
    publish(CENTRAL, PROJECTS)
    assert query("SELECT id, name, bayesian_network FROM Symptom") == [
        ("fatigue", "Fatigue", ["a", "b"])
    ]
    assert query("SELECT from_id, to_id, bayesian_network FROM HAS_SYMPTOM ORDER BY 1") == [
        ("anemia", "fatigue", ["b"]), ("flu", "fatigue", ["a"])
    ]
    assert tables() == {
        "Disease", "Symptom", "HAS_SYMPTOM", "project_node", "relation", "cpt", "label"
    }


def test_iri_overrides_the_name():
    iri = {"iri": prop("http://x/1")}
    project("a", {"Age": ("Factor", iri), "Sex": ("Factor", {})})
    project("b", {"Patient age": ("Factor", iri), "Sex": ("Factor", {"iri": prop("http://x/2")})})
    publish(CENTRAL, PROJECTS)
    assert query("SELECT id, name, bayesian_network FROM Factor ORDER BY 1") == [
        ("http://x/1", "Age", ["a", "b"]),
        ("http://x/2", "Sex", ["b"]),
        ("sex", "Sex", ["a"]),
    ]


def test_conflicts_keep_the_first_project_and_warn(capsys):
    project("a", {"X": ("Factor", {"k": prop("1")})})
    project("b", {"X": ("Symptom", {"k": prop("2"), "extra": prop("3")})})
    publish(CENTRAL, PROJECTS)
    [(label, props)] = query("SELECT label, properties FROM Factor")
    assert label == "Factor"
    assert json.loads(props) == {"k": prop("1"), "extra": prop("3")}
    warnings = capsys.readouterr().err
    assert "'Symptom' in 'b'" in warnings and "property 'k'" in warnings


def test_same_identity_twice_in_one_project_is_refused():
    iri = {"iri": prop("http://x/1")}
    project("a", {"P": ("", iri), "Q": ("", iri)})
    with pytest.raises(SyncError, match="'P' and 'Q'"):
        publish(CENTRAL, PROJECTS)
    assert not CENTRAL.exists()


def test_mixed_edge_labels_lose_no_edges():
    nodes = {"F": ("Factor", {}), "D": ("Disease", {}), "S": ("Symptom", {})}
    project("a", nodes, [("F", "D", "CAUSES", {}), ("D", "S", "CAUSES", {})])
    publish(CENTRAL, PROJECTS)
    assert query("SELECT from_id, to_id FROM CAUSES__Factor__Disease") == [("f", "d")]
    assert query("SELECT from_id, to_id FROM CAUSES__Disease__Symptom") == [("d", "s")]


def test_awkward_labels_get_distinct_tables():
    nodes = {"A": ("cpt", {}), "B": ("Causes", {}), "C": ('we"ird; label', {}), "D": ("", {})}
    project("a", nodes, [("A", "B", "CAUSES", {}), ("C", "D", "", {})])
    publish(CENTRAL, PROJECTS)
    assert {"cpt_2", "Causes", "CAUSES_2", 'we"ird; label', "node", "edge"} <= tables()


def test_removed_content_disappears_from_central():
    project("a", FLU, [HAS])
    publish(CENTRAL, PROJECTS)
    project("a", {"Flu": ("Disease", {})})
    publish(CENTRAL, PROJECTS)
    assert not tables() & {"Symptom", "HAS_SYMPTOM"}


def test_restore_recreates_exactly_the_same_project():
    project("a", FLU, [("Flu", "Fatigue", "HAS_SYMPTOM", {"p": prop("0.5")})])
    before = load("a")
    publish(CENTRAL, PROJECTS)
    with pytest.raises(SyncError, match="never overwrites"):
        restore(CENTRAL, PROJECTS, "a")
    (PROJECTS / "a.duckdb").unlink()
    restore(CENTRAL, PROJECTS)
    assert load("a") == before


def test_publish_refuses_to_delete_data_only_central_has():
    project("a", FLU)
    project("b", FLU)
    publish(CENTRAL, PROJECTS)
    with duckdb.connect(str(CENTRAL)) as conn:
        conn.execute("INSERT INTO Disease VALUES ('lung', 'Lung', 'Disease', '{}', [])")
        conn.execute("CREATE TABLE mine (x INTEGER)")
    (PROJECTS / "b.duckdb").unlink()
    before = CENTRAL.read_bytes()
    with pytest.raises(SyncError) as error:
        publish(CENTRAL, PROJECTS)
    for problem in ("project 'b'", "'Disease' has 1 row", "'mine'"):
        assert problem in str(error.value)
    assert CENTRAL.read_bytes() == before
    publish(CENTRAL, PROJECTS, force=True)
    assert query("SELECT DISTINCT project FROM project_node") == [("a",)]


def test_failed_publish_leaves_central_and_folder_untouched():
    project("a", FLU, [HAS])
    publish(CENTRAL, PROJECTS)
    before = CENTRAL.read_bytes()
    with duckdb.connect(str(PROJECTS / "b.duckdb")) as conn:
        conn.execute("CREATE TABLE node (id INTEGER, name VARCHAR)")
    with pytest.raises(SyncError, match="outdated layout"):
        publish(CENTRAL, PROJECTS)
    assert CENTRAL.read_bytes() == before
    assert {p.name for p in Path().iterdir()} == {"central.duckdb", "projects"}


def test_old_central_layout_cannot_be_restored():
    with duckdb.connect(str(CENTRAL)) as conn:
        conn.execute("CREATE TABLE project_node (project VARCHAR, node_name VARCHAR, states VARCHAR[])")
    with pytest.raises(SyncError, match="old two-way sync"):
        restore(CENTRAL, PROJECTS)


def test_puppygraph_schema_covers_every_graph_table():
    nodes = {"F": ("Factor", {}), "D": ("Disease", {}), "U": ("", {})}
    project("a", nodes, [("F", "D", "CAUSES", {}), ("U", "D", "CAUSES", {})])
    publish(CENTRAL, PROJECTS)
    graph = puppygraph_schema_exporter.build_graph(CENTRAL, "c", "main")
    assert {v["label"] for v in graph["vertices"]} == {"Factor", "Disease", "node"}
    assert {(e["label"], e["fromVertex"], e["toVertex"]) for e in graph["edges"]} == {
        ("CAUSES__Factor__Disease", "Factor", "Disease"),
        ("CAUSES__node__Disease", "node", "Disease"),
    }


def test_mirror_to_a_lake_and_back():
    project("a", FLU, [HAS])
    before = load("a")
    publish(CENTRAL, PROJECTS)
    lake = duckdb.connect()  # stands in for DuckLake
    lake.execute("ATTACH ':memory:' AS lake; USE lake")
    lake.execute('CREATE TABLE "Disease_ab12cd34" (id VARCHAR, bayesian_network VARCHAR[])')
    lake.execute("CREATE TABLE unrelated (x INTEGER)")
    sync_ducklake.push(str(CENTRAL), lake, "lake")
    names = {t for (t,) in lake.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake'").fetchall()}
    assert names == tables() | {"unrelated"}

    lake.execute("DROP TABLE unrelated")
    sync_ducklake.pull("pulled.duckdb", lake, "lake")
    (PROJECTS / "a.duckdb").unlink()
    restore(Path("pulled.duckdb"), PROJECTS)
    assert load("a") == before


def test_mirroring_an_empty_source_changes_nothing():
    lake = duckdb.connect()
    lake.execute("ATTACH ':memory:' AS lake; CREATE TABLE lake.Disease (bayesian_network VARCHAR[])")
    duckdb.connect("empty.duckdb").close()
    with pytest.raises(RuntimeError, match="nothing was changed"):
        sync_ducklake.push("empty.duckdb", lake, "lake")
    assert lake.execute("SELECT count(*) FROM lake.Disease").fetchone() == (0,)
