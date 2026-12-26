from concurrent.futures import ThreadPoolExecutor

import pytest

import main

C_CPT = [[0.1, 0.2, 0.3, 0.4], [0.9, 0.8, 0.7, 0.6]]


def save(client, name, cpt, parents=(), states=("y", "n"), **extra):
    return client.post(
        "/node",
        json={"id": name, "states": list(states), "parents": list(parents), "cpt": cpt, **extra},
    )


def nodes(client):
    return {n["id"]: n for n in client.get("/network").json()["nodes"]}


def infer(client, **evidence):
    return client.post("/inference", json={"evidence": evidence})


@pytest.fixture
def abc(client):
    """A -> C <- B"""
    assert save(client, "A", [[0.5], [0.5]]).status_code == 200
    assert save(client, "B", [[0.5], [0.5]]).status_code == 200
    assert save(client, "C", C_CPT, ["A", "B"]).status_code == 200
    return client


def test_adding_a_parent_state_keeps_child_probabilities_aligned(abc):
    res = save(abc, "B", [[0.4], [0.4], [0.2]], states=["y", "n", "maybe"])
    expected = [[0.1, 0.2, 0, 0.3, 0.4, 0], [0.9, 0.8, 0, 0.7, 0.6, 0]]
    assert res.json()["updated_nodes"] == {"C": {"parents": ["A", "B"], "cpt": expected}}
    assert nodes(abc)["C"]["cpt"] == expected

    # Inference refuses to guess the missing columns
    res = infer(abc)
    assert res.status_code == 422
    assert "C (2 of 6 columns empty)" in res.json()["detail"]


def test_reordering_states_does_not_change_the_posteriors(abc):
    save(abc, "B", [[0.3], [0.7]])
    before = infer(abc, C="y").json()
    save(abc, "B", [[0.7], [0.3]], states=["n", "y"])
    assert infer(abc, C="y").json() == before


@pytest.mark.parametrize("name, cpt, parents", [
    ("A", [[0.5, 0.5], [0.5, 0.5]], ["C"]),
    ("C", [[0.1, 0.2], [0.9, 0.8]], ["A", "Typo"]),
    ("C", [[0.1], [0.9]], ["A", "B"]),
])
def test_rejected_saves_change_nothing(abc, name, cpt, parents):
    before = abc.get("/network").json()
    assert save(abc, name, cpt, parents).status_code == 422
    assert abc.get("/network").json() == before


def test_failure_halfway_through_a_save_rolls_back(abc, monkeypatch):
    before = abc.get("/network").json()
    write_cpt, calls = main._write_cpt, []

    def fail_on_second_call(*args):
        calls.append(args)
        if len(calls) == 2:
            raise main.HTTPException(status_code=500, detail="disk full")
        write_cpt(*args)

    monkeypatch.setattr(main, "_write_cpt", fail_on_second_call)
    # The first write realigns C, the second one stores B itself
    assert save(abc, "B", [[0.2], [0.8]], states=["n", "y"]).status_code == 500
    assert len(calls) == 2
    assert abc.get("/network").json() == before


def test_names_are_unique_case_insensitively(abc):
    assert save(abc, "a", [[0.5], [0.5]]).status_code == 409


def test_edge_metadata_survives_repeated_node_saves(abc):
    props = {"source": {"value": "paper", "type": "VARCHAR"}}
    edge = {"from_id": "A", "to_id": "C", "label": "CAUSES", "properties": props}
    assert abc.post("/edge", json=edge).status_code == 200
    for _ in range(2):
        assert save(abc, "C", C_CPT, ["A", "B"]).status_code == 200
    edges = {(e["from"], e["to"]): e for e in abc.get("/network").json()["edges"]}
    assert edges["A", "C"]["edgeLabel"] == "CAUSES"
    assert edges["A", "C"]["properties"] == props


def test_saving_a_missing_edge_is_an_error(abc):
    assert abc.post("/edge", json={"from_id": "A", "to_id": "B"}).status_code == 404


@pytest.mark.parametrize("url, params", [
    ("/edge", {"from_id": "A", "to_id": "C"}),
    ("/node/A", {}),
])
def test_losing_a_parent_resets_the_child_cpt(abc, url, params):
    expected = {"parents": ["B"], "cpt": [[0, 0], [0, 0]]}
    assert abc.delete(url, params=params).json()["updated_nodes"] == {"C": expected}
    child = nodes(abc)["C"]
    assert {"parents": child["parents"], "cpt": child["cpt"]} == expected


def test_deleting_a_nonexistent_edge_leaves_the_cpt_alone(abc):
    assert abc.delete("/edge", params={"from_id": "C", "to_id": "A"}).json()["status"] == "not found"
    assert nodes(abc)["C"]["cpt"] == C_CPT


def test_known_posteriors(client):
    """1% prevalence, 90% sensitivity, 5% false positives."""
    save(client, "Disease", [[0.01], [0.99]])
    save(client, "Test", [[0.9, 0.05], [0.1, 0.95]], ["Disease"])
    assert infer(client).json()["Test"]["y"] == pytest.approx(0.0585, abs=1e-4)
    assert infer(client, Test="y").json()["Disease"]["y"] == pytest.approx(0.1538, abs=1e-4)


def test_columns_are_normalized_for_inference(client):
    save(client, "A", [[30], [70]])
    assert infer(client).json() == {"A": {"y": 0.3, "n": 0.7}}


def test_bad_evidence_is_rejected(abc):
    assert infer(abc, Nope="y").status_code == 422
    assert infer(abc, A="nope").status_code == 422


def test_impossible_evidence_is_reported(client):
    save(client, "A", [[1], [0]])
    save(client, "B", [[1, 0], [0, 1]], ["A"])
    res = infer(client, B="n")
    assert res.status_code == 422
    assert "zero probability" in res.json()["detail"]


def test_empty_network(client):
    assert infer(client).json() == {}


def test_concurrent_saves(abc):
    def work(i):
        return save(abc, f"N{i}", [[0.5, 0.5], [0.5, 0.5]], ["A"]).status_code

    with ThreadPoolExecutor(8) as pool:
        assert set(pool.map(work, range(24))) == {200}
    assert len(nodes(abc)) == 27
    assert infer(abc).status_code == 200
