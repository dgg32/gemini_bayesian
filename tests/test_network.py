import pytest

from network import NetworkError, check_complete, match_states, remap_child_cpt, validate_node

NET = {
    "A": {"states": ["y", "n"], "parents": [], "cpt": [[0.5], [0.5]]},
    "B": {"states": ["y", "n"], "parents": [], "cpt": [[0.5], [0.5]]},
    # columns: (A=y,B=y) (A=y,B=n) (A=n,B=y) (A=n,B=n)
    "C": {
        "states": ["y", "n"],
        "parents": ["A", "B"],
        "cpt": [[0.1, 0.2, 0.3, 0.4], [0.9, 0.8, 0.7, 0.6]],
    },
}


@pytest.mark.parametrize("old, new, expected", [
    (["y", "n"], ["y", "n", "m"], [0, 1, None]),
    (["y", "n"], ["m", "y", "n"], [None, 0, 1]),
    (["y", "n"], ["n", "y"], [1, 0]),
    (["y", "n"], ["yes", "n"], [0, 1]),
    (["y", "n"], ["yes", "no"], [0, 1]),
    (["y", "m", "n"], ["y", "n"], [0, 2]),
])
def test_match_states(old, new, expected):
    assert match_states(old, new) == expected


@pytest.mark.parametrize("parent, states, first_row", [
    ("B", ["y", "n", "m"], [0.1, 0.2, 0, 0.3, 0.4, 0]),
    ("A", ["y", "n", "m"], [0.1, 0.2, 0.3, 0.4, 0, 0]),
    ("A", ["m", "y", "n"], [0, 0, 0.1, 0.2, 0.3, 0.4]),
    ("B", ["n", "y"], [0.2, 0.1, 0.4, 0.3]),
    ("B", ["yes", "no"], [0.1, 0.2, 0.3, 0.4]),
    ("B", ["n"], [0.2, 0.4]),
])
def test_probabilities_follow_their_parent_combination(parent, states, first_row):
    assert remap_child_cpt(NET["C"], parent, states, NET)[0] == first_row


@pytest.mark.parametrize("name, states, parents, cpt, message", [
    (" ", ["y"], [], [[1]], "name"),
    ("D", [], [], [], "at least one state"),
    ("D", ["y", ""], [], [[1], [0]], "empty"),
    ("D", ["y", "y"], [], [[1], [0]], "duplicate"),
    ("D", ["y"], ["A", "A"], [[1] * 4], "more than once"),
    ("D", ["y"], ["D"], [[1]], "own parent"),
    ("D", ["y"], ["Typo"], [[1]], "Typo"),
    ("A", ["y", "n"], ["C"], [[1, 1], [0, 0]], "cycle"),
    ("D", ["y", "n"], ["A"], [[1], [0]], "2 column"),
    ("D", ["y", "n"], [], [[1]], "2 row"),
    ("D", ["y", "n"], [], [[-0.5], [1.5]], "negative"),
    ("D", ["y", "n"], [], [[float("nan")], [1]], "non-finite"),
])
def test_invalid_nodes_are_rejected(name, states, parents, cpt, message):
    with pytest.raises(NetworkError, match=message):
        validate_node(name, states, parents, cpt, NET)


def test_valid_and_draft_nodes_are_accepted():
    validate_node("D", ["y", "n"], ["C"], [[0.1, 0.2], [0.9, 0.8]], NET)
    validate_node("D", ["y", "n"], ["C"], [[0, 0], [0, 0]], NET)


def test_incomplete_cpts_are_named():
    check_complete(NET)
    draft = {**NET, "B": {**NET["B"], "cpt": [[0], [0]]}}
    with pytest.raises(NetworkError, match="B .1 of 1"):
        check_complete(draft)
