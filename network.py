"""
Rules that keep a Bayesian network consistent. Pure functions, no database.

A network is a dict: {name: {"states": [...], "parents": [...], "cpt": [[...]]}}.
cpt[r][c] is P(state r | parent combination c); the last parent varies fastest.
"""

import math
from itertools import product


class NetworkError(ValueError):
    """The requested change or query would be invalid for this network."""


def column_count(parents: list[str], states: dict[str, list[str]]) -> int:
    return math.prod(len(states[p]) for p in parents)


def zero_cpt(n_states: int, n_cols: int) -> list[list[float]]:
    return [[0.0] * n_cols for _ in range(n_states)]


def _creates_cycle(name: str, parents: list[str], network: dict) -> bool:
    """True if `name` is already an ancestor of one of its proposed parents."""
    stack, seen = list(parents), set()
    while stack:
        current = stack.pop()
        if current == name:
            return True
        if current not in seen:
            seen.add(current)
            stack.extend(network[current]["parents"])
    return False


def validate_node(
    name: str, states: list[str], parents: list[str], cpt: list, network: dict
) -> None:
    """Raise NetworkError if saving this node would make the network invalid.

    Columns that are all zero are allowed (work in progress); inference rejects them.
    """
    if not name.strip():
        raise NetworkError("Node name must not be empty.")
    if not states or any(not s.strip() for s in states):
        raise NetworkError(f"Node '{name}' needs at least one state, and none may be empty.")
    if len(set(states)) != len(states):
        raise NetworkError(f"Node '{name}' has duplicate states.")
    if len(set(parents)) != len(parents):
        raise NetworkError(f"Node '{name}' lists the same parent more than once.")
    if name in parents:
        raise NetworkError(f"Node '{name}' cannot be its own parent.")
    unknown = [p for p in parents if p not in network]
    if unknown:
        raise NetworkError(f"Unknown parent(s) of '{name}': {', '.join(unknown)}.")
    if _creates_cycle(name, parents, network):
        raise NetworkError(f"These parents of '{name}' would create a cycle.")

    n_cols = column_count(parents, {p: network[p]["states"] for p in parents})
    if len(cpt) != len(states) or any(len(row) != n_cols for row in cpt):
        raise NetworkError(
            f"The CPT of '{name}' must have {len(states)} row(s) and {n_cols} column(s)."
        )
    if any(not math.isfinite(p) or p < 0 for row in cpt for p in row):
        raise NetworkError(f"The CPT of '{name}' has negative or non-finite probabilities.")


def match_states(old: list[str], new: list[str]) -> list[int | None]:
    """For each new state, the index of the old state it continues (None = added).

    States match by name. If the count is unchanged, an unmatched state that
    replaces an unmatched one at the same position is treated as a rename.
    """
    matches: list[int | None] = []
    for i, state in enumerate(new):
        if state in old:
            matches.append(old.index(state))
        elif len(old) == len(new) and old[i] not in new:
            matches.append(i)
        else:
            matches.append(None)
    return matches


def remap_child_cpt(
    child: dict, changed: str, new_states: list[str], network: dict
) -> list[list[float]]:
    """Rebuild a child's CPT after the states of its parent `changed` were edited.

    Each probability stays with its parent combination. Columns for added
    states are zero, i.e. still to be filled in.
    """
    parents = child["parents"]
    old_sizes = [len(network[p]["states"]) for p in parents]
    choices = [
        match_states(network[p]["states"], new_states) if p == changed else range(size)
        for p, size in zip(parents, old_sizes)
    ]
    old_columns: list[int | None] = []
    for combo in product(*choices):
        if None in combo:
            old_columns.append(None)
            continue
        col = 0
        for index, size in zip(combo, old_sizes):
            col = col * size + index
        old_columns.append(col)
    return [[0.0 if c is None else row[c] for c in old_columns] for row in child["cpt"]]


def check_complete(network: dict) -> None:
    """Raise NetworkError naming every node whose CPT still has empty columns."""
    problems = []
    for name, node in network.items():
        n_cols = column_count(node["parents"], {p: network[p]["states"] for p in node["parents"]})
        empty = sum(1 for c in range(n_cols) if sum(row[c] for row in node["cpt"]) <= 0)
        if empty:
            problems.append(f"{name} ({empty} of {n_cols} columns empty)")
    if problems:
        raise NetworkError("Fill in these CPTs before running inference: " + ", ".join(problems))
