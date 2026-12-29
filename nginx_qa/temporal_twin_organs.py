"""Bounded, deterministic software organ models. No clinical quantities.

The model contract is deliberately synthetic: parameters and outputs are
dimensionless numbers in [0, 1]. Links mix the preceding tick's outputs.
There is no code, URI, image or arbitrary text in a game graph.
"""
import re
from .temporal_twin import exact, graph, require

MODELS = {"genome", "heart", "lung", "neural", "liver", "kidney", "support"}
MAX_ORGANS = 32


def fraction(value):
    require(type(value) in (int, float) and 0 <= value <= 1, "INVALID_SYNTHETIC_PARAMETER")
    return float(value)


def organ_node(node):
    require(node["kind"] == "organ-model" and node["module"] in MODELS, "UNAPPROVED_ORGAN")
    p = exact(node["params"], ("level", "gain"))
    return fraction(p["level"]), fraction(p["gain"])


def organ_graph(document, at):
    state = graph(document, at)
    require(1 <= len(state["nodes"]) <= MAX_ORGANS, "ORGAN_LIMIT")
    for ident, node in state["nodes"].items():
        organ_node(node)
        require(re.fullmatch(re.escape(node["module"]) + r"(?:-[1-9][0-9]?)?", ident), "SYNTHETIC_NODE_ID_REQUIRED")
    require(all(e["relation"] == "signal" for e in state["edges"]), "UNAPPROVED_ORGAN_LINK")
    return state


def model(node, signal):
    """Different software response functions, not physiological assertions."""
    level, gain = organ_node(node)
    signal = fraction(signal)
    mixed = (1 - gain) * level + gain * signal
    module = node["module"]
    if module == "heart":
        output = mixed * (2 - mixed)
    elif module == "lung":
        output = (mixed + level) / 2
    elif module == "neural":
        output = mixed * mixed
    elif module == "liver":
        output = mixed / (1 + mixed)
    elif module == "kidney":
        output = mixed * (1 - gain / 2)
    elif module == "support":
        output = (mixed + signal) / 2
    else:
        output = level
    return round(fraction(output), 9)


def simulate(state, ticks=4):
    require(type(ticks) is int and 1 <= ticks <= 32, "INVALID_TICK_COUNT")
    nodes = state["nodes"]
    values = {ident: organ_node(node)[0] for ident, node in nodes.items()}
    incoming = {ident: [] for ident in nodes}
    for edge in state["edges"]:
        incoming[edge["to"]].append(edge["from"])
    history = [values]
    for _ in range(ticks):
        # Synchronous evaluation makes cycles deterministic and avoids recursion.
        values = {ident: model(node, sum(values[i] for i in incoming[ident]) / len(incoming[ident])
                               if incoming[ident] else values[ident])
                  for ident, node in sorted(nodes.items())}
        history.append(values)
    return {"model": "synthetic-organ-v1", "validated": False, "unit": "dimensionless", "ticks": history}


def model_projection(state, ident):
    """Return only the given organ's local tick outputs and aggregated inputs."""
    result = simulate(state)
    incoming = [e["from"] for e in state["edges"] if e["to"] == ident]
    inputs = [sum(row[i] for i in incoming) / len(incoming) if incoming else row[ident]
              for row in result["ticks"][:-1]]
    return {"model": result["model"], "inputs": inputs,
            "outputs": [row[ident] for row in result["ticks"][1:]], "validated": False}
