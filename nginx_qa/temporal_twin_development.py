"""Versioned educational life course, not a physiological or clinical model.

The stage dates are arbitrary teaching milestones relative to an observed
single-cell snapshot, not expected biological timings for an individual.
Only the server can assign provenance; the Game review gate commits it.
"""
from datetime import timedelta
from .temporal_twin import TwinError, dt, instant, require
from .temporal_twin_organs import organ_graph

COURSE = "human-education-v1"
# Each step declares additions/retirements of synthetic components and directed
# signal links. During birth the temporary placental model is retired together
# with its incident links; all earlier immutable snapshots retain it.
STAGES = (
    ("cell", "Одна клетка", 0, "Начальная генетическая информация.", "cell",
     ("genome",), (), ()),
    ("division", "Деление клеток", 5, "Появляется модель группы клеток.", "division",
     ("cellular",), (), (("genome", "cellular"),)),
    ("embryo", "Ранний эмбрион", 21, "Формируем первые связанные системы.", "embryo",
     ("support", "placenta", "neural", "heart", "circulation", "digestive", "kidney"), (),
     (("cellular","support"), ("cellular","placenta"), ("cellular","neural"),
      ("cellular","heart"), ("cellular","digestive"), ("cellular","kidney"),
      ("heart","circulation"), ("circulation","heart"), ("placenta","circulation"),
      ("circulation","neural"), ("neural","heart"), ("circulation","kidney"))),
    ("organs", "Формирование органов", 56, "Добавляем модели основных органов и тканей.", "embryo",
     ("lung", "liver", "skin", "muscle", "endocrine", "sensory", "reproductive"), (),
     (("cellular","lung"), ("cellular","liver"), ("cellular","skin"), ("support","muscle"),
      ("cellular","endocrine"), ("neural","sensory"), ("cellular","reproductive"),
      ("circulation","liver"), ("circulation","lung"), ("circulation","digestive"),
      ("circulation","skin"), ("neural","muscle"), ("endocrine","cellular"))),
    ("fetus", "Развитие плода", 140, "Усложняем связи и добавляем модель иммунной системы.", "fetus",
     ("immune",), (), (("cellular","immune"), ("circulation","immune"),
                      ("immune","skin"), ("sensory","neural"), ("muscle","support"),
                      ("endocrine","neural"), ("circulation","muscle"))),
    ("birth", "Рождение", 266, "В симуляции исчезает временная плацентарная модель и переключаются связи.", "newborn",
     (), ("placenta",), (("lung","circulation"), ("digestive","liver"),
                         ("digestive","circulation"), ("skin","neural"))),
    ("infancy", "Младенчество", 631, "Модели растут и получают дополнительные сигналы.", "newborn",
     (), (), (("immune","digestive"), ("neural","lung"), ("liver","circulation"))),
    ("child", "Детство", 2456, "Развиваем взаимодействие движения, восприятия и обмена сигналами.", "child",
     (), (), (("endocrine","support"), ("neural","digestive"), ("muscle","circulation"))),
    ("teen", "Подростковый этап", 5011, "Добавляем условную обратную связь регуляции.", "child",
     (), (), (("endocrine","reproductive"), ("reproductive","endocrine"), ("liver","endocrine"))),
    ("adult", "Взрослый организм", 6836, "Все модели данного курса объединены.", "adult",
     (), (), (("kidney","circulation"), ("immune","circulation"), ("circulation","endocrine"))),
)
INDEX = {s[0]: i for i, s in enumerate(STAGES)}


def topology(index):
    require(type(index) is int and 0 <= index < len(STAGES), "INVALID_DEVELOPMENT_STAGE")
    nodes, links = set(), set()
    for _, _, _, _, _, added, retired, new_links in STAGES[:index+1]:
        nodes.update(added)
        nodes.difference_update(retired)
        links = {(a,b) for a,b in links if a in nodes and b in nodes}
        require(all(a in nodes and b in nodes for a,b in new_links), "INVALID_COURSE_TOPOLOGY", 503)
        links.update(new_links)
    return nodes, links


def describe(index):
    ident, title, day, summary, illustration, _, _, _ = STAGES[index]
    nodes, links = topology(index)
    return {"id": ident, "title": title, "day": day, "summary": summary,
            "illustration": illustration, "models": len(nodes), "links": len(links)}


def stages():
    return [describe(i) for i in range(len(STAGES))]


def document(state):
    return {"nodes": [{"id": ident, "kind": n["kind"], "module": n["module"], "params": n["params"]}
                      for ident, n in sorted(state["nodes"].items())],
            "edges": state["edges"]}


def matches(state, index):
    nodes, links = topology(index)
    return (set(state["nodes"]) == nodes and
            all(n["kind"] == "organ-model" and n["module"] == ident for ident,n in state["nodes"].items()) and
            {(e["from"],e["to"],e["relation"]) for e in state["edges"]} == {(a,b,"signal") for a,b in links})


def root(snap):
    if snap["mode"] != "observed" or not matches(snap["graph"], 0):
        return False
    try:
        organ_graph(document(snap["graph"]), snap["time"])
    except TwinError:
        return False
    return True


def metadata(origin, stage, transition):
    return {"course": COURSE, "origin": origin, "stage": stage, "transition": transition}


def time_for(origin, index):
    try:
        return instant((dt(origin["time"])+timedelta(days=STAGES[index][2])).isoformat())
    except (OverflowError, ValueError):
        raise TwinError("DEVELOPMENT_TIME_RANGE", 409) from None


def transition(base, origin, index):
    """Generate a deterministic next-stage graph; carry corrected parameters."""
    require(0 <= index < len(STAGES)-1, "DEVELOPMENT_COMPLETE", 409)
    require(matches(base["graph"], index), "DEVELOPMENT_GRAPH_MISMATCH", 409)
    target = index+1
    at = time_for(origin, target)
    require(at > base["time"], "DEVELOPMENT_TIME_PAST", 409)
    nodes, links = topology(target)
    specs = []
    for ident in sorted(nodes):
        previous = base["graph"]["nodes"].get(ident)
        if previous:
            # Each model matures by a bounded teaching increment. Keep previous
            # corrections rather than resetting them to a canned stage graph.
            params = dict(previous["params"])
            if ident != "genome":
                params["level"] = round(min(1.0, params["level"] + 0.08), 9)
        else:
            params = {"level": 0.25, "gain": 0.6}
        specs.append({"id": ident, "kind": "organ-model", "module": ident, "params": params})
    graph = {"nodes": specs, "edges": [{"from": a, "to": b, "relation": "signal"} for a,b in sorted(links)]}
    organ_graph(graph, at)
    return at, graph, metadata(origin["id"], STAGES[target][0], "advance")


def difference(index):
    old_nodes, old_links = topology(index)
    nodes, links = topology(index+1)
    return {"added": sorted(nodes-old_nodes), "retired": sorted(old_nodes-nodes),
            "links_added": [list(e) for e in sorted(links-old_links)],
            "links_retired": [list(e) for e in sorted(old_links-links)]}
