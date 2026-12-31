"""Versioned stage-aware teaching model, not a calibrated physiology solver.

The 18 source documents explain mechanisms, not developmental rate constants.
All new indices are dimensionless synthetic signals. No clinical ranges, age
norms, patient data or disease estimates are inferred. Adult reference-v1
physical quantities are retained unchanged alongside the new indices.
"""
from .temporal_twin import require
from .temporal_twin_development import INDEX
from .temporal_twin_organs import fraction, organ_node, simulate

VERSION = "physiology-education-v2"
PRENATAL = frozenset(("cell", "division", "embryo", "organs", "fetus"))
# A course-position coefficient, not a biological maturation curve.
COURSE_SCALE = dict(zip(INDEX, (.10, .20, .30, .40, .50, .60, .70, .80, .90, 1.0)))


def projection_inputs(state):
    values = simulate(state)["ticks"][-2]
    incoming = {n: [] for n in state["nodes"]}
    for edge in state["edges"]:
        incoming[edge["to"]].append(edge["from"])
    result = {}
    for ident, node in sorted(state["nodes"].items()):
        level, gain = organ_node(node)
        src = sorted(incoming[ident])
        signal = sum(values[n] for n in src)/len(src) if src else values[ident]
        result[ident] = {"level": level, "gain": gain, "signal": round(signal, 9)}
    return result


def quantities(module, stage, inputs):
    """Compute one module from scoped inputs, with no dependency on observations."""
    require(stage in COURSE_SCALE and set(inputs) == {"level", "gain", "signal"},
            "PHYSIOLOGY_DEVELOPMENT_INPUT_MISMATCH", 409)
    level, gain, signal = (fraction(inputs[k]) for k in ("level", "gain", "signal"))
    scale = COURSE_SCALE[stage]
    x = scale*((1-gain)*level+gain*signal)
    post = stage not in PRENATAL
    mature_reproduction = stage in ("teen", "adult")
    # Synthetic algebraic indices: x is a bounded course-scaled response to
    # the corrected local parameter and upstream organ-model signal.
    def q(value, formula):
        return {"value": round(fraction(value), 8), "unit": "1", "formula": formula}
    if module == "genome":
        return {"gene_expression_index": q(x, "x")}
    if module == "cellular":
        return {"cell_growth_index": q(x*(1-level), "x*(1-level)"),
                "cell_activity_index": q(x*level, "x*level")}
    if module == "placenta":
        require(not post, "PHYSIOLOGY_STAGE_MISMATCH", 409)
        return {"placental_exchange_index": q(x*signal, "x*signal")}
    if module == "heart":
        return {"pump_index": q(x*(2-x), "x*(2-x)")}
    if module == "circulation":
        return {"transport_index": q(x*signal, "x*signal")}
    if module == "lung":
        # The course does not model fetal lung air ventilation.
        return {"air_ventilation_index": q(x if post else 0, "x if postnatal else 0")}
    if module == "kidney":
        filtered = x*signal
        returned = filtered*level
        return {"filtration_index": q(filtered, "x*signal"),
                "reabsorption_index": q(returned, "filtration*level"),
                "outflow_index": q(filtered-returned, "filtration-reabsorption")}
    if module == "digestive":
        absorbed = x*signal if post else 0
        return {"absorption_index": q(absorbed, "x*signal if postnatal else 0"),
                "unabsorbed_index": q(1-absorbed, "1-absorption")}
    if module == "liver":
        stored = x*level
        return {"storage_index": q(stored, "x*level"),
                "release_index": q(x-stored, "x-storage")}
    if module == "endocrine":
        return {"feedback_index": q(x*(1-signal), "x*(1-signal)")}
    if module == "neural":
        return {"signal_processing_index": q(x*signal, "x*signal")}
    if module == "sensory":
        return {"transduction_index": q(x*signal, "x*signal")}
    if module == "skin":
        return {"barrier_index": q(x, "x"),
                "exchange_index": q(x*(1-level), "x*(1-level)")}
    if module == "muscle":
        return {"contraction_index": q(x*signal, "x*signal")}
    if module == "support":
        return {"support_index": q(x*(1+signal)/2, "x*(1+signal)/2")}
    if module == "immune":
        # A hypothetical unit input and two sequential abstract filters.
        innate = x
        adaptive = (1-innate)*x*gain
        return {"innate_filter_index": q(innate, "x"),
                "adaptive_filter_index": q(adaptive, "(1-innate)*x*gain"),
                "unfiltered_index": q(1-innate-adaptive, "1-innate-adaptive")}
    if module == "reproductive":
        return {"regulation_index": q(x*signal if mature_reproduction else 0,
                                     "x*signal if teen/adult else 0")}
    require(False, "PHYSIOLOGY_UNKNOWN_MODULE", 409)
