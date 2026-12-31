"""Versioned, auditable reference physiology, never patient-specific medicine.

The existing dimensionless organ contract is retained for historical replay.
This model evaluates approved developmental stages and an independent adult
reference laboratory. No observed measurements, identity, or clinical
thresholds enter any equation. Fixed profiles are fictional teaching inputs.
Changing coefficients or report shape requires a new version, not a rewrite.
"""
from .temporal_twin import canonical, digest, require

VERSION = "physiology-reference-v1"
from . import temporal_twin_development_physiology as educational
from . import temporal_twin_coupled as coupled
EDUCATION_VERSION = educational.VERSION
CURRENT_VERSION = coupled.VERSION
VERSIONS = (VERSION, EDUCATION_VERSION, CURRENT_VERSION)
PROFILES = ("rest", "activity", "warm-room", "absorption")
# Page references refer to the user's original PDF pages, not medical guidelines.
# Source material is not redistributed. Sources are grouped by mechanism and
# deliberately include both editions supplied for blood and renal physiology.
SOURCES = {
    "sense": ("12 Auge - Ohr  neu 25 .pdf", 38, "3-11,23-25"),
    "skin": ("13 Haut.pdf", 41, "3-5,40-41"),
    "infection": ("17 Infektionskrankheiten.pdf", 89, "3-7"),
    "kidney-a": ("5 NiereHarnwege.pdf", 55, "3,7-13,19-20"),
    "reproduction": ("6 Gynäkologie.pdf", 20, "3-4,14"),
    "blood-a": ("7 Blut.pdf", 28, "3-8,10-14"),
    "immune": ("8 Immunologie.pdf", 39, "3-13"),
    "motion": ("Bewegungsapparat2023.pdf", 16, "3-6,9-14"),
    "blood-b": ("Blut.pdf", 28, "3-8,10-14"),
    "cardio": ("Herz-Kreislauf2022.pdf", 76, "3-12,15,23-29"),
    "hormone-chart": ("HormoneÜbersicht.pdf", 1, "1"),
    "endocrine": ("Hormonsystem.pdf", 26, "3-6,9-10,14,20-23"),
    "metabolism": ("LeberStoffwechsel2024.pdf", 51, "3-10,16,22,30-35"),
    "lung": ("LungeAtmung2024.pdf", 46, "3,12-19"),
    "neural": ("Nervensystem.pdf", 78, "3-12,28,32,37-39"),
    "kidney-b": ("NiereHarnwege.pdf", 55, "3,7-13,19-20"),
    "psyche": ("Psychiatrie.pdf", 63, "3-10"),
    "digestive": ("Verdauungsorgane26.pdf", 59, "3-4,8-13,16-21"),
}
# Original paraphrases, not copied prose. Psychiatric and infectious disease
# material informs contextual mechanisms only, not diagnosis or pathogen models.
MECHANISMS = {
    "genome": ("Генетическая информация и развитие клеток", ("reproduction", "neural")),
    "cellular": ("Деление, дифференцировка и клеточный обмен", ("metabolism", "reproduction")),
    "placenta": ("Обмен газов и веществ между материнской и плодовой сторонами", ("reproduction", "lung", "cardio")),
    "heart": ("Сердечный насос: частота, объём изгнания и поток крови", ("cardio",)),
    "circulation": ("Перенос кислорода гемоглобином, кровоток и доставка веществ", ("cardio", "blood-a", "blood-b", "lung")),
    "lung": ("Вентиляция альвеол и обмен дыхательных газов", ("lung", "blood-a", "blood-b")),
    "kidney": ("Фильтрация плазмы, обратное всасывание, водный баланс", ("kidney-a", "kidney-b", "endocrine")),
    "digestive": ("Перенос и всасывание веществ из просвета кишечника", ("digestive", "metabolism")),
    "liver": ("Поступление веществ через воротную вену и хранение гликогена", ("metabolism", "digestive", "blood-a", "blood-b")),
    "endocrine": ("Гормональная обратная связь, регуляция сахара и воды", ("endocrine", "hormone-chart", "metabolism", "kidney-a", "kidney-b")),
    "neural": ("Проведение сигналов, рефлексы и регуляция органов; психика рассматривается отдельно от численных моделей", ("neural", "psyche")),
    "sensory": ("Преобразование света, звука и движения в нервные сигналы", ("sense", "neural")),
    "skin": ("Барьер, теплообмен, потеря воды и чувствительность", ("skin", "immune", "kidney-a", "kidney-b")),
    "muscle": ("Возбуждение, сокращение и механический момент силы", ("neural", "motion", "metabolism")),
    "support": ("Скелет, суставы и механическая нагрузка", ("motion", "endocrine")),
    "immune": ("Барьерная, врождённая и адаптивная защита; общие механизмы инфекции", ("immune", "infection", "skin", "blood-a", "blood-b")),
    "reproductive": ("Созревание и гормональная регуляция репродуктивной системы", ("reproduction", "hormone-chart", "endocrine")),
}
# Only known directed mechanisms are labelled. Legacy generic arcs are NOT
# interpreted as blood vessels, neurons or transport in a numerical solver.
LINKS = {
    ("placenta", "circulation"): "placental-exchange",
    ("heart", "circulation"): "cardiac-flow",
    ("circulation", "heart"): "venous-return",
    ("circulation", "lung"): "pulmonary-perfusion",
    ("lung", "circulation"): "pulmonary-gas-exchange",
    ("circulation", "kidney"): "renal-perfusion",
    ("kidney", "circulation"): "water-solute-regulation",
    ("circulation", "neural"): "brain-perfusion",
    ("neural", "heart"): "autonomic-regulation",
    ("neural", "lung"): "respiratory-control",
    ("neural", "digestive"): "autonomic-digestion",
    ("neural", "muscle"): "motor-signal",
    ("sensory", "neural"): "afferent-signal",
    ("skin", "neural"): "cutaneous-sensation",
    ("digestive", "liver"): "portal-nutrients",
    ("digestive", "circulation"): "absorbed-nutrients",
    ("liver", "circulation"): "metabolic-exchange",
    ("circulation", "liver"): "hepatic-perfusion",
    ("circulation", "skin"): "heat-transport",
    ("circulation", "muscle"): "muscle-perfusion",
    ("muscle", "circulation"): "metabolic-demand",
    ("muscle", "support"): "mechanical-load",
    ("support", "muscle"): "mechanical-attachment",
    ("endocrine", "support"): "bone-regulation",
    ("endocrine", "reproductive"): "gonadal-regulation",
    ("reproductive", "endocrine"): "gonadal-feedback",
    ("endocrine", "neural"): "neuroendocrine-feedback",
    ("immune", "skin"): "barrier-defence",
    ("immune", "digestive"): "mucosal-defence",
    ("circulation", "immune"): "immune-cell-transport",
    ("immune", "circulation"): "immune-signal-transport",
}
# The values are explicit synthetic inputs, not normal ranges, dosing advice,
# measured physiology or diagnostic thresholds. Clinical calibration is absent.
_REFERENCE = {"hr": 72, "edv": 120, "esv": 50, "svr": 17, "cvp": 4,
              "rr": 12, "tidal": 500, "dead": 150, "hb": 14, "sat": .97,
              "pao2": 95, "vo2": 250, "hematocrit": .42, "renal_share": .20,
              "filter_fraction": .20, "water_reabsorbed_fraction": .99,
              "water_in_ml_min": 2.0, "sweat_ml_min": .4,
              "other_water_loss_ml_min": .3, "surface_temp_c": 33,
              "ambient_temp_c": 23, "conductance_w_per_k": 4,
              "heat_w": 80, "gut_load_g": 20, "absorbed_fraction": .25,
              "hepatic_fraction": .3, "reference_pool_target_g": 2.0, "feedback_scale_g": 1.0,
              "muscle_force_n": 100, "lever_m": .04,
              "area_m2": .005}
_PATCH = {"rest": {}, "activity": {"hr": 105, "esv": 43, "svr": 11,
          "rr": 20, "tidal": 650, "vo2": 650, "heat_w": 160,
          "sweat_ml_min": 1.0, "muscle_force_n": 180},
          "warm-room": {"ambient_temp_c": 29, "sweat_ml_min": .9},
          "absorption": {"gut_load_g": 40, "absorbed_fraction": .45, "hepatic_fraction": .4}}


def profile_inputs(profile):
    require(isinstance(profile, str) and profile in PROFILES, "INVALID_PHYSIOLOGY_PROFILE")
    return {**_REFERENCE, **_PATCH[profile]}


def reference(profile):
    """Small coupled reference laboratory, algebraic and conservative.

    Deliberately no interpolation across age, treatment, diagnosis, forecasting,
    arbitrary user-supplied physiological inputs or estimation of patient values.
    All rates are a fixed reference interval, not a longitudinal integrator.
    """
    p = profile_inputs(profile)
    sv = p["edv"] - p["esv"]
    co = p["hr"] * sv / 1000
    map_ = p["cvp"] + co * p["svr"]
    vent = p["rr"] * p["tidal"] / 1000
    alveolar = p["rr"] * (p["tidal"] - p["dead"]) / 1000
    cao2 = 1.34 * p["hb"] * p["sat"] + .003 * p["pao2"]
    delivery = co * 10 * cao2
    cvo2 = cao2 - p["vo2"] / (co * 10)
    rpf = co * 1000 * p["renal_share"] * (1-p["hematocrit"])
    gfr = rpf * p["filter_fraction"]
    returned = gfr * p["water_reabsorbed_fraction"]
    urine = gfr - returned
    loss = urine + p["sweat_ml_min"] + p["other_water_loss_ml_min"]
    absorption = p["gut_load_g"] * p["absorbed_fraction"]
    remaining = p["gut_load_g"] - absorption
    stored = absorption * p["hepatic_fraction"]
    circulating = absorption - stored
    # A toy negative-feedback mass transfer from the released pool to tissue.
    # The reference target and saturation scale are fictional masses, not
    # glucose concentrations, insulin doses, or diagnostic targets.
    excess = max(0, circulating-p["reference_pool_target_g"])
    drive = excess / (p["feedback_scale_g"]+excess)
    uptake = excess * drive
    final_pool = circulating-uptake
    heat_loss = (p["conductance_w_per_k"] * (p["surface_temp_c"]-p["ambient_temp_c"])
                 + p["sweat_ml_min"] * 2400 / 60)
    m = lambda v, unit, formula: {"value": round(v, 8), "unit": unit, "formula": formula}
    result = {
        "heart": {"heart_rate": m(p["hr"], "beat/min", "reference-input"), "stroke_volume": m(sv,"mL/beat","EDV-ESV"),
                  "cardiac_output": m(co,"L/min","HR*SV/1000"), "ejection_fraction": m(sv/p["edv"],"1","SV/EDV")},
        "circulation": {"mean_pressure": m(map_,"mmHg","CVP+CO*SVR"), "arterial_oxygen_content": m(cao2,"mL O2/dL","1.34*Hb*SaO2+0.003*PaO2"),
                        "oxygen_delivery": m(delivery,"mL O2/min","CO*10*CaO2"), "venous_oxygen_content": m(cvo2,"mL O2/dL","CaO2-VO2/(CO*10)"),
                        "oxygen_extraction": m(p["vo2"]/delivery,"1","VO2/DO2")},
        "lung": {"minute_ventilation": m(vent,"L/min","RR*VT/1000"), "alveolar_ventilation": m(alveolar,"L/min","RR*(VT-VD)/1000")},
        "kidney": {"renal_plasma_flow": m(rpf,"mL/min","CO*1000*renal_share*(1-Hct)"),
                   "filtration": m(gfr,"mL/min","RPF*filtration_fraction"), "water_return": m(returned,"mL/min","GFR*reabsorbed_fraction"),
                   "urine_flow": m(urine,"mL/min","GFR-water_return"), "water_balance": m(p["water_in_ml_min"]-loss,"mL/min","input-urine-sweat-other_loss")},
        "digestive": {"initial_nutrient": m(p["gut_load_g"],"g","reference-input"), "absorbed": m(absorption,"g","load*absorbed_fraction"),
                      "remaining_in_gut": m(remaining,"g","load-absorbed")},
        "liver": {"stored_glucose_equivalent": m(stored,"g","absorbed*hepatic_fraction"), "released_glucose_equivalent": m(circulating,"g","absorbed-stored")},
        "endocrine": {"illustrative_regulatory_drive": m(drive,"1","excess/(scale+excess) [illustrative]"),
                      "illustrative_tissue_transfer": m(uptake,"g","excess*drive [illustrative]"),
                      "reference_pool_remaining": m(final_pool,"g","released-tissue_transfer [illustrative]")},
        "skin": {"skin_heat_loss": m(heat_loss,"W","conductance*(Tskin-Tair)+sweat*2400/60"),
                 "net_heat": m(p["heat_w"]-heat_loss,"W","heat_input-heat_loss")},
        "muscle": {"reference_force": m(p["muscle_force_n"],"N","reference-input"), "joint_moment": m(p["muscle_force_n"]*p["lever_m"],"N*m","force*lever")},
        "support": {"reference_section_stress": m(p["muscle_force_n"]/p["area_m2"],"Pa","force/area")},
    }
    # No disease thresholds: these checks enforce conservation and arithmetic.
    require(0 <= cvo2 <= cao2 and delivery >= p["vo2"] and 0 <= urine <= gfr and 0 <= alveolar <= vent and 0 <= uptake <= circulating,
            "PHYSIOLOGY_REFERENCE_INCONSISTENT", 503)
    return result


def _course_stage(state, stage):
    if stage is None:
        return None
    # Local import avoids a dependency cycle with the stage catalog.
    from . import temporal_twin_development as life
    require(isinstance(stage, str) and stage in life.INDEX and life.matches(state, life.INDEX[stage]),
            "PHYSIOLOGY_STAGE_MISMATCH", 409)
    return stage


def evaluate(state, stage=None, profile=None, *, version=VERSION):
    require(version in VERSIONS, "PHYSIOLOGY_MODEL_UNKNOWN", 409)
    # Generic and historical reports retain their original byte contract.
    require(version == VERSION or stage is not None, "PHYSIOLOGY_STAGE_REQUIRED", 409)
    stage = _course_stage(state, stage)
    if stage == "adult":
        profile = profile or "rest"
        quantities = reference(profile)
    else:
        require(profile is None, "PHYSIOLOGY_ADULT_REQUIRED", 409)
        quantities = {}
    development_inputs = educational.projection_inputs(state) if version == EDUCATION_VERSION else {}
    coupled_nodes, coupled_contract = coupled.simulate(state, stage, profile) if version == CURRENT_VERSION else ({}, None)
    nodes = {}
    for ident, n in sorted(state["nodes"].items()):
        if n["kind"] != "organ-model" or n["module"] not in MECHANISMS:
            continue
        module = n["module"]
        mechanism, source_ids = MECHANISMS[module]
        numbers = quantities.get(module, {})
        node = {"module": module, "mechanism": mechanism, "sources": list(source_ids),
                "status": "reference-equations" if numbers else "mechanism-only", "quantities": numbers}
        if version == EDUCATION_VERSION:
            inputs = development_inputs[ident]
            node = {**node, "status": "reference-equations" if numbers else "development-equations",
                    "quantities": {**numbers, **educational.quantities(module, stage, inputs)},
                    "development_inputs": inputs}
        if version == CURRENT_VERSION:
            proof = coupled_nodes[ident]
            node = {**node, "status": "coupled-equations",
                    "quantities": {**numbers, **coupled.quantities(module, proof, stage=stage)}, "coupled_proof": proof}
        nodes[ident] = node
    path = ("placental" if stage in ("embryo", "organs", "fetus") else
            "pulmonary" if stage in ("birth", "infancy", "child", "teen", "adult") else "undifferentiated")
    links = [{"from": edge["from"], "to": edge["to"], "mechanism": LINKS.get((nodes[edge["from"]]["module"],
               nodes[edge["to"]]["module"]), "abstract-signal")}
             for edge in state["edges"] if edge["from"] in nodes and edge["to"] in nodes]
    doc = {"model": version, "validated": False, "patient_specific": False, "stage": stage,
           "profile": profile, "scope": "adult-reference-lab" if profile else "mechanism-only",
           "oxygen_path": path, "nodes": nodes, "links": links}
    if version == EDUCATION_VERSION:
        doc["scope"] = "adult-reference-lab" if profile else "development-reference-lab"
        doc["development_contract"] = {"course_scale": educational.COURSE_SCALE[stage],
                                      "formula": "x=course_scale*((1-gain)*level+gain*signal)",
                                      "unit": "1", "calibrated": False}
    if version == CURRENT_VERSION:
        doc["scope"] = "coupled-adult-lab" if profile else "coupled-development-lab"
        doc["coupled_contract"] = coupled_contract
        doc["reference_lab"] = VERSION if profile else None
    if profile:
        doc["reference_inputs"] = profile_inputs(profile)
    # Dense free-form legacy graphs may have 1,024 arbitrary edges. Keep
    # their existing graph, but do not duplicate a huge list of abstract
    # signals in the new report. Curriculum topology is always bounded.
    if stage is None and len(canonical(doc)) > 48*1024:
        doc["links"] = []
        doc["link_scope"] = "omitted-large-generic-graph"
    canonical(doc)
    return doc


def challenge(report):
    return {"model": report["model"], "stage": report["stage"], "profile": report["profile"], "report_sha256": digest(report)}


def local_report(report, node):
    require(node in report["nodes"], "PHYSIOLOGY_NODE_REQUIRED", 409)
    return {"model": report["model"], "validated": False, "patient_specific": False, "stage": report["stage"],
            "profile": report["profile"], "node": node, **report["nodes"][node]}


def check_local(doc, node, module, *, organ=None, inputs=None):
    """Check a module-scoped projection independently in the actual worker."""
    require(doc["node"] == node and doc["module"] == module and doc["model"] in VERSIONS and
            doc["validated"] is False and doc["patient_specific"] is False and module in MECHANISMS,
            "PHYSIOLOGY_PROJECTION_MISMATCH", 503)
    mechanism, src = MECHANISMS[module]
    require(doc["mechanism"] == mechanism and doc["sources"] == list(src), "PHYSIOLOGY_PROJECTION_MISMATCH", 503)
    expected = reference(doc["profile"]).get(module, {}) if doc["stage"] == "adult" else {}
    status = "reference-equations" if expected else "mechanism-only"
    if doc["model"] == EDUCATION_VERSION:
        dev = doc["development_inputs"]
        if organ is not None:
            from .temporal_twin_organs import organ_node
            level, gain = organ_node(organ)
            require(dev["level"] == level and dev["gain"] == gain and inputs is not None
                    and dev["signal"] == round(inputs[-1], 9), "PHYSIOLOGY_PROJECTION_MISMATCH", 503)
        status = "reference-equations" if expected else "development-equations"
        expected = {**expected, **educational.quantities(module, doc["stage"], dev)}
    if doc["model"] == CURRENT_VERSION:
        require(doc["stage"] in coupled.INDEX, "PHYSIOLOGY_PROJECTION_MISMATCH", 503)
        expected = {**expected, **coupled.quantities(module, doc["coupled_proof"], stage=doc["stage"], organ=organ)}
        status = "coupled-equations"
    require((doc["stage"] == "adult" or doc["profile"] is None) and doc["quantities"] == expected and
            doc["status"] == status, "PHYSIOLOGY_PROJECTION_MISMATCH", 503)
