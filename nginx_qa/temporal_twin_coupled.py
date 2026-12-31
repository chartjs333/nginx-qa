"""Versioned, deterministic coupled *fictional* compartment laboratory.

The inputs are bounded teaching parameters, not patient measurements. Six
fixed-point steps update separate resource pools; the amounts are simulation
units, not age-dependent physiological norms. Every internal transfer is
debited and credited once. Sources/sinks are explicit (including metabolic
O2 use and CO2 production, not a stoichiometric chemistry solver).
"""
from collections import defaultdict

from .temporal_twin import require
from .temporal_twin_development import INDEX
from .temporal_twin_organs import organ_node

VERSION = "physiology-coupled-v3"
STEPS = 6
SCALE = 1000
UNITS = {"oxygen": "model-O2", "co2": "model-CO2", "water": "model-water",
         "nutrient": "model-nutrient", "challenge": "model-exposure", "blood": "model-blood", "heat": "model-heat"}
# Ledger rows: initial/external-in/internal-in/internal-out/external-out/final.
FIELDS = ("initial", "source", "received", "sent", "sink", "final")
CONTROL = ("expression", "growth", "neural", "sensory", "endocrine", "reproductive",
           "barrier", "muscle", "support", "innate", "adaptive", "pump", "filtration",
           "visual", "auditory", "vestibular", "attention", "memory",
           "reabsorbed", "ventilation", "exchange", "pulmonary_flow", "fetal_bypass", "placental_flow")
# Exactly the control fields a node may see in its scoped projection.
LOCAL = {
    "genome": ("expression",), "cellular": ("growth",), "placenta": ("exchange", "placental_flow"),
    "heart": ("pump", "pulmonary_flow", "fetal_bypass"), "circulation": (), "lung": ("ventilation",),
    "kidney": ("filtration", "reabsorbed"), "digestive": (), "liver": (),
    "endocrine": ("endocrine",), "neural": ("neural", "attention", "memory"),
    "sensory": ("sensory", "visual", "auditory", "vestibular"),
    "skin": ("barrier",), "muscle": ("muscle",), "support": ("support",),
    "immune": ("innate", "adaptive"), "reproductive": ("reproductive",),
}
# Evidence pointers are additive: do not alter the historical v1/v2 catalog.
# Page numbers refer to the supplied physical PDFs.
EVIDENCE = {
    "sense": ("3,6-10,23-27", "separate abstract visual, auditory and vestibular signals; no anatomical solver"),
    "skin": ("3-5,41", "barrier and water loss"),
    "infection": ("6-8", "fictional exposure growth and clearance, not disease progression"),
    "kidney-a": ("7-13,19-20", "filtration, reabsorption and water-regulation feedback"),
    "kidney-b": ("7-13,19-20", "same renal mechanisms, second supplied edition"),
    "reproduction": ("3-4,14", "maturation gate and placental exchange; no cycle/fertility prediction"),
    "blood-a": ("3-6,13-14", "oxygen and CO2 carriage; coagulation not simulated"),
    "blood-b": ("3-6,13-14", "same transport mechanisms, second supplied edition"),
    "immune": ("7-13", "separate innate and adaptive clearance"),
    "motion": ("3-14", "support and muscle-loading proxy; no joint solver"),
    "cardio": ("7,15,23-29,74", "pump, circuit circulation and placental/pulmonary transition"),
    "hormone-chart": ("1", "negative feedback axes, aggregate only"),
    "endocrine": ("5,9,14", "water regulation and negative feedback, no hormone concentrations"),
    "metabolism": ("4,11,22-23,30-35", "nutrient storage and release"),
    "lung": ("14-19", "ventilation and oxygen/CO2 exchange"),
    "neural": ("8-13,32,37-39", "sensory, autonomic and muscle signal control"),
    "psyche": ("4-10", "context for abstract attention and short-term signal retention; no mental-state or psychiatric inference"),
    "digestive": ("3,9,11,13,16-21", "absorption, portal nutrient transfer"),
}


def _integer(value):
    require(type(value) is int and 0 <= value <= 10**8, "COUPLED_INVALID_LEDGER", 409)
    return value


def _params(node):
    return tuple(round(v*SCALE) for v in organ_node(node))


def _clip(v):
    return max(0, min(SCALE, v))


class Ledger:
    def __init__(self, modules):
        self.rows = {m: {} for m in modules}
        self.routes = defaultdict(int)

    def row(self, node, resource):
        require(node in self.rows and resource in UNITS, "COUPLED_ROUTE_INVALID", 409)
        return self.rows[node].setdefault(resource, [0]*6)

    def initial(self, node, resource, amount):
        r = self.row(node, resource)
        require(r == [0]*6, "COUPLED_INITIAL_DUPLICATE", 503)
        r[0] = r[5] = _integer(amount)

    def pool(self, node, resource):
        return self.row(node, resource)[5]

    def source(self, node, resource, amount):
        r = self.row(node, resource)
        r[1] += _integer(amount)
        r[5] += amount
        return amount

    def sink(self, node, resource, amount):
        r = self.row(node, resource)
        moved = min(r[5], _integer(amount))
        r[4] += moved
        r[5] -= moved
        return moved

    def move(self, origin, target, resource, amount):
        require(origin != target, "COUPLED_ROUTE_INVALID", 409)
        a, b = self.row(origin, resource), self.row(target, resource)
        moved = min(a[5], _integer(amount))
        a[3] += moved
        a[5] -= moved
        b[2] += moved
        b[5] += moved
        if moved:
            self.routes[(origin, target, resource)] += moved
        return moved

    def audit(self):
        totals = {}
        for resource in UNITS:
            total = [sum(v.get(resource, [0]*6)[i] for v in self.rows.values()) for i in range(6)]
            require(total[2] == total[3] and total[0]+total[1] == total[4]+total[5],
                    "COUPLED_CONSERVATION_FAILURE", 503)
            totals[resource] = total
        for rows in self.rows.values():
            for row in rows.values():
                _check_row(row)
        # Validate the independently accumulated typed-route ledger as well.
        for node, rows in self.rows.items():
            for resource, row in rows.items():
                require(row[2] == sum(v for (a,b,r),v in self.routes.items() if b==node and r==resource)
                        and row[3] == sum(v for (a,b,r),v in self.routes.items() if a==node and r==resource),
                        "COUPLED_ROUTE_LEDGER_MISMATCH", 503)
        return totals


def _check_row(row):
    require(type(row) is list and len(row) == 6, "COUPLED_INVALID_LEDGER", 409)
    a, b, c, d, e, f = map(_integer, row)
    require(a+b+c == d+e+f, "COUPLED_CONSERVATION_FAILURE", 409)


def simulate(state, stage, profile):
    """Typed model compartments independent of legacy generic graph edges.

    All routes are stage-gated and reference only existing module identities.
    Same inputs always yield the same integers across operating systems.
    """
    require(stage in INDEX and (profile is None or stage == "adult"), "COUPLED_STAGE_INVALID", 409)
    nodes = state["nodes"]
    require(set(nodes) <= set(LOCAL) and all(nodes[n]["module"] == n for n in nodes),
            "COUPLED_TOPOLOGY_INVALID", 409)
    age = (INDEX[stage]+1)*100
    post = INDEX[stage] >= INDEX["birth"]
    mature = INDEX[stage] >= INDEX["teen"]
    params = {n:_params(node) for n,node in nodes.items()}
    def capacity(n):
        level, gain = params.get(n, (0,0))
        # Gain also affects the bounded synthetic transfer capacity. This
        # teaching coefficient is invented, not fitted to age or patients.
        return age*level*(3*SCALE+gain)//(4*SCALE*SCALE)
    def gain(n):
        return params.get(n, (0,0))[1]
    def present(*names):
        return all(n in nodes for n in names)
    # Four fictional adult experimental profiles modify only declared inputs.
    demand = 2 if profile == "activity" else 1
    intake = 2 if profile == "absorption" else 1
    heat = 2 if profile == "warm-room" else 1
    ledger = Ledger(nodes)
    if present("circulation"):
        for resource, amount in (("oxygen",age*2),("co2",0),("water",age*8),("nutrient",age*2),("blood",age*4)):
            ledger.initial("circulation",resource,amount)
    if present("liver"):
        ledger.initial("liver","nutrient",capacity("liver"))
    if present("cellular") and not present("circulation"):
        ledger.initial("cellular","nutrient",capacity("cellular"))
    controls = {k:0 for k in CONTROL}
    pump_total = 0
    pulmonary_total = 0
    bypass_total = 0
    placental_total = 0
    filter_total = 0
    return_total = 0
    clear_innate = 0
    clear_adaptive = 0
    # Fixed order, bounded flux amounts; controls are based on the previous
    # step's observations. No real minutes/days are attached to these steps.
    for _ in range(STEPS):
        prior = dict(controls)
        controls["expression"] = capacity("genome")
        controls["growth"] = _clip(capacity("cellular")*(SCALE+prior["expression"])//(2*SCALE))
        # Fixed fictional stimulus channels; no real sensory observations.
        # Prenatal air/light model is absent, a motion signal may be present.
        controls["visual"] = capacity("sensory")*3//4 if post else 0
        controls["auditory"] = capacity("sensory")*(SCALE+prior["neural"])//(3*SCALE) if post else 0
        controls["vestibular"] = capacity("sensory")*(SCALE+prior["muscle"])//(2*SCALE)
        controls["sensory"] = (controls["visual"]+controls["auditory"]+controls["vestibular"])//3
        controls["neural"] = _clip(capacity("neural")*(SCALE+prior["sensory"])//(2*SCALE))
        # Attention and memory here are signal-processing proxies only,
        # not estimates of awareness/psychological state.
        controls["attention"] = controls["neural"]*prior["sensory"]//SCALE
        controls["memory"] = _clip((prior["memory"]*3+controls["attention"])//4)
        water = ledger.pool("circulation","water") if present("circulation") else 0
        deficit = _clip((age*8-water)*SCALE//max(1,age*8))
        controls["endocrine"] = _clip(capacity("endocrine") + gain("endocrine")*deficit//SCALE
                                        - prior["reproductive"]//4) if present("endocrine") else 0
        controls["reproductive"] = capacity("reproductive")*(SCALE+prior["endocrine"])//(2*SCALE) if mature else 0
        controls["muscle"] = _clip(capacity("muscle")*(SCALE+prior["neural"])//(2*SCALE)*demand)
        controls["support"] = _clip(capacity("support")*(SCALE+prior["muscle"])//(2*SCALE))
        controls["barrier"] = capacity("skin")
        controls["pump"] = _clip(capacity("heart")*(SCALE+prior["neural"])//SCALE)
        controls["ventilation"] = capacity("lung")*(SCALE+prior["neural"])//(2*SCALE) if post else 0
        controls["exchange"] = capacity("placenta") if not post else 0
        if present("circulation","heart"):
            pump = ledger.move("circulation","heart","blood",controls["pump"])
            # A deliberately lumped fetal shunt closes at birth. Prenatal
            # pulmonary flow is small (zero before lung exists); after birth
            # all cardiac carrier flow traverses the pulmonary compartment.
            pulmonary = pump if post else pump//4 if present("lung") else 0
            bypass = pump-pulmonary
            if pulmonary and present("lung"):
                ledger.move("heart","lung","blood",pulmonary)
                ledger.move("lung","circulation","blood",pulmonary)
            if bypass:
                ledger.move("heart","circulation","blood",bypass)
            pump_total += pump
            pulmonary_total += pulmonary
            bypass_total += bypass
            # Heart controls distribution; fetal exchange uses placenta, not lung.
            exchanger = "lung" if post else "placenta"
            if present(exchanger):
                perfusion = pulmonary
                if not post:
                    perfusion = ledger.move("circulation","placenta","blood",pump//2)
                    ledger.move("placenta","circulation","blood",perfusion)
                    placental_total += perfusion
                exchange = min(perfusion, controls["ventilation" if post else "exchange"])
                ledger.source(exchanger,"oxygen",exchange)
                ledger.move(exchanger,"circulation","oxygen",exchange)
                ledger.move("circulation",exchanger,"co2",exchange)
                ledger.sink(exchanger,"co2",exchange)
                if not post:
                    for resource in ("water","nutrient"):
                        ledger.source(exchanger,resource,exchange//2)
                        ledger.move(exchanger,"circulation",resource,exchange//2)
            if post and present("digestive","liver"):
                ingestion = capacity("digestive")*intake
                for resource in ("nutrient","water"):
                    ledger.source("digestive",resource,ingestion)
                    absorbed = capacity("digestive")*ingestion//SCALE
                    ledger.move("digestive","liver" if resource=="nutrient" else "circulation",resource,absorbed)
                    ledger.sink("digestive",resource,ingestion-absorbed)
                stored = ledger.pool("liver","nutrient")
                release = stored*(SCALE-controls["endocrine"])//(2*SCALE)
                ledger.move("liver","circulation","nutrient",release)
            # Allocate oxygen/nutrient by bounded demand, not by merely copying
            # dimensionless indices. Consume O2 and produce an explicit CO2 sink/source pair.
            tissues = [m for m in ("cellular","neural","muscle","support","skin","heart","immune","reproductive") if present(m)]
            for m in tissues:
                cap = (controls["muscle"] if m=="muscle" else capacity(m))
                budget = pump*cap//(SCALE*max(1,len(tissues)))
                oxygen = ledger.move("circulation",m,"oxygen",budget)
                nutrient = ledger.move("circulation",m,"nutrient",budget)
                used = min(oxygen,nutrient)
                ledger.sink(m,"oxygen",used)
                ledger.sink(m,"nutrient",used)
                ledger.source(m,"co2",used)  # illustrative yield; not chemical mass conversion
                ledger.source(m,"heat",used)
                ledger.move(m,"circulation","heat",used)
                ledger.move(m,"circulation","co2",used)
                ledger.move(m,"circulation","oxygen",oxygen-used)
                ledger.move(m,"circulation","nutrient",nutrient-used)
            if present("kidney"):
                filtered = ledger.move("circulation","kidney","water",pump*capacity("kidney")//SCALE)
                # Negative feedback: deficit raises the endocrine water-retention drive.
                reabsorb = _clip(params["kidney"][0]+prior["endocrine"]//2)
                returned = ledger.move("kidney","circulation","water",filtered*reabsorb//SCALE)
                ledger.sink("kidney","water",filtered-returned)
                filter_total += filtered
                return_total += returned
            if post and present("skin"):
                warmth = ledger.move("circulation","skin","heat",capacity("skin")//4)
                ledger.sink("skin","heat",warmth//heat)
                sweat = ledger.move("circulation","skin","water",capacity("skin")*heat//10)
                ledger.sink("skin","water",sweat)
                if present("immune"):
                    incoming = capacity("skin")//5
                    ledger.source("skin","challenge",incoming)
                    blocked = ledger.sink("skin","challenge",incoming*controls["barrier"]//SCALE)
                    ledger.move("skin","immune","challenge",incoming-blocked)
                    available = ledger.pool("immune","challenge")
                    ledger.source("immune","challenge",available//10)  # fictional growth
                    controls["innate"] = capacity("immune")
                    removed = ledger.sink("immune","challenge",ledger.pool("immune","challenge")*controls["innate"]//SCALE)
                    clear_innate += removed
                    controls["adaptive"] = _clip(prior["adaptive"]+gain("immune")*removed//SCALE)
                    clear_adaptive += ledger.sink("immune","challenge",ledger.pool("immune","challenge")*controls["adaptive"]//SCALE)
        elif present("cellular"):
            used = ledger.sink("cellular","nutrient",controls["growth"]//10)
            ledger.source("cellular","co2",used)
    totals = ledger.audit()
    controls.update(pump=pump_total, pulmonary_flow=pulmonary_total, fetal_bypass=bypass_total,
                    placental_flow=placental_total, filtration=filter_total, reabsorbed=return_total,
                    innate=clear_innate, adaptive=clear_adaptive)
    local = {}
    for node in sorted(nodes):
        row = {"parameters": list(params[node]), "controls": {k:controls[k] for k in LOCAL[node]},
               "balances": ledger.rows[node]}
        local[node] = row
    contract = {"steps": STEPS, "scale": SCALE, "calibrated": False, "fields": list(FIELDS),
                "units": UNITS, "path": "pulmonary" if post else "placental" if present("placenta") else "undifferentiated",
                "totals": totals, "routes": [[a,b,r,v] for (a,b,r),v in sorted(ledger.routes.items())]}
    return local, contract


def quantities(module, proof, *, stage, organ=None):
    """Reconstruct node display from its bounded local ledger (no global data).

    The full native verifier additionally reruns all six steps and exact hash
    checks the complete report. A scoped worker checks local balance arithmetic,
    own parameters and displayed quantities, not the global route authenticity.
    """
    require(module in LOCAL and type(proof) is dict and set(proof)=={"parameters","controls","balances"},
            "COUPLED_PROJECTION_MISMATCH", 409)
    require(stage in INDEX, "COUPLED_STAGE_INVALID", 409)
    post = INDEX[stage] >= INDEX["birth"]
    parameters = proof["parameters"]
    require(type(parameters) is list and len(parameters)==2 and all(_integer(v)<=SCALE for v in parameters),
            "COUPLED_PROJECTION_MISMATCH", 409)
    if organ is not None:
        require(list(_params(organ))==parameters, "COUPLED_PROJECTION_MISMATCH", 409)
    controls, balances = proof["controls"], proof["balances"]
    require(type(controls) is dict and set(controls)==set(LOCAL[module]) and type(balances) is dict
            and set(balances)<=set(UNITS), "COUPLED_PROJECTION_MISMATCH", 409)
    for key,value in controls.items():
        _integer(value)
        if key not in ("pump","pulmonary_flow","fetal_bypass","placental_flow","filtration","reabsorbed","innate","adaptive"):
            require(value<=SCALE,"COUPLED_PROJECTION_MISMATCH",409)
    for row in balances.values():
        _check_row(row)
    result = {}
    def q(key, value, unit, formula):
        result[key] = {"value":_integer(value)/SCALE,"unit":unit,"formula":formula}
    for key,value in controls.items():
        # Aggregate pump, renal movement and clearances are step totals.
        unit = UNITS["water"] if key in ("filtration","reabsorbed") else UNITS["challenge"] if key in ("innate","adaptive") else UNITS["blood"] if key in ("pump","pulmonary_flow","fetal_bypass","placental_flow") else "1"
        q("coupled_"+key,value,unit,key+"/1000")
    # Show initial/final pools and directionally meaningful transfers; no
    # duplication of the entire global graph in the node projection.
    for resource,row in sorted(balances.items()):
        q("pool_"+resource,row[5],UNITS[resource],"final/1000")
    def flux(key,resource,slot):
        q("coupled_"+key,balances.get(resource,[0]*6)[slot],UNITS[resource],FIELDS[slot]+"/1000")
    if module=="placenta":
        require(not post,"COUPLED_PROJECTION_MISMATCH",409)
    if module=="lung" and not post:
        require(controls["ventilation"]==0 and balances.get("oxygen",[0]*6)[3]==0,"COUPLED_PROJECTION_MISMATCH",409)
    if module=="heart" and post:
        require(controls["fetal_bypass"]==0,"COUPLED_PROJECTION_MISMATCH",409)
    if module=="reproductive" and INDEX[stage]<INDEX["teen"]:
        require(controls["reproductive"]==0,"COUPLED_PROJECTION_MISMATCH",409)
    if module in ("placenta","lung"):
        flux("oxygen_supply","oxygen",3)
        flux("co2_removed","co2",4)
    elif module=="circulation":
        flux("oxygen_distributed","oxygen",3)
    elif module=="digestive":
        flux("absorbed","nutrient",3)
        flux("unabsorbed","nutrient",4)
    elif module=="liver":
        flux("portal_input","nutrient",2)
        flux("nutrient_release","nutrient",3)
    elif module=="skin":
        flux("water_loss","water",4)
        flux("heat_loss","heat",4)
        flux("barrier_clearance","challenge",4)
    elif module=="immune":
        flux("exposure_received","challenge",2)
    elif module in ("cellular","neural","muscle"):
        flux("oxygen_used","oxygen",4)
    if module=="heart":
        row = balances.get("blood",[0]*6)
        require(controls["pump"] == controls["pulmonary_flow"]+controls["fetal_bypass"] == row[2] == row[3],
                "COUPLED_PROJECTION_MISMATCH",409)
    if module=="placenta":
        row = balances.get("blood",[0]*6)
        require(controls["placental_flow"]==row[2]==row[3],"COUPLED_PROJECTION_MISMATCH",409)
    if module=="kidney":
        row = balances.get("water",[0]*6)
        require(controls["filtration"]==row[2] and controls["reabsorbed"]==row[3],
                "COUPLED_PROJECTION_MISMATCH",409)
        q("coupled_water_out",row[4],UNITS["water"],"sink/1000")
    if module=="immune":
        row = balances.get("challenge",[0]*6)
        require(controls["innate"]+controls["adaptive"]==row[4],"COUPLED_PROJECTION_MISMATCH",409)
    # Circulation, digestive and liver may have zero flux before their stage;
    # explicit zero values are still calculated, not mechanism-only labels.
    if not result:
        q("coupled_inactive",0,"1","0")
    return result
