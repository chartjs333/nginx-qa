"""Engineering invariants for the fictional V3, not clinical validation."""
import copy
import json
import random
import unittest
from pathlib import Path
from nginx_qa.temporal_twin import canonical, digest, TwinError
from nginx_qa.temporal_twin_development import STAGES
from nginx_qa.temporal_twin_organs import organ_graph
from nginx_qa.temporal_twin_physiology import (evaluate, challenge, local_report, check_local,
    SOURCES, PROFILES, VERSIONS, VERSION, EDUCATION_VERSION, CURRENT_VERSION)
from nginx_qa.temporal_twin_coupled import EVIDENCE, STEPS, UNITS
from tools.evaluate_temporal_twin_task import calculate
from tests.test_temporal_twin_physiology import stage_document, TIME


def report(index, profile=None, doc=None):
    graph = doc or stage_document(index)
    return evaluate(organ_graph(graph,TIME),STAGES[index][0],profile,version=CURRENT_VERSION)


class CoupledTests(unittest.TestCase):
    def test_legacy_digest_replay_all_stages_and_profiles(self):
        golden=json.loads((Path(__file__).parent/"fixtures/temporal-twin-v1-v2-digests.json").read_text())
        actual={}
        for version in (VERSION,EDUCATION_VERSION):
            for index,(stage,*_) in enumerate(STAGES):
                for profile in PROFILES if stage=="adult" else (None,):
                    actual[f"{version}:{stage}:{profile}"]=digest(evaluate(
                        organ_graph(stage_document(index),TIME),stage,profile,version=version))
        self.assertEqual(golden,actual)
        self.assertEqual(len(VERSIONS),3)

    def test_source_crosswalk_exact(self):
        self.assertEqual(len(EVIDENCE),18)
        self.assertEqual(set(EVIDENCE),set(SOURCES))
        self.assertIn("74",EVIDENCE["cardio"][0])
        self.assertIn("no mental-state",EVIDENCE["psyche"][1])

    def test_all_steps_all_stages_conserve_and_replay_native_challenge(self):
        for index,(stage,*_) in enumerate(STAGES):
            graph=stage_document(index)
            state=organ_graph(graph,TIME)
            for profile in PROFILES if stage=="adult" else (None,):
                r=report(index,profile,graph)
                self.assertEqual(r["model"],CURRENT_VERSION)
                self.assertFalse(r["validated"]);self.assertFalse(r["patient_specific"])
                self.assertEqual(set(r["nodes"]),set(state["nodes"]))
                contract=r["coupled_contract"]
                self.assertEqual(contract["steps"],STEPS)
                self.assertFalse(contract["calibrated"])
                self.assertEqual(set(contract["totals"]),set(UNITS))
                self.assertEqual(len(canonical(r).encode()),len(canonical(report(index,profile,graph)).encode()))
                self.assertEqual(r,report(index,profile,graph))
                for resource,(a,b,c,d,e,f) in contract["totals"].items():
                    self.assertEqual(c,d)
                    self.assertEqual(a+b,e+f)
                    self.assertEqual(c,sum(v for _,_,res,v in contract["routes"] if res==resource))
                for a,b,res,amount in contract["routes"]:
                    self.assertIn(a,state["nodes"]);self.assertIn(b,state["nodes"])
                    self.assertGreater(amount,0)
                for ident,node in r["nodes"].items():
                    self.assertTrue(node["quantities"])
                    scoped=local_report(r,ident)
                    self.assertNotIn("coupled_contract",scoped)
                    self.assertNotIn("nodes",scoped)
                    check_local(scoped,ident,ident,organ=state["nodes"][ident])
                task={"graph":graph,"development":{"stage":stage},"physiology_challenge":challenge(r)}
                self.assertEqual(calculate(task),r)
                task["physiology_challenge"]["report_sha256"]="a"*64
                with self.assertRaises(TwinError):calculate(task)
                self.assertLess(len(canonical(r).encode()),64*1024)

    def test_birth_switch_and_fetal_shunt(self):
        before,after=report(4),report(5)
        b,a=before["nodes"],after["nodes"]
        self.assertEqual(b["lung"]["coupled_proof"]["controls"]["ventilation"],0)
        self.assertGreater(a["lung"]["coupled_proof"]["controls"]["ventilation"],0)
        self.assertGreater(b["heart"]["coupled_proof"]["controls"]["fetal_bypass"],0)
        self.assertEqual(a["heart"]["coupled_proof"]["controls"]["fetal_bypass"],0)
        self.assertEqual(b["placenta"]["coupled_proof"]["controls"]["placental_flow"]>0,True)
        self.assertNotIn("placenta",a)
        self.assertIn(["lung","circulation","oxygen"],[v[:3] for v in after["coupled_contract"]["routes"]])
        self.assertIn(["placenta","circulation","oxygen"],[v[:3] for v in before["coupled_contract"]["routes"]])

    def test_cross_organ_effects_and_profile_inputs(self):
        graph=stage_document(9);base=report(9,"rest",graph)
        changed=copy.deepcopy(graph)
        next(n for n in changed["nodes"] if n["id"]=="heart")["params"]["level"]=0
        no_pump=report(9,"rest",changed)
        self.assertGreater(base["nodes"]["kidney"]["coupled_proof"]["controls"]["filtration"],0)
        self.assertEqual(no_pump["nodes"]["kidney"]["coupled_proof"]["controls"]["filtration"],0)
        self.assertNotEqual(base["nodes"]["circulation"]["quantities"],no_pump["nodes"]["circulation"]["quantities"])
        self.assertGreater(report(9,"absorption")["nodes"]["digestive"]["coupled_proof"]["balances"]["nutrient"][1],
                           base["nodes"]["digestive"]["coupled_proof"]["balances"]["nutrient"][1])
        self.assertGreater(report(9,"warm-room")["nodes"]["skin"]["coupled_proof"]["balances"]["water"][4],
                           base["nodes"]["skin"]["coupled_proof"]["balances"]["water"][4])
        self.assertEqual(base["nodes"]["heart"]["quantities"]["cardiac_output"]["value"],5.04)
        self.assertEqual(base["reference_lab"],VERSION)
        self.assertEqual(report(7)["nodes"]["reproductive"]["coupled_proof"]["controls"]["reproductive"],0)
        self.assertGreater(report(8)["nodes"]["reproductive"]["coupled_proof"]["controls"]["reproductive"],0)

    def test_scoped_v3_tampering_and_extreme_inputs(self):
        graph=stage_document(9);state=organ_graph(graph,TIME);r=report(9,"rest",graph)
        proof=local_report(r,"kidney")
        for edit in (
            lambda d:d["coupled_proof"]["balances"]["water"].__setitem__(5,999),
            lambda d:d["coupled_proof"]["parameters"].__setitem__(0,0),
            lambda d:d["quantities"]["coupled_filtration"].__setitem__("value",999),
            lambda d:d["coupled_proof"]["balances"].__setitem__("private",[0]*6),
            lambda d:d["coupled_proof"]["controls"].__setitem__("filtration",0),
        ):
            bad=copy.deepcopy(proof);edit(bad)
            with self.assertRaises(TwinError):check_local(bad,"kidney","kidney",organ=state["nodes"]["kidney"])
        rng=random.Random(731)
        for index in range(10):
            for case in range(12):
                doc=stage_document(index)
                for n in doc["nodes"]:
                    n["params"]={"level":0 if case==0 else 1 if case==1 else rng.random(),
                                 "gain":0 if case==0 else 1 if case==1 else rng.random()}
                r=report(index,"activity" if index==9 else None,doc)
                self.assertTrue(all(a+b+c==d+e+f for a,b,c,d,e,f in r["coupled_contract"]["totals"].values()))
                self.assertTrue(all(v>=0 for n in r["nodes"].values() for row in n["coupled_proof"]["balances"].values() for v in row))
