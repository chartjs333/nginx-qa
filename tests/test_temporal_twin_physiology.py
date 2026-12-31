"""Mathematical verification, not clinical validation or provider qualification."""
import copy
import hashlib
import unittest
from nginx_qa.temporal_twin import TwinError, canonical, digest
from nginx_qa.temporal_twin_development import STAGES, topology
from nginx_qa.temporal_twin_organs import organ_graph, MODELS
from nginx_qa.temporal_twin_physiology import (SOURCES, MECHANISMS, PROFILES, reference,
    profile_inputs, evaluate, challenge, check_local, local_report)
from tools.evaluate_temporal_twin_task import calculate
from tools.qualify_temporal_twin_agents import qualify

TIME = "2000-01-01T00:00:00.000000Z"


def stage_document(index):
    nodes, links = topology(index)
    return {"nodes": [{"id": n, "kind": "organ-model", "module": n, "params": {"level": .5, "gain": .6}} for n in sorted(nodes)],
            "edges": [{"from": a, "to": b, "relation": "signal"} for a,b in sorted(links)]}


def value(r, module, key):
    return r[module][key]["value"]


class PhysiologyTests(unittest.TestCase):
    def test_all_user_sources_and_all_models_mapped(self):
        self.assertEqual(len(SOURCES),18)
        self.assertEqual(sum(s[1] for s in SOURCES.values()),809)
        self.assertEqual(set(MECHANISMS),MODELS)
        self.assertEqual({i for _, ids in MECHANISMS.values() for i in ids},set(SOURCES))
        for label, ids in MECHANISMS.values():
            self.assertTrue(label and ids)

    def test_reference_cardiovascular_and_oxygen_units(self):
        r=reference("rest")
        self.assertEqual(value(r,"heart","stroke_volume"),70)
        self.assertEqual(value(r,"heart","cardiac_output"),5.04)
        self.assertEqual(value(r,"circulation","mean_pressure"),89.68)
        self.assertAlmostEqual(value(r,"circulation","arterial_oxygen_content"),18.4822)
        self.assertAlmostEqual(value(r,"circulation","oxygen_delivery"),931.50288)
        self.assertEqual(r["circulation"]["oxygen_delivery"]["unit"],"mL O2/min")
        self.assertEqual(r["heart"]["cardiac_output"]["unit"],"L/min")
        for profile in PROFILES:
            p=profile_inputs(profile);r=reference(profile)
            self.assertAlmostEqual(value(r,"heart","cardiac_output")*10*(value(r,"circulation","arterial_oxygen_content")-value(r,"circulation","venous_oxygen_content")),p["vo2"],places=4)

    def test_ventilation_and_water_conservation(self):
        for profile in PROFILES:
            p=profile_inputs(profile);r=reference(profile)
            self.assertAlmostEqual(value(r,"lung","minute_ventilation")-value(r,"lung","alveolar_ventilation"),p["rr"]*p["dead"]/1000)
            self.assertAlmostEqual(value(r,"kidney","filtration"),value(r,"kidney","water_return")+value(r,"kidney","urine_flow"))
            self.assertAlmostEqual(value(r,"kidney","water_balance"),p["water_in_ml_min"]-value(r,"kidney","urine_flow")-p["sweat_ml_min"]-p["other_water_loss_ml_min"])

    def test_nutrient_and_feedback_mass_conservation(self):
        for profile in PROFILES:
            r=reference(profile)
            load=value(r,"digestive","initial_nutrient")
            self.assertAlmostEqual(load,value(r,"digestive","remaining_in_gut")+value(r,"digestive","absorbed"))
            self.assertAlmostEqual(load,value(r,"digestive","remaining_in_gut")+value(r,"liver","stored_glucose_equivalent")+value(r,"endocrine","illustrative_tissue_transfer")+value(r,"endocrine","reference_pool_remaining"))
            self.assertTrue(0<=value(r,"endocrine","illustrative_regulatory_drive")<=1)
        self.assertGreater(value(reference("absorption"),"endocrine","illustrative_regulatory_drive"),value(reference("rest"),"endocrine","illustrative_regulatory_drive"))

    def test_thermal_mechanical_and_profile_coupling(self):
        rest=reference("rest");active=reference("activity");warm=reference("warm-room")
        self.assertGreater(value(active,"heart","cardiac_output"),value(rest,"heart","cardiac_output"))
        self.assertGreater(value(active,"lung","alveolar_ventilation"),value(rest,"lung","alveolar_ventilation"))
        self.assertGreater(value(active,"circulation","oxygen_delivery"),value(rest,"circulation","oxygen_delivery"))
        self.assertGreater(value(active,"support","reference_section_stress"),value(rest,"support","reference_section_stress"))
        self.assertEqual(value(rest,"muscle","joint_moment"),4)
        self.assertNotEqual(value(warm,"skin","net_heat"),value(rest,"skin","net_heat"))
        self.assertEqual(value(warm,"heart","cardiac_output"),value(rest,"heart","cardiac_output"))

    def test_stage_gate_no_adult_values_before_adulthood(self):
        for i,stage in enumerate(STAGES):
            s=organ_graph(stage_document(i),TIME)
            r=evaluate(s,stage[0]);self.assertFalse(r["validated"]);self.assertFalse(r["patient_specific"])
            self.assertEqual(set(r["nodes"]),set(s["nodes"]))
            if i<len(STAGES)-1:
                self.assertIsNone(r["profile"])
                self.assertTrue(all(not n["quantities"] for n in r["nodes"].values()))
                with self.assertRaises(TwinError):evaluate(s,stage[0],"rest")
            else:
                self.assertEqual(r["scope"],"adult-reference-lab")
            if stage[0] in ("embryo","organs","fetus"):
                self.assertEqual(r["oxygen_path"],"placental")
            if stage[0] in ("birth","infancy","child","teen","adult"):
                self.assertEqual(r["oxygen_path"],"pulmonary")
                self.assertNotIn("placenta",r["nodes"])

    def test_metadata_fails_closed_and_unknown_links_not_biological(self):
        s=organ_graph(stage_document(0),TIME)
        with self.assertRaises(TwinError):evaluate(s,"adult","rest")
        with self.assertRaises(TwinError):evaluate(s,"unknown")
        with self.assertRaises(TwinError):profile_inputs("personal-values")
        adult=organ_graph(stage_document(9),TIME)
        self.assertTrue(any(e["mechanism"]=="abstract-signal" for e in evaluate(adult,"adult")["links"]))

    def test_dense_generic_snapshot_remains_readable(self):
        from nginx_qa.temporal_twin import graph
        ids=["heart-"+str(i)+"x"*50 for i in range(1,129)]
        doc={"nodes":[{"id":i,"kind":"organ-model","module":"heart"} for i in ids],
             "edges":[{"from":a,"to":b,"relation":"signal"} for a in ids for b in ids][:1024]}
        report=evaluate(graph(doc,TIME))
        self.assertEqual(len(report["nodes"]),128)
        self.assertEqual(report["link_scope"],"omitted-large-generic-graph")
        self.assertIsNone(report["profile"])

    def test_measurements_and_absolute_time_never_enter_calculation(self):
        d=stage_document(9);s=organ_graph(d,TIME)
        other=organ_graph(d,"2026-12-29T00:00:00.000000Z")
        other["nodes"]["heart"]["metrics"]={"secret-observation":{"value":999,"unit":"private"}}
        other["nodes"]["heart"]["params"]["level"]=.123
        self.assertEqual(evaluate(s,"adult"),evaluate(other,"adult"))
        self.assertNotIn("secret-observation",canonical(evaluate(other,"adult")))

    def test_worker_challenge_independent_from_result_and_order(self):
        doc=stage_document(9);state=organ_graph(doc,TIME);result=evaluate(state,"adult","activity")
        task={"graph":doc,"development":{"stage":"adult"},"physiology_challenge":challenge(result)}
        doc["nodes"].reverse();doc["edges"].reverse()
        self.assertEqual(calculate(task),result)
        self.assertNotIn("nodes",task["physiology_challenge"])
        bad=copy.deepcopy(task);bad["physiology_challenge"]["report_sha256"]="0"*64
        with self.assertRaisesRegex(TwinError,"PHYSIOLOGY_CHALLENGE_MISMATCH"):calculate(bad)
        bad=copy.deepcopy(task);bad["development"]["stage"]="child"
        with self.assertRaisesRegex(TwinError,"PHYSIOLOGY_STAGE_MISMATCH"):calculate(bad)

    def test_local_projection_integrity_and_scope(self):
        s=organ_graph(stage_document(9),TIME);report=evaluate(s,"adult")
        local=local_report(report,"heart")
        self.assertNotIn("nodes",local);self.assertNotIn("reference_inputs",local)
        check_local(local,"heart","heart")
        changed=copy.deepcopy(local);changed["quantities"]["cardiac_output"]["value"]=99
        with self.assertRaises(TwinError):check_local(changed,"heart","heart")
        with self.assertRaises(TwinError):check_local(local,"lung","lung")

    def test_versioned_development_all_nodes_and_local_inputs(self):
        from nginx_qa.temporal_twin_physiology import EDUCATION_VERSION, VERSION
        from nginx_qa.temporal_twin_organs import model_projection
        for i, spec in enumerate(STAGES):
            stage=spec[0]; doc=stage_document(i); state=organ_graph(doc,TIME)
            old=evaluate(state,stage); new=evaluate(state,stage,version=EDUCATION_VERSION)
            self.assertEqual(challenge(old)["model"],VERSION)
            self.assertEqual(challenge(new)["model"],EDUCATION_VERSION)
            self.assertFalse(new["validated"]); self.assertFalse(new["patient_specific"])
            self.assertEqual(set(new["nodes"]),set(state["nodes"]))
            for node, info in new["nodes"].items():
                self.assertTrue(info["quantities"])
                local=local_report(new,node)
                check_local(local,node,node,organ=state["nodes"][node],inputs=model_projection(state,node)["inputs"])
                changed=copy.deepcopy(local);changed["development_inputs"]["signal"]=2
                with self.assertRaises(TwinError):check_local(changed,node,node)
                if i!=9:self.assertTrue(all(x["unit"]=="1" for x in info["quantities"].values()))
            self.assertEqual(calculate({"graph":doc,"development":{"stage":stage},"physiology_challenge":challenge(new)}),new)
            self.assertEqual(calculate({"graph":doc,"development":{"stage":stage},"physiology_challenge":challenge(old)}),old)
            if "lung" in new["nodes"] and i<5:
                self.assertEqual(value({n:v["quantities"] for n,v in new["nodes"].items()},"lung","air_ventilation_index"),0)
            if "kidney" in new["nodes"]:
                q=new["nodes"]["kidney"]["quantities"]
                self.assertAlmostEqual(q["filtration_index"]["value"],q["reabsorption_index"]["value"]+q["outflow_index"]["value"])
            if "immune" in new["nodes"]:
                q=new["nodes"]["immune"]["quantities"]
                self.assertAlmostEqual(sum(q[k]["value"] for k in ("innate_filter_index","adaptive_filter_index","unfiltered_index")),1)
        adult=evaluate(organ_graph(stage_document(9),TIME),"adult",version=EDUCATION_VERSION)
        self.assertEqual(adult["nodes"]["heart"]["quantities"]["cardiac_output"]["value"],5.04)
        self.assertEqual(set(adult["nodes"]),MODELS-{"placenta"})

    def test_development_corrections_recalculate_without_observations(self):
        from nginx_qa.temporal_twin_physiology import EDUCATION_VERSION
        doc=stage_document(8);state=organ_graph(doc,TIME)
        old=evaluate(state,"teen",version=EDUCATION_VERSION)
        new_doc=copy.deepcopy(doc);next(n for n in new_doc["nodes"] if n["id"]=="heart")["params"]["level"]=.9
        new_state=organ_graph(new_doc,"2026-12-29T00:00:00.000000Z")
        new_state["nodes"]["heart"]["metrics"]={"private-observation":{"value":99,"unit":"private"}}
        new=evaluate(new_state,"teen",version=EDUCATION_VERSION)
        self.assertNotEqual(old["nodes"]["heart"]["quantities"],new["nodes"]["heart"]["quantities"])
        self.assertNotIn("private-observation",canonical(new))
        self.assertNotEqual(challenge(old),challenge(new))
        with self.assertRaises(TwinError):evaluate(new_state,"teen",version="unknown-version")

    def test_live_driver_never_approves_and_checks_proof(self):
        adult_id="a"*64;original="b"*64;scenario="c"*64;result_id="d"*64;request_id="e"*64
        graph=organ_graph(stage_document(9),TIME)
        report=evaluate(graph,"adult","activity")
        proposal="e"*64; artifact={"physiology":report}
        proof={"binding":{"project":"test","sprint":"sprint","intake":"intake","source_commit":"a"*40},"result_key":"result","commit":"b"*40,"bundle":"f"*64,"marker":{"physiology_challenge":challenge(report),"scenario":scenario,"request_sha256":proposal},"reviewers":["one","two"]}
        result={"snapshot":result_id,"artifact":digest(artifact),"proof":digest(proof)}
        calls=[]
        class Fake:
            def call(self,method,path,body=None):
                calls.append((method,path))
                if path.endswith("/actual/head"):return {"id":original}
                if path.endswith("/development/"+adult_id):return {"current":{"id":"adult"}}
                if path.endswith("/snapshots/"+adult_id):return {"mode":"simulation","change":{"scenario":"former"},"time":TIME,"graph":graph}
                if method=="POST":return {"id":scenario,"artifact":proposal}
                if path.endswith("/scenarios"):return [{"id":scenario,"status":"applied","result":result}]
                if path.endswith("/snapshots/"+result_id):return {"parent":adult_id,"mode":"simulation","change":{"scenario":scenario,"artifact":result["artifact"],"proof":result["proof"]},"physiology":{**report,"provenance":"reviewed-artifact"}}
                if path.endswith(result["artifact"]):return artifact
                if path.endswith(result["proof"]):return proof
                raise AssertionError(path)
        qualification=qualify(Fake(),Fake(),"synthetic-person",adult_id,request_id,expected_model=report["model"])
        self.assertTrue(qualification["live_native_gate_passed"])
        self.assertFalse(qualification["provider_identity_verified"])
        self.assertEqual([p for m,p in calls if m=="POST"],["/v1/twins/synthetic-person/game/scenarios"])
        proof["reviewers"]=["one","one"];result["proof"]=digest(proof)
        with self.assertRaises(TwinError):qualify(Fake(),Fake(),"synthetic-person",adult_id,request_id,expected_model=report["model"])
