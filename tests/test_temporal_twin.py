from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit, parse_qs

from fastapi import FastAPI
from fastapi.testclient import TestClient

from nginx_qa.managed_import import parse_strict_json_object
from nginx_qa.scope_api import register_scope_api
from nginx_qa.temporal_twin import TwinStore, TwinError, hash_value, graph
from nginx_qa.temporal_twin_api import register_temporal_twin_api, native_evidence
from nginx_qa.temporal_twin_operator import (
    Reconciler, HttpFailure, desired_resources, snapshot_from_engine, read_artifact,
    resource_path, OWNER, GEN, REVISION, CR, GROUP, KIND, VERSION,
)

PROJECT, TWIN = "1000", "synthetic"
T0, T1, T2, T3 = ("2026-01-0"+str(i)+"T00:00:00Z" for i in range(1,5))
NOW = datetime(2026,1,10,tzinfo=timezone.utc)
IMAGE = "registry.example.invalid/model@sha256:"+"a"*64
ADMIN = "A"*64
SOURCE = "B"*64
MACHINE = "C"*64
ARTIFACT = hashlib.sha256(b"synthetic bytes").hexdigest()


def component(cid,port=8080):
    return {"id":cid,"image":IMAGE,"port":port,"parameters":{"size":1},"artifactRefs":[]}


def state(components=(),edges=(),sig=None,artifacts=()):
    return {"graph":{"components":list(components),"edges":list(edges)},
            "signals":sig or {},"artifactRefs":list(artifacts)}


def create_body():
    return {"requestId":"create","logicalTime":T0,"state":state()}


def consent_body(event="grant",enabled=True,auto=True,allow=True,signals=("level",)):
    return {"requestId":event,"enabled":enabled,"autoSync":auto,"expiresAt":"2026-02-01T00:00:00Z",
            "signals":list(signals),"allowArtifacts":allow}


def observation(event, time=T1, value=1, artifacts=()):
    return {"eventId":event,"measuredAt":time,"signals":{"level":value},"artifactRefs":list(artifacts)}


def receipt(p,s,r,ident):
    return {"sprintId":s,"resultKey":r,"resultCommit":"f"*40,"reviewerIds":["reviewer-a","reviewer-b"]}


class TwinTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name).resolve(strict=True)/"ledger.sqlite3"
        self.now=NOW
        self.store=TwinStore(self.path,lambda:self.now)
        self.first=self.store.create(PROJECT,TWIN,create_body())

    def check_error(self,code,fn,*args):
        with self.assertRaises(TwinError) as caught:fn(*args)
        self.assertEqual(caught.exception.code,code)

    def grant(self,**kwargs):
        return self.store.consent(PROJECT,TWIN,"sensor",consent_body(**kwargs))

    def observe(self,*args):
        return self.store.observe(PROJECT,TWIN,"sensor",observation(*args))

    def plan(self, mode="advance", time=T2, target=None, base=None, obs=()):
        return self.store.propose(PROJECT,TWIN,{"baseSnapshot":base or self.store.head(PROJECT,TWIN)["id"],
              "logicalTime":time,"state":target or state([component("heart")]),"mode":mode,"observationRefs":list(obs)})

    def apply(self,proposal,ident="apply",verify=receipt):
        return self.store.apply(PROJECT,TWIN,proposal["id"],{"requestId":ident,"sprintId":"msv1-sprint","resultKey":"result-1"},verify)

    def test_published_snapshot_schema(self):
        import jsonschema
        path=Path(__file__).resolve().parents[1]/"schemas"/"temporal-twin-v1.schema.json"
        schema=json.loads(path.read_text(encoding="utf-8"))
        jsonschema.Draft202012Validator.check_schema(schema)
        jsonschema.Draft202012Validator(schema,format_checker=jsonschema.FormatChecker()).validate(self.first)

    def test_noncanonical_storage_path_is_rejected(self):
        aliased=self.path.parent/".."/self.path.parent.name/"other.sqlite3"
        self.check_error("TWIN_STORAGE_UNSAFE",TwinStore,aliased)
        self.assertFalse((self.path.parent/"other.sqlite3").exists())

    def test_creation_replay_and_restart(self):
        self.assertEqual(self.first,self.store.create(PROJECT,TWIN,create_body()))
        restarted=TwinStore(self.path,lambda:self.now)
        self.assertEqual(restarted.head(PROJECT,TWIN),self.first)
        self.assertEqual(len(restarted.timeline(PROJECT,TWIN)["snapshots"]),1)
        self.assertEqual(self.first["id"],hash_value({k:v for k,v in self.first.items() if k!="id"}))

    def test_conflicting_create(self):
        changed=create_body();changed["logicalTime"]=T1
        self.check_error("TWIN_IDEMPOTENCY_CONFLICT",self.store.create,PROJECT,TWIN,changed)

    def test_source_denied_and_then_auto_synchronized(self):
        self.check_error("TWIN_CONSENT_REQUIRED",self.observe,"one")
        self.grant()
        r=self.observe("one",T1,2)
        head=self.store.head(PROJECT,TWIN)
        self.assertEqual(r["disposition"],"synchronized")
        self.assertEqual(head["state"]["signals"],{"level":2})
        self.assertEqual(head["parent"],self.first["id"])
        self.assertEqual(head["revision"],2)
        self.assertEqual(head["kind"],"observed-update")
        self.assertEqual(self.store.snapshot(PROJECT,TWIN,self.first["id"]),self.first)
        self.assertEqual(r,self.observe("one",T1,2))
        self.check_error("TWIN_IDEMPOTENCY_CONFLICT",self.observe,"one",T1,3)

    def test_consent_revocation_and_expiry(self):
        self.grant()
        self.observe("one")
        self.store.consent(PROJECT,TWIN,"sensor",consent_body("revoke",False,False))
        self.check_error("TWIN_CONSENT_REQUIRED",self.observe,"two")
        self.check_error("TWIN_CONSENT_REQUIRED",self.observe,"one")
        self.grant(event="again")
        self.now=datetime(2026,3,1,tzinfo=timezone.utc)
        self.check_error("TWIN_CONSENT_REQUIRED",self.observe,"two")
        self.assertEqual(len(self.store.observations(PROJECT,TWIN)["observations"]),1)

    def test_manual_observation_and_late_conflict_no_rewind(self):
        self.grant(auto=False)
        self.assertEqual(self.observe("manual",T1,2)["disposition"],"recorded_pending")
        self.assertEqual(self.store.head(PROJECT,TWIN),self.first)
        self.grant(event="auto")
        r=self.observe("later",T2,4)
        self.assertEqual(self.observe("late",T0,9)["disposition"],"recorded_late")
        self.assertEqual(self.observe("conflict",T2,5)["disposition"],"recorded_conflict")
        self.assertEqual(self.store.head(PROJECT,TWIN)["id"],r["head"])

    def test_unconsented_signals_artifacts_and_future_rejected(self):
        self.grant(allow=False,signals=())
        self.check_error("TWIN_SIGNAL_NOT_CONSENTED",self.observe,"one")
        self.grant(event="signal",allow=False)
        self.check_error("TWIN_SIGNAL_NOT_CONSENTED",self.observe,"two",T1,1,[ARTIFACT])
        self.check_error("TWIN_FUTURE_OBSERVATION",self.observe,"future","2027-01-01T00:00:00Z")
        self.assertEqual(self.store.head(PROJECT,TWIN),self.first)

    def test_concurrent_exact_replay_and_distinct_events(self):
        self.grant()
        with ThreadPoolExecutor(max_workers=8) as pool:
            results=list(pool.map(lambda _:self.observe("same",T1,1),range(16)))
        self.assertEqual(len({r["head"] for r in results}),1)
        self.assertEqual(self.store.head(PROJECT,TWIN)["revision"],2)
        self.assertEqual(len(self.store.observations(PROJECT,TWIN)["observations"]),1)

    def test_transaction_rolls_back_observation_on_fault(self):
        self.grant()
        with patch.object(self.store,"_advance",side_effect=RuntimeError("injected")):
            with self.assertRaises(RuntimeError):self.observe("fault")
        self.assertEqual(self.store.head(PROJECT,TWIN),self.first)
        self.assertEqual(self.store.observations(PROJECT,TWIN)["observations"],[])
        self.assertEqual(self.observe("fault")["disposition"],"synchronized")

    def test_dynamic_graph_and_native_gated_apply(self):
        target=state([component("organ-a"),component("organ-b")],
            [{"from":"organ-a","to":"organ-b","channel":"data"},{"from":"organ-b","to":"organ-a","channel":"feedback"}],artifacts=[ARTIFACT])
        proposal=self.plan(target=target)
        self.assertEqual(self.store.proposal(PROJECT,TWIN,proposal["id"]),proposal)
        self.assertEqual(self.store.head(PROJECT,TWIN),self.first)
        self.check_error("TWIN_MANAGED_RUNTIME_UNAVAILABLE",self.apply,proposal,"bad",lambda *a:native_evidence(None,*a))
        head=self.apply(proposal)
        self.assertEqual(head["state"],target)
        self.assertEqual(head["kind"],"reviewed-model")
        self.assertEqual(head["parent"],self.first["id"])
        self.assertEqual(self.apply(proposal),head)
        self.check_error("TWIN_PROPOSAL_ALREADY_APPLIED",self.apply,proposal,"new")
        self.assertEqual(len(self.store.timeline(PROJECT,TWIN)["snapshots"]),2)

    def test_concurrent_stale_proposal_is_fenced(self):
        a=self.plan(target=state([component("first")]))
        b=self.plan(target=state([component("second")]))
        self.apply(a)
        self.check_error("TWIN_HEAD_MOVED",self.apply,b,"stale")
        self.assertEqual(self.store.head(PROJECT,TWIN)["state"]["graph"]["components"][0]["id"],"first")

    def test_consent_rechecked_after_native_verification(self):
        self.grant(auto=False);self.observe("one")
        p=self.plan(obs=[{"source":"sensor","eventId":"one"}])
        def revoke(*args):
            self.store.consent(PROJECT,TWIN,"sensor",consent_body("revoke",False,False))
            return receipt(*args)
        self.check_error("TWIN_CONSENT_REQUIRED",self.apply,p,"verify",revoke)
        self.assertEqual(self.store.head(PROJECT,TWIN),self.first)

    def test_reconstruction_detached_and_restore_requires_review(self):
        reconstructed=self.apply(self.plan(mode="reconstruct",time=T0))
        self.assertIsNone(reconstructed["revision"])
        self.assertEqual(self.store.head(PROJECT,TWIN),self.first)
        self.apply(self.plan(target=state([component("organ")])), "advance")
        current=self.store.head(PROJECT,TWIN)
        restore=self.store.plan_restore(PROJECT,TWIN,{"baseSnapshot":current["id"],"restoreFrom":self.first["id"],"logicalTime":T3})
        restored=self.apply(restore,"restore")
        self.assertEqual(restored["state"],self.first["state"])
        self.assertEqual(restored["parent"],current["id"])
        self.assertEqual(restored["evidence"]["restoreFrom"], self.first["id"])

    def test_forecast_blind_to_future_history_and_never_head(self):
        self.grant()
        self.observe("one",T1,2); self.observe("two",T2,4)
        base=self.store.head(PROJECT,TWIN)
        # A third observation is recorded at the same wall-clock time, after base.
        self.observe("late",T1,99)
        request={"requestId":"forecast","baseSnapshot":base["id"],"targetTime":T3,"signals":["level"]}
        f=self.store.forecast(PROJECT,TWIN,request)
        self.assertEqual(f["state"]["signals"]["level"],6)
        self.assertEqual(f["kind"],"forecast")
        self.assertEqual(f["evidence"]["uncertainty"],"unquantified")
        self.assertEqual(self.store.head(PROJECT,TWIN),base)
        self.assertEqual(self.store.forecast(PROJECT,TWIN,request),f)
        self.check_error("TWIN_FORECAST_NOT_AUTHORITY",self.plan,"advance",T3,None,f["id"])
        self.check_error("TWIN_RESTORE_INVALID",self.store.plan_restore,PROJECT,TWIN,
            {"baseSnapshot":base["id"],"restoreFrom":f["id"],"logicalTime":T3})

    def test_forecast_requires_data_and_horizon(self):
        request={"requestId":"forecast","baseSnapshot":self.first["id"],"targetTime":T3,"signals":["level"]}
        self.check_error("TWIN_FORECAST_INSUFFICIENT_DATA",self.store.forecast,PROJECT,TWIN,request)
        request["targetTime"]="2028-01-01T00:00:00Z"
        self.check_error("TWIN_FORECAST_HORIZON",self.store.forecast,PROJECT,TWIN,request)

    def test_immutability_and_cross_scope(self):
        other=self.store.create("2000",TWIN,create_body())
        self.assertNotEqual(other["id"],self.first["id"])
        self.check_error("TWIN_SNAPSHOT_NOT_FOUND",self.store.snapshot,"2000",TWIN,self.first["id"])
        with closing(sqlite3.connect(self.path)) as conn, conn:
            with self.assertRaises(sqlite3.IntegrityError):conn.execute("UPDATE snapshots SET body='{}'")
            with self.assertRaises(sqlite3.IntegrityError):conn.execute("DELETE FROM audit")

    def test_graph_invalid_dangling_edge_and_mutable_image(self):
        target=state([component("one")],[{"from":"one","to":"missing","channel":"data"}])
        self.check_error("TWIN_INVALID",self.plan,"advance",T2,target)
        target=state([component("one")]);target["graph"]["components"][0]["image"]="model:latest"
        self.check_error("TWIN_INVALID",self.plan,"advance",T2,target)

    def test_bounded_parameters_and_numeric_invalid(self):
        for value in (float("nan"),float("inf"),"personal data",10**1000):
            with self.subTest(value=str(value)[:12]):
                self.check_error("TWIN_INVALID",self.plan,"advance",T2,state(sig={"value":value}))

    def test_artifact_inheritance(self):
        self.grant();self.observe("one",T1,1,[ARTIFACT])
        self.observe("two",T2,2)
        self.assertEqual(self.store.head(PROJECT,TWIN)["state"]["artifactRefs"],[ARTIFACT])

    def test_bind_and_auto_apply_after_native_completion(self):
        p=self.plan()
        binding=self.store.bind(PROJECT,TWIN,p["id"],{"requestId":"bind","sprintId":"sprint"},lambda *a:None)
        self.assertEqual(self.store.pending_bindings(PROJECT,TWIN),[binding])
        self.assertEqual(self.store.reconcile_approved(PROJECT,TWIN,lambda *a:None,receipt)["bindings"][0]["status"],"waiting")
        self.assertEqual(self.store.head(PROJECT,TWIN),self.first)
        result=self.store.reconcile_approved(PROJECT,TWIN,lambda *a:"result",receipt)
        self.assertEqual(result["bindings"][0]["status"],"applied")
        self.assertEqual(self.store.head(PROJECT,TWIN)["revision"],2)
        self.assertEqual(self.store.reconcile_approved(PROJECT,TWIN,lambda *a:"result",receipt),{"bindings":[]})

    def test_information_request_scoped_and_fulfilled_exactly_once(self):
        self.grant()
        self.store.request_information(PROJECT,TWIN,"sensor",{"requestId":"need","signals":["level"],
            "expiresAt":"2026-01-20T00:00:00Z"})
        pending=self.store.source_requests(PROJECT,TWIN,"sensor")["requests"]
        self.assertEqual(pending[0]["requestId"],"need")
        body=observation("answer");body["informationRequestId"]="need"
        result=self.store.observe(PROJECT,TWIN,"sensor",body)
        self.assertEqual(self.store.observe(PROJECT,TWIN,"sensor",body),result)
        self.assertEqual(self.store.source_requests(PROJECT,TWIN,"sensor")["requests"],[])
        body["eventId"]="second"
        self.check_error("TWIN_INFORMATION_REQUEST_ALREADY_FULFILLED",self.store.observe,PROJECT,TWIN,"sensor",body)

    def test_previous_artifact_reference_in_structural_transition(self):
        self.grant()
        self.observe("one",T1,1,[ARTIFACT])
        p=self.plan(target=state([component("new")]))
        snap=self.apply(p)
        self.assertEqual(snap["state"]["artifactRefs"],[])
        self.assertEqual(snap["previousArtifacts"]["global"],[ARTIFACT])

    def test_history_pagination_and_permissions(self):
        self.grant();self.observe("one");self.observe("two",T2,2)
        p=self.store.timeline(PROJECT,TWIN,limit=1);self.assertEqual(len(p["snapshots"]),1)
        q=self.store.timeline(PROJECT,TWIN,after=p["snapshots"][0]["cursor"])
        self.assertEqual(len(q["snapshots"]),2)
        if os.name=="posix":
            self.assertEqual(self.path.stat().st_mode&0o077,0)
            os.chmod(self.path,0o644)
            self.check_error("TWIN_STORAGE_NOT_PRIVATE",TwinStore,self.path)


def native_state(ident):
    return {"identity":{"project_id":PROJECT},"sprint_id":"sprint","status":"completed",
        "result_receipts":[{"result_key":"result","outcome":"DONE","redaction_applied":False,
            "result_summary_redacted":"TEMPORAL_TWIN_PROPOSAL_SHA256="+ident,"assignment_id":"author-task","result_commit":"f"*40}],
        "assignments":[{"assignment_id":"author-task","status":"completed","result_commit":"f"*40,"outcome":"DONE","agent_id":"author"}],
        "transition_journal":[{"result_key":"result","state":"TRANSITION_COMMITTED","disposition":"accepted"}],
        "reviews":[{"reviewer_index":i,"reviewer_id":"reviewer-"+str(i),"result_key":"result","decision":"APPROVE",
                    "result_commit":"f"*40,"source_assignment_id":"author-task"} for i in (1,2)]}


class NativeBridgeTests(unittest.TestCase):
    def test_exact_native_receipt_and_negative_cases(self):
        ident="e"*64
        good=native_state(ident)
        def verify(s):return native_evidence(SimpleNamespace(store=SimpleNamespace(runtime_state=lambda *args:s)),
                                            PROJECT,"sprint","result",ident)
        self.assertEqual(verify(good)["reviewerIds"],["reviewer-1","reviewer-2"])
        for change in (
            lambda s:s.update(status="active"),lambda s:s["identity"].update(project_id="2000"),
            lambda s:s["result_receipts"][0].update(result_summary_redacted="unbound"),
            lambda s:s["result_receipts"][0].update(redaction_applied=True),
            lambda s:s["reviews"].pop(),lambda s:s["reviews"][1].update(reviewer_id="reviewer-1"),
            lambda s:s["reviews"][0].update(decision="REJECT"),
            lambda s:s["reviews"][0].update(reviewer_id="author"),
            lambda s:s["transition_journal"][0].update(disposition="rejected"),
        ):
            bad=deepcopy(good);change(bad)
            with self.assertRaises(TwinError):verify(bad)


class APITests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name).resolve(strict=True)/"twin.sqlite3"
        env=patch.dict(os.environ,{"NGINX_QA_SCOPE_CONTROL_ADMIN_TOKEN":ADMIN,"NGINX_QA_TWIN_DATABASE":str(self.path),
          "NGINX_QA_TWIN_SOURCE_REGISTRY":json.dumps({PROJECT+"/"+TWIN+"/sensor":hashlib.sha256(SOURCE.encode()).hexdigest()}),
          "NGINX_QA_TWIN_OPERATOR_REGISTRY":json.dumps({PROJECT+"/"+TWIN:hashlib.sha256(MACHINE.encode()).hexdigest()})})
        env.start();self.addCleanup(env.stop)
        self.native=None
        host=SimpleNamespace(app=FastAPI(),parse_strict_json_object=parse_strict_json_object,git_config_file_lock=nullcontext,
            read_git_config_file=lambda:{},project_for_group_api=lambda cfg,p:(None,None,{"project_phone":p},None),
            managed_continuity_runtime_for_requests=lambda:self.native)
        register_scope_api(host);register_temporal_twin_api(host)
        self.client=TestClient(host.app)
        self.base=f"/api/v1/temporal-twins/{PROJECT}/{TWIN}"
        self.admin={"X-Nginx-QA-Scope-Control-Token":ADMIN}
        self.source={"Authorization":"Bearer "+SOURCE};self.machine={"Authorization":"Bearer "+MACHINE}

    def create(self):
        r=self.client.post(self.base,json=create_body(),headers=self.admin)
        self.assertEqual(r.status_code,200,r.text);return r.json()

    def test_opt_in_no_storage_or_state_when_disabled(self):
        with patch.dict(os.environ,{"NGINX_QA_TWIN_DATABASE":""}):
            self.assertEqual(self.client.post(self.base,json=create_body(),headers=self.admin).status_code,503)
        self.assertFalse(self.path.exists())

    def test_scoped_auth_and_observe_plus_desired(self):
        self.assertEqual(self.client.post(self.base,json=create_body()).status_code,401)
        self.assertEqual(self.client.post(self.base,json=create_body(),headers=self.source).status_code,401)
        head=self.create()
        self.assertEqual(self.client.get(self.base+"/desired",headers=self.machine).json(),head)
        self.assertEqual(self.client.get(self.base+"/desired",headers=self.source).status_code,401)
        self.assertEqual(self.client.get(self.base,headers=self.machine).status_code,401)
        self.assertEqual(self.client.get(self.base.replace(TWIN,"other")+"/desired",headers=self.machine).status_code,401)
        body=consent_body();body["expiresAt"]="2099-01-01T00:00:00Z"
        self.assertEqual(self.client.put(self.base+"/sources/sensor/consent",json=body,headers=self.admin).status_code,200)
        self.assertEqual(self.client.post(self.base+"/sources/sensor/observations",json=observation("one"),headers=self.machine).status_code,401)
        result=self.client.post(self.base+"/sources/sensor/observations",json=observation("one"),headers=self.source)
        self.assertEqual(result.status_code,200,result.text)
        self.assertEqual(result.json()["disposition"],"synchronized")
        self.assertEqual(self.client.get(self.base+"/desired",headers=self.machine).json()["revision"],2)

    def test_strict_json_oversize_cross_origin_and_secret_rejection(self):
        self.assertEqual(self.client.post(self.base,content=b'{"a":1,"a":2}',headers=self.admin).status_code,400)
        self.assertEqual(self.client.post(self.base,content=b"x"*140000,headers=self.admin).status_code,413)
        self.assertEqual(self.client.post(self.base,json=create_body(),headers={**self.admin,"Origin":"https://foreign.invalid"}).status_code,403)
        b=create_body();b["requestId"]=SOURCE
        self.assertEqual(self.client.post(self.base,json=b,headers=self.admin).status_code,400)
        self.assertFalse(self.path.exists())

    def test_machine_only_reconciles_prebound_native_approval(self):
        head=self.create()
        req={"baseSnapshot":head["id"],"logicalTime":T1,"mode":"advance","state":state([component("organ")]),"observationRefs":[]}
        proposal=self.client.post(self.base+"/proposals",json=req,headers=self.admin).json()
        good=native_state(proposal["id"]);good["status"]="active"
        self.native=SimpleNamespace(store=SimpleNamespace(runtime_state=lambda *_:good))
        path=self.base+"/proposals/"+proposal["id"]+"/bindings"
        body={"requestId":"bind","sprintId":"sprint"}
        self.assertEqual(self.client.post(path,json=body,headers=self.machine).status_code,401)
        self.assertEqual(self.client.post(path,json=body,headers=self.admin).status_code,200)
        self.assertEqual(self.client.post(self.base+"/reconcile-approved",headers=self.machine).json()["bindings"][0]["status"],"waiting")
        good["status"]="completed"
        r=self.client.post(self.base+"/reconcile-approved",headers=self.machine)
        self.assertEqual(r.status_code,200,r.text)
        self.assertEqual(r.json()["bindings"][0]["status"],"applied")
        self.assertEqual(self.client.get(self.base+"/desired",headers=self.machine).json()["revision"],2)

    def test_native_flow_http_marker_scope_and_restore(self):
        head=self.create()
        req={"baseSnapshot":head["id"],"logicalTime":T1,"mode":"advance","state":state([component("organ")]),"observationRefs":[]}
        proposal=self.client.post(self.base+"/proposals",json=req,headers=self.admin).json()
        apply=self.base+"/proposals/"+proposal["id"]+"/apply"
        body={"requestId":"apply","sprintId":"sprint","resultKey":"result"}
        self.assertEqual(self.client.post(apply,json=body,headers=self.admin).status_code,503)
        self.native=SimpleNamespace(store=SimpleNamespace(runtime_state=lambda *_:native_state(proposal["id"])))
        result=self.client.post(apply,json=body,headers=self.admin)
        self.assertEqual(result.status_code,200,result.text)
        self.assertEqual(result.json()["revision"],2)
        self.assertEqual(self.client.post(apply,json=body,headers=self.admin).json(),result.json())
        restore=self.client.post(self.base+"/restore-plans",json={"baseSnapshot":result.json()["id"],"restoreFrom":head["id"],"logicalTime":T2},headers=self.admin)
        self.assertEqual(restore.status_code,200,restore.text)


def cr():
    return {"apiVersion":GROUP+"/"+VERSION,"kind":KIND,
            "metadata":{"name":"test","namespace":"twins","uid":"1234-abcd","generation":1,"resourceVersion":"1"},
            "spec":{"projectId":PROJECT,"twinId":TWIN,"paused":False}}


def synthetic_snapshot(revision=1,components=(),edges=(),artifacts=()):
    body={"schemaVersion":1,"project":PROJECT,"twin":TWIN,"parent":None if revision==1 else "f"*64,
          "revision":revision,"logicalTime":T1,"kind":"reviewed-model","recordedAt":T1,
          "observationCursor":0,"state":state(components,edges,artifacts=artifacts),"evidence":{}}
    return {"id":hash_value(body),**body}


class FakeKube:
    def __init__(self):
        self.objects={};self.calls=[];self.status=None;self.counter=1
    def request(self,method,path,body=None):
        self.calls.append((method,path,deepcopy(body)))
        parsed=urlsplit(path); p=parsed.path
        if method=="GET" and parsed.query:
            q=parse_qs(parsed.query)
            if p.endswith("temporaltwins"):return {"items":[cr()],"metadata":{}}
            return {"items":[deepcopy(v) for k,v in self.objects.items() if k.rsplit("/",1)[0]==p and
                             (not q.get("labelSelector") or v["metadata"]["labels"].get(OWNER)==q["labelSelector"][0].split("=")[1])],
                    "metadata":{}}
        if method=="GET":
            if p not in self.objects:raise HttpFailure(404)
            return deepcopy(self.objects[p])
        if method=="PATCH":
            self.status=deepcopy(body["status"]);return {}
        if method in ("POST","PUT"):
            v=deepcopy(body);self.counter+=1
            key=p+"/"+v["metadata"]["name"] if method=="POST" else p
            if method=="POST" and key in self.objects:raise HttpFailure(409)
            v["metadata"].update(uid="uid-"+str(self.counter),resourceVersion=str(self.counter),generation=self.counter)
            if v["kind"]=="Deployment":
                v["status"]={"observedGeneration":self.counter,"updatedReplicas":1,"replicas":1,"readyReplicas":1}
            self.objects[key]=v;return deepcopy(v)
        if method=="DELETE":
            v=self.objects[p]
            assert body["preconditions"]=={k:v["metadata"][k] for k in ("uid","resourceVersion")}
            del self.objects[p];return {}
        raise AssertionError(method)


class OperatorTests(unittest.TestCase):
    def setUp(self):
        self.kube=FakeKube();self.snapshot=synthetic_snapshot(components=[component("heart"),component("lung")],
            edges=[{"from":"heart","to":"lung","channel":"blood"}])
        self.engine=SimpleNamespace(request=lambda *args:deepcopy(self.snapshot))
        self.runner=Reconciler(self.kube,self.engine,"twins",[IMAGE])

    def test_render_reconcile_idempotent_prune_and_revision_links(self):
        status=self.runner.reconcile(cr())
        self.assertEqual(status["phase"],"Ready")
        kinds=[obj["kind"] for obj in self.kube.objects.values()]
        self.assertEqual(kinds.count("Deployment"),2);self.assertEqual(kinds.count("NetworkPolicy"),3)
        self.assertEqual(kinds.count("Service"),2)
        for item in self.kube.objects.values():
            if item["kind"]=="Deployment":
                pod=item["spec"]["template"]["spec"];self.assertFalse(pod["automountServiceAccountToken"])
                self.assertTrue(pod["containers"][0]["securityContext"]["readOnlyRootFilesystem"])
                self.assertEqual(json.loads(pod["containers"][0]["env"][0]["value"])["snapshotId"],self.snapshot["id"])
        self.kube.calls.clear(); self.runner.reconcile(cr())
        self.assertFalse([c for c in self.kube.calls if c[0] in ("POST","PUT","DELETE")])
        old=self.snapshot
        self.snapshot=synthetic_snapshot(2,[component("lung")])
        updated=cr();updated["status"]=status
        self.runner.reconcile(updated)
        self.assertEqual(sum(v["kind"]=="Deployment" for v in self.kube.objects.values()),1)
        self.assertTrue(any(c[0]=="DELETE" for c in self.kube.calls))
        self.snapshot=old
        with self.assertRaises(TwinError):self.runner.reconcile(cr())

    def test_foreign_resource_preflight_and_no_mutation(self):
        target=desired_resources(cr(),self.snapshot,[IMAGE])[-1]
        key=resource_path(target["kind"],"twins")+"/"+target["metadata"]["name"]
        self.kube.objects[key]=deepcopy(target);self.kube.objects[key]["metadata"]["ownerReferences"]=[]
        with self.assertRaisesRegex(TwinError,"TWIN_FOREIGN_RESOURCE"):self.runner.reconcile(cr())
        self.assertFalse(any(c[0] in ("POST","PUT","DELETE") for c in self.kube.calls))

    def test_no_forecast_or_tampered_snapshot_or_unpinned_image(self):
        bad=deepcopy(self.snapshot);bad["state"]["signals"]["fake"]=1
        with self.assertRaises(TwinError):snapshot_from_engine(bad,cr())
        f={k:v for k,v in self.snapshot.items() if k!="id"};f["kind"]="forecast";f["revision"]=None
        with self.assertRaises(TwinError):snapshot_from_engine({"id":hash_value(f),**f},cr())
        with self.assertRaisesRegex(TwinError,"TWIN_IMAGE_NOT_ALLOWED"):desired_resources(cr(),self.snapshot,[])

    def test_paused_does_not_fetch_or_change_workloads(self):
        c=cr();c["spec"]["paused"]=True
        with patch.object(self.engine,"request",side_effect=AssertionError("unexpected")):
            self.assertEqual(self.runner.reconcile(c)["phase"],"Paused")
        self.assertEqual(self.kube.objects,{})

    def test_artifact_volume_and_sdk_integrity(self):
        self.snapshot=synthetic_snapshot(components=[component("heart")],artifacts=[ARTIFACT])
        with self.assertRaisesRegex(TwinError,"TWIN_ARTIFACT_VOLUME_REQUIRED"):self.runner.reconcile(cr())
        resources=desired_resources(cr(),self.snapshot,[IMAGE],"twin-volume")
        deploy=next(r for r in resources if r["kind"]=="Deployment")
        self.assertTrue(deploy["spec"]["template"]["spec"]["volumes"][0]["persistentVolumeClaim"]["readOnly"])
        if os.name=="posix":
            with tempfile.TemporaryDirectory() as folder:
                p=Path(folder)/ARTIFACT;p.write_bytes(b"synthetic bytes")
                self.assertEqual(read_artifact(Path(folder),ARTIFACT),b"synthetic bytes")
                p.write_bytes(b"wrong")
                with self.assertRaises(TwinError):read_artifact(Path(folder),ARTIFACT)

    def test_not_ready_does_not_report_ready(self):
        self.runner.reconcile(cr())
        for item in self.kube.objects.values():
            if item["kind"]=="Deployment":item["status"]["readyReplicas"]=0
        self.assertEqual(self.runner.reconcile(cr())["phase"],"Progressing")

    def test_status_only_on_engine_failure(self):
        with patch.object(self.engine,"request",side_effect=HttpFailure(503)):
            self.runner.run_once()
        self.assertEqual(self.kube.status["phase"],"Blocked")
        self.assertEqual(self.kube.objects,{})

    def test_duplicate_crs_block_without_workloads(self):
        first=cr();other=cr();other["metadata"].update(name="other",uid="1234-bbbb")
        orig=self.kube.request
        def list_twins(method,path,body=None):
            if method=="GET" and "temporaltwins?" in path:return {"items":[first,other]}
            return orig(method,path,body)
        self.kube.request=list_twins
        self.runner.run_once()
        self.assertEqual(self.kube.status["reason"],"TWIN_DUPLICATE_CONTROLLER")
        self.assertEqual(self.kube.objects,{})

    def test_repair_security_drift(self):
        self.runner.reconcile(cr())
        item=next(v for v in self.kube.objects.values() if v["kind"]=="Deployment")
        item["spec"]["template"]["spec"]["containers"][0]["envFrom"]=[{"secretRef":{"name":"forbidden"}}]
        self.runner.reconcile(cr())
        self.assertFalse(any(v["spec"]["template"]["spec"]["containers"][0].get("envFrom") for v in self.kube.objects.values() if v["kind"]=="Deployment"))


if __name__=="__main__":
    unittest.main()
