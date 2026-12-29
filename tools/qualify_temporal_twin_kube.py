"""Opt-in qualification against an isolated kind API server, never a live cluster.

This checks real admission, RBAC, ownership, resource reconciliation/pruning and
status. It deliberately uses non-pullable synthetic model images: it does not
qualify workload science, CNI enforcement, CSI or the production TLS client.
"""
from __future__ import annotations

import json
import pathlib
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, build_opener, ProxyHandler
import os
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import yaml
from nginx_qa.temporal_twin import TwinStore
from nginx_qa.temporal_twin_operator import CR, GROUP, HttpFailure, OWNER, Reconciler, resource_path

CONTEXT="kind-temporal-twin-p0"
NS="temporal-twin-qualification"
IMAGE="registry.example.invalid/synthetic@sha256:"+"a"*64
ROOT=pathlib.Path(__file__).resolve().parents[1]
DEPLOY=ROOT/"deploy"/"temporal-twin"


def kubectl(*args, data=None, check=True):
    return subprocess.run(["kubectl","--context",CONTEXT,*args],input=data,text=True,
                          capture_output=True,check=check,timeout=60)


class ProxyClient:
    """Loopback-only test adapter to a trusted ephemeral kubectl proxy."""
    def __init__(self, url):
        assert urlsplit(url).hostname=="127.0.0.1"
        self.url=url;self.opener=build_opener(ProxyHandler({}))

    def request(self,method,path,body=None):
        assert path.startswith("/") and not path.startswith("//")
        raw=json.dumps(body).encode() if body is not None else None
        headers={"Content-Type":"application/merge-patch+json" if method=="PATCH" else "application/json"}
        try:
            with self.opener.open(Request(self.url+path,method=method,data=raw,headers=headers),timeout=15) as r:
                return json.load(r)
        except HTTPError as exc:
            status=exc.code;exc.close()
            raise HttpFailure(status) from None


def component(name):
    return {"id":name,"image":IMAGE,"port":8080,"parameters":{"synthetic":1},"artifactRefs":[]}


def model(components,edges):
    return {"graph":{"components":components,"edges":edges},"signals":{},"artifactRefs":[]}


def main():
    if os.environ.get("TEMPORAL_TWIN_KIND_QUALIFICATION")!="1":
        raise SystemExit("Refusing to run: explicit ephemeral kind qualification flag required.")
    ctx=subprocess.check_output(["kubectl","config","current-context"],text=True,timeout=15).strip()
    if ctx!=CONTEXT:
        raise SystemExit("Refusing to run outside the dedicated kind context.")
    config=json.loads(kubectl("config","view","--minify","-o","json").stdout)
    assert config["current-context"]==CONTEXT
    assert urlsplit(config["clusters"][0]["cluster"]["server"]).hostname in ("127.0.0.1","localhost")
    kubectl("apply","-f",str(DEPLOY/"crd.yaml"))
    kubectl("wait","--for=condition=Established","crd/temporaltwins."+GROUP,"--timeout=60s")
    kubectl("create","namespace",NS)
    proxy=None
    try:
        kubectl("label","namespace",NS,"pod-security.kubernetes.io/enforce=restricted")
        kubectl("apply","--dry-run=server","-n",NS,"-f",str(DEPLOY/"operator.yaml"))
        objects=[d for d in yaml.safe_load_all((DEPLOY/"operator.yaml").read_text()) if d["kind"]!="Deployment"]
        kubectl("apply","-n",NS,"-f","-",data=yaml.safe_dump_all(objects))
        principal="system:serviceaccount:"+NS+":temporal-twin-operator"
        assert kubectl("auth","can-i","create","deployments","-n",NS,"--as",principal).stdout.strip()=="yes"
        assert kubectl("auth","can-i","get","secrets","-n",NS,"--as",principal,check=False).stdout.strip()=="no"
        assert kubectl("auth","can-i","create","deployments","-n","default","--as",principal,check=False).stdout.strip()=="no"
        cr={"apiVersion":GROUP+"/v1alpha1","kind":"TemporalTwin","metadata":{"name":"synthetic","namespace":NS},
            "spec":{"projectId":"1000","twinId":"synthetic"}}
        kubectl("apply","-f","-",data=json.dumps(cr))
        # The real operator uses TLS + service-account token, not this test proxy.
        proxy=subprocess.Popen(["kubectl","--context",CONTEXT,"proxy","--address=127.0.0.1","--port=0"],
                               stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
        line=proxy.stdout.readline().strip()
        if not line.startswith("Starting to serve on 127.0.0.1:"):
            raise RuntimeError("Ephemeral qualification proxy failed")
        kube=ProxyClient("http://"+line.rsplit(" ",1)[-1])
        cr_path=CR.format(namespace=NS)+"/synthetic"
        with tempfile.TemporaryDirectory() as folder:
            store=TwinStore(pathlib.Path(folder).resolve()/"ledger")
            current=store.create("1000","synthetic",{"requestId":"create","logicalTime":"2026-01-01T00:00:00Z",
                "state":model([component("one"),component("two")],[{"from":"one","to":"two","channel":"data"}])})
            class Engine:
                def request(self,method,path):
                    return current if method=="GET" else {"bindings":[]}
            runner=Reconciler(kube,Engine(),NS,[IMAGE])
            obj=kube.request("GET",cr_path)
            status=runner.reconcile(obj)
            assert status["phase"]=="Progressing" and status["snapshotId"]==current["id"]
            def resources(kind):
                from urllib.parse import urlencode
                return kube.request("GET",resource_path(kind,NS)+"?"+urlencode({"labelSelector":OWNER+"="+obj["metadata"]["uid"]}))["items"]
            assert len(resources("Deployment"))==2 and len(resources("Service"))==2 and len(resources("NetworkPolicy"))==3
            assert kube.request("GET",cr_path)["status"]["revision"]==1
            # Reconcile actual defaulted API resources without duplication.
            runner.reconcile(kube.request("GET",cr_path))
            assert len(resources("Deployment"))==2
            proposal=store.propose("1000","synthetic",{"baseSnapshot":current["id"],"logicalTime":"2026-01-02T00:00:00Z",
                "mode":"advance","state":model([component("two")],[]),"observationRefs":[]})
            current=store.apply("1000","synthetic",proposal["id"],{"requestId":"apply","sprintId":"synthetic","resultKey":"synthetic"},
                lambda *_:{"syntheticFixture":True})
            runner.reconcile(kube.request("GET",cr_path))
            for _ in range(30):
                if len(resources("Deployment"))==1 and len(resources("Service"))==1 and len(resources("NetworkPolicy"))==2:break
                time.sleep(1)
            assert len(resources("Deployment"))==1 and len(resources("Service"))==1 and len(resources("NetworkPolicy"))==2
            assert kube.request("GET",cr_path)["status"]["revision"]==2
            print("PASS: real kind API CRD, admission, RBAC, graph resources, status, revision and prune")
    finally:
        if proxy is not None:
            proxy.terminate()
            proxy.wait(timeout=15)
        kubectl("delete","namespace",NS,"--wait=false",check=False)


if __name__=="__main__":
    main()
