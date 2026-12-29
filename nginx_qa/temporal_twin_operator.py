"""Namespaced Kubernetes reconciliation for authoritative Temporal Twin snapshots.

Uses the Kubernetes HTTPS REST API and its mounted service-account credential.
No arbitrary manifests, shell commands, cluster-wide permissions, or real-world actuation.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import ssl
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, build_opener, HTTPRedirectHandler, HTTPSHandler, ProxyHandler

from .temporal_twin import TwinError, canonical, digest, hash_value, model, require, slug

GROUP = "twins.nginx-qa.io"
VERSION = "v1alpha1"
KIND = "TemporalTwin"
CR = f"/apis/{GROUP}/{VERSION}/namespaces/{{namespace}}/temporaltwins"
OWNER = GROUP + "/owner"
COMPONENT = GROUP + "/component"
REVISION = GROUP + "/snapshot"
DESIRED = GROUP + "/desired-hash"
GEN = GROUP + "/revision"
MAX_HTTP = 4 * 1024 * 1024
UID = re.compile(r"[0-9a-f-]{1,63}\Z")
RESOURCES = {
    "NetworkPolicy": ("/apis/networking.k8s.io/v1", "networkpolicies"),
    "Service": ("/api/v1", "services"),
    "Deployment": ("/apis/apps/v1", "deployments"),
}


class HttpFailure(Exception):
    def __init__(self, status=503):
        self.status = status
        super().__init__("TWIN_HTTP_FAILURE")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class RestClient:
    """TLS verification mandatory; redirects/proxy inheritance disabled."""
    def __init__(self, endpoint: str, token_file: Path, ca_file=None):
        parsed=urlsplit(endpoint)
        require(parsed.scheme=="https" and bool(parsed.hostname) and not parsed.username and not parsed.password
                and not parsed.query and not parsed.fragment and parsed.path in ("","/"),
                "TWIN_HTTPS_ENDPOINT_REQUIRED")
        self.endpoint=endpoint.rstrip("/")
        self.token_file=token_file
        context=ssl.create_default_context(cafile=str(ca_file) if ca_file else None)
        self.opener=build_opener(ProxyHandler({}), HTTPSHandler(context=context), NoRedirect())

    def request(self, method, path, body=None):
        require(path.startswith("/") and not path.startswith("//"),"TWIN_HTTP_PATH_INVALID")
        token=self.token_file.read_text(encoding="utf-8").strip()
        require(bool(token) and len(token)<=16384 and not any(c.isspace() for c in token),"TWIN_TOKEN_INVALID")
        headers={"Authorization":"Bearer "+token,"Accept":"application/json"}
        if body is not None:
            headers["Content-Type"]="application/merge-patch+json" if method=="PATCH" else "application/json"
        raw=json.dumps(body,separators=(",",":"),allow_nan=False).encode() if body is not None else None
        try:
            with self.opener.open(Request(self.endpoint+path,data=raw,headers=headers,method=method), timeout=15) as response:
                data=response.read(MAX_HTTP+1)
            require(len(data)<=MAX_HTTP,"TWIN_HTTP_RESPONSE_LIMIT")
            return json.loads(data)
        except HTTPError as exc:
            status=exc.code
            exc.close()
            raise HttpFailure(status) from None
        except (URLError, TimeoutError, OSError, ValueError) as exc:
            raise HttpFailure() from None


def resource_path(kind, namespace):
    api, plural=RESOURCES[kind]
    return f"{api}/namespaces/{slug(namespace)}/{plural}"


def name_for(uid, component):
    return "tt-"+hashlib.sha256((uid+":"+component).encode()).hexdigest()[:32]


def component_label(component):
    return hashlib.sha256(component.encode()).hexdigest()[:24]


def owner_ref(cr):
    meta=cr["metadata"]
    uid=meta.get("uid")
    require(isinstance(uid,str) and UID.fullmatch(uid) is not None,"TWIN_OWNER_INVALID")
    return {"apiVersion":f"{GROUP}/{VERSION}","kind":KIND,"name":slug(meta["name"]),"uid":uid,"controller":True,
            "blockOwnerDeletion":False}


def metadata(cr, name, component, snapshot, revision):
    ref=owner_ref(cr)
    return {"name":name,"namespace":slug(cr["metadata"]["namespace"]),
            "labels":{OWNER:ref["uid"],COMPONENT:component_label(component)},
            "annotations":{GEN:str(revision),REVISION:snapshot},"ownerReferences":[ref]}


def owned(item, cr):
    ref=owner_ref(cr)
    refs=item.get("metadata",{}).get("ownerReferences",[])
    return item.get("metadata",{}).get("namespace")==cr["metadata"]["namespace"] and         item.get("metadata",{}).get("labels",{}).get(OWNER)==ref["uid"] and         len(refs)==1 and all(refs[0].get(k)==v for k,v in ref.items() if k!="blockOwnerDeletion")


def snapshot_from_engine(raw, cr):
    require(isinstance(raw,dict) and "id" in raw,"TWIN_DESIRED_INVALID")
    ident=digest(raw["id"]); body={k:v for k,v in raw.items() if k!="id"}
    require(hash_value(body)==ident and body.get("schemaVersion")==1,"TWIN_DESIRED_INVALID")
    require(body.get("project")==cr["spec"]["projectId"] and body.get("twin")==cr["spec"]["twinId"],
            "TWIN_DESIRED_SCOPE_MISMATCH")
    require(type(body.get("revision")) is int and 1<=body["revision"]<2**63
            and body.get("kind") in ("reconstructed","reviewed-model","observed-update"),
            "TWIN_DESIRED_NOT_AUTHORITY")
    require(model(body.get("state"))==body["state"],"TWIN_DESIRED_INVALID")
    return raw


def desired_resources(cr, snap, allowed_images, pvc=None):
    """Pure renderer. Directed graph egress/ingress is revision-fenced."""
    snapshot, revision=snap["id"],snap["revision"]
    state=snap["state"]; g=state["graph"]; uid=owner_ref(cr)["uid"]
    short=snapshot[:32]; by_id={c["id"]:c for c in g["components"]}
    require(all(c["image"] in allowed_images for c in by_id.values()),"TWIN_IMAGE_NOT_ALLOWED",403)
    if pvc is not None: slug(pvc)
    def labels(component):
        return {OWNER:uid, COMPONENT:component_label(component),REVISION:short}
    def item(kind,component,spec):
        api={"Deployment":"apps/v1","Service":"v1","NetworkPolicy":"networking.k8s.io/v1"}[kind]
        meta=metadata(cr,name_for(uid,component),component,snapshot,revision)
        meta["annotations"][DESIRED]=hash_value({"kind":kind,"spec":spec})
        return {"apiVersion":api,"kind":kind,"metadata":meta,"spec":spec}
    # A deny-all policy exists before any workload starts, including new revisions.
    deny=item("NetworkPolicy","all-deny",{"podSelector":{"matchLabels":{OWNER:uid}},
               "policyTypes":["Ingress","Egress"],"ingress":[],"egress":[]})
    output=[deny]
    policies=[]; services=[]; deployments=[]
    for cid, component in by_id.items():
        inbound=[e for e in g["edges"] if e["to"]==cid]
        outbound=[e for e in g["edges"] if e["from"]==cid]
        ingress=[{"from":[{"podSelector":{"matchLabels":labels(e["from"])}}],
                  "ports":[{"protocol":"TCP","port":component["port"]}]} for e in inbound]
        egress=[{"to":[{"podSelector":{"matchLabels":labels(e["to"])}}],
                 "ports":[{"protocol":"TCP","port":by_id[e["to"]]["port"]}]} for e in outbound]
        # Standard kube-dns discovery; no external egress or arbitrary namespace peers.
        egress.append({"to":[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"kube-system"}},
                              "podSelector":{"matchLabels":{"k8s-app":"kube-dns"}}}],
                       "ports":[{"protocol":"UDP","port":53},{"protocol":"TCP","port":53}]})
        # Per-component policy uses its revision; peers from older revisions are fenced.
        policies.append(item("NetworkPolicy","edge-"+cid,{"podSelector":{"matchLabels":labels(cid)},
                        "policyTypes":["Ingress","Egress"],"ingress":ingress,"egress":egress}))
        if component["port"] is not None:
            services.append(item("Service",cid,{"type":"ClusterIP","selector":labels(cid),
                            "ports":[{"name":"model","port":component["port"],"targetPort":component["port"],"protocol":"TCP"}]}))
        connections=[{"channel":e["channel"],"from":e["from"],"to":e["to"],
                      "targetService":name_for(uid,e["to"]),"port":by_id[e["to"]]["port"]}
                     for e in inbound+outbound]
        previous=snap.get("previousArtifacts",{"global":[],"components":{}})
        inherited=sorted(set(previous["global"]+previous["components"].get(cid,[])))
        require(len(inherited)<=256,"TWIN_ARTIFACT_INPUT_LIMIT")
        for ident in inherited:digest(ident)
        parameters={"snapshotId":snapshot,"previousSnapshot":snap["parent"],"logicalTime":snap["logicalTime"],
                    "revision":revision,"snapshotKind":snap["kind"],
                    "managedSprint":snap.get("evidence",{}).get("managed"),
                    "previousArtifactRefs":inherited,
                    "componentId":cid,"parameters":component["parameters"],"signals":state["signals"],
                    "artifactRefs":sorted(set(state["artifactRefs"]+component["artifactRefs"])),
                    "connections":connections}
        require(len(canonical(parameters))<=65_536,"TWIN_COMPONENT_INPUT_LIMIT")
        if parameters["artifactRefs"] or inherited:
            require(pvc is not None,"TWIN_ARTIFACT_VOLUME_REQUIRED",409)
        container={"name":"model","image":component["image"],"imagePullPolicy":"IfNotPresent",
                   "env":[{"name":"TWIN_INPUT_JSON","value":canonical(parameters)}],
                   "resources":{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"cpu":"1","memory":"512Mi"}},
                   "securityContext":{"allowPrivilegeEscalation":False,"privileged":False,"readOnlyRootFilesystem":True,
                       "runAsNonRoot":True,"runAsUser":10001,"runAsGroup":10001,"capabilities":{"drop":["ALL"]},
                       "seccompProfile":{"type":"RuntimeDefault"}}}
        if component["port"] is not None:
            container["ports"]=[{"name":"model","containerPort":component["port"],"protocol":"TCP"}]
            container["readinessProbe"]={"tcpSocket":{"port":component["port"]},"periodSeconds":5,"failureThreshold":3}
        pod={"automountServiceAccountToken":False,"enableServiceLinks":False,"hostNetwork":False,"hostPID":False,
             "hostIPC":False,"securityContext":{"runAsNonRoot":True,"runAsUser":10001,"runAsGroup":10001,
               "seccompProfile":{"type":"RuntimeDefault"}},"containers":[container],"terminationGracePeriodSeconds":20}
        if pvc:
            container["volumeMounts"]=[{"name":"artifacts","mountPath":"/twin-artifacts","readOnly":True}]
            pod["volumes"]=[{"name":"artifacts","persistentVolumeClaim":{"claimName":pvc,"readOnly":True}}]
        # Deployment selector never changes. Services and network policies select the revision.
        selector={OWNER:uid,COMPONENT:component_label(cid)}
        deployments.append(item("Deployment",cid,{"replicas":1,"strategy":{"type":"Recreate"},
            "selector":{"matchLabels":selector},"template":{"metadata":{"labels":labels(cid),
                 "annotations":{REVISION:snapshot}},"spec":pod}}))
    return output+policies+services+deployments


def _contains(current, expected):
    """Permit server default fields, but require exact ordered lists and declared fields."""
    if isinstance(expected,dict):
        return isinstance(current,dict) and all(_contains(current.get(k, [] if v==[] else None),v) for k,v in expected.items())
    if isinstance(expected,list):
        return isinstance(current,list) and len(current)==len(expected) and all(_contains(a,b) for a,b in zip(current,expected))
    return current==expected


def _safe_existing(item, desired):
    if item["kind"]=="Service":
        spec=item.get("spec",{})
        return not any(spec.get(k) for k in ("externalIPs","externalName","loadBalancerIP","loadBalancerSourceRanges")) and \
            spec.get("type")=="ClusterIP"
    if item["kind"]=="NetworkPolicy":
        # Unlike Deployment fields, the spec has no defaulted extra selectors.
        current=dict(item.get("spec",{})); expected=desired.get("spec",{})
        for field in ("ingress","egress"):
            if expected.get(field)==[]:current.setdefault(field,[])
        return current==expected
    if item["kind"]!="Deployment": return True
    pod=item.get("spec",{}).get("template",{}).get("spec",{})
    want=desired["spec"]["template"]["spec"]
    if any(pod.get(k) for k in ("initContainers","ephemeralContainers","hostNetwork","hostPID","hostIPC","imagePullSecrets","nodeName")):
        return False
    if pod.get("serviceAccountName","default") not in ("","default"): return False
    if not _contains(pod.get("volumes",[]),want.get("volumes",[])): return False
    current=pod.get("containers",[])
    if len(current)!=1: return False
    c=current[0]; target=want["containers"][0]
    if any(c.get(k) for k in ("command","args","envFrom","volumeDevices","lifecycle")): return False
    if not _contains(c.get("volumeMounts",[]),target.get("volumeMounts",[])):return False
    return not c.get("securityContext",{}).get("capabilities",{}).get("add")


class Reconciler:
    def __init__(self,kube,engine,namespace,allowed_images,pvc_by_scope=None):
        self.kube,self.engine,self.namespace=kube,engine,slug(namespace)
        self.allowed_images=frozenset(allowed_images)
        self.pvc_by_scope=pvc_by_scope or {}

    def _get(self,path):
        try:return self.kube.request("GET",path)
        except HttpFailure as exc:
            if exc.status==404:return None
            raise

    def _list(self,path,query=None):
        q=dict(query or {}); q["limit"]="100"
        seen=set()
        for _ in range(20):
            result=self.kube.request("GET",path+"?"+urlencode(q))
            for item in result["items"]: yield item
            cursor=result.get("metadata",{}).get("continue")
            if not cursor:return
            require(cursor not in seen,"TWIN_KUBE_LIST_LOOP")
            seen.add(cursor); q["continue"]=cursor
        raise TwinError("TWIN_KUBE_LIST_LIMIT",503)

    def _upsert(self,cr,item):
        kind=item["kind"]; path=resource_path(kind,self.namespace)
        name=item["metadata"]["name"]; key=path+"/"+name
        existing=self._get(key)
        if existing is None:
            return self.kube.request("POST",path,item)
        require(owned(existing,cr),"TWIN_FOREIGN_RESOURCE",409)
        meta=existing["metadata"]; annotations=meta.get("annotations",{})
        try: current_revision=int(annotations.get(GEN,"0"))
        except ValueError as exc: raise TwinError("TWIN_RESOURCE_REVISION_INVALID",409) from exc
        revision=int(item["metadata"]["annotations"][GEN])
        require(current_revision<=revision and (current_revision!=revision or annotations.get(REVISION)==item["metadata"]["annotations"][REVISION]),
                "TWIN_STALE_DESIRED",409)
        if (_contains(meta.get("labels",{}),item["metadata"]["labels"]) and
            _contains(annotations,item["metadata"]["annotations"]) and
            _contains(existing.get("spec",{}),item["spec"]) and _safe_existing(existing,item)):
            return existing
        item["metadata"]["resourceVersion"]=meta["resourceVersion"]
        if kind=="Service":
            for field in ("clusterIP","clusterIPs","ipFamilies","ipFamilyPolicy","healthCheckNodePort"):
                if field in existing.get("spec",{}): item["spec"][field]=existing["spec"][field]
        return self.kube.request("PUT",key,item)

    def _prune(self,cr,desired,revision,snapshot):
        uid=owner_ref(cr)["uid"]
        # Only individually verified controller-owned resources; no delete-collection.
        for kind in ("Deployment","Service","NetworkPolicy"):
            path=resource_path(kind,self.namespace)
            for item in self._list(path,{"labelSelector":OWNER+"="+uid}):
                meta=item["metadata"]
                require(owned(item,cr),"TWIN_FOREIGN_RESOURCE",409)
                recorded=meta.get("annotations",{})
                old=int(recorded.get(GEN,"0"))
                require(old<=revision and (old!=revision or recorded.get(REVISION)==snapshot),"TWIN_STALE_DESIRED",409)
                if (kind,meta["name"]) not in desired:
                    self.kube.request("DELETE",path+"/"+meta["name"],{"apiVersion":"v1","kind":"DeleteOptions",
                        "preconditions":{"uid":meta["uid"],"resourceVersion":meta["resourceVersion"]}})

    def _status(self,cr,phase,code,snapshot=None):
        meta=cr["metadata"]; prior=cr.get("status",{})
        status={"phase":phase,"reason":code,"observedGeneration":meta["generation"]}
        if snapshot is not None:
            status.update(snapshotId=snapshot["id"],revision=snapshot["revision"])
        elif "revision" in prior:
            status.update(revision=prior["revision"],snapshotId=prior["snapshotId"])
        if status!=prior:
            self.kube.request("PATCH",CR.format(namespace=self.namespace)+"/"+slug(meta["name"])+"/status",
                              {"metadata":{"resourceVersion":meta["resourceVersion"]},"status":status})
        return status

    def reconcile(self,cr):
        require(cr.get("kind")==KIND and cr.get("apiVersion")==f"{GROUP}/{VERSION}","TWIN_CR_INVALID")
        meta=cr["metadata"]; require(meta.get("namespace")==self.namespace,"TWIN_NAMESPACE_MISMATCH")
        owner_ref(cr)
        if meta.get("deletionTimestamp"):return None
        spec=cr["spec"]; project=slug(spec["projectId"]); twin=slug(spec["twinId"])
        if spec.get("paused",False): return self._status(cr,"Paused","PausedByOperator")
        previous=cr.get("status",{})
        self.engine.request("POST",f"/api/v1/temporal-twins/{project}/{twin}/reconcile-approved")
        raw=self.engine.request("GET",f"/api/v1/temporal-twins/{project}/{twin}/desired")
        snapshot=snapshot_from_engine(raw,cr)
        if previous.get("revision") is not None:
            require(snapshot["revision"]>=previous["revision"] and (snapshot["revision"]!=previous["revision"]
                    or snapshot["id"]==previous.get("snapshotId")),"TWIN_STALE_DESIRED",409)
        resources=desired_resources(cr,snapshot,self.allowed_images,self.pvc_by_scope.get(project+"/"+twin))
        desired={(r["kind"],r["metadata"]["name"]) for r in resources}
        ready=True
        # Preflight ALL existing owned objects for stale generations before any mutation.
        for kind in RESOURCES:
            for item in self._list(resource_path(kind,self.namespace),{"labelSelector":OWNER+"="+meta["uid"]}):
                require(owned(item,cr),"TWIN_FOREIGN_RESOURCE",409)
                ann=item["metadata"].get("annotations",{}); r=int(ann.get(GEN,"0"))
                require(r<=snapshot["revision"] and (r!=snapshot["revision"] or ann.get(REVISION)==snapshot["id"]),
                        "TWIN_STALE_DESIRED",409)
        for item in resources:
            existing=self._get(resource_path(item["kind"],self.namespace)+"/"+item["metadata"]["name"])
            require(existing is None or owned(existing,cr),"TWIN_FOREIGN_RESOURCE",409)
        for item in resources:
            existing=self._upsert(cr,item)
            if item["kind"]=="Deployment":
                status=existing.get("status",{}); generation=existing["metadata"].get("generation")
                ready=ready and generation is not None and status.get("observedGeneration")==generation and                       status.get("updatedReplicas")==1 and status.get("readyReplicas")==1 and status.get("replicas")==1
        self._prune(cr,desired,snapshot["revision"],snapshot["id"])
        return self._status(cr,"Ready" if ready else "Progressing","Reconciled" if ready else "WaitingForDeployment",snapshot)

    def run_once(self):
        objects=list(self._list(CR.format(namespace=self.namespace)))
        counts={}
        for cr in objects:
            spec=cr.get("spec",{})
            key=(spec.get("projectId"),spec.get("twinId"))
            if not cr.get("metadata",{}).get("deletionTimestamp"):
                counts[key]=counts.get(key,0)+1
        for cr in objects:
            try:
                spec=cr.get("spec",{})
                require(counts.get((spec.get("projectId"),spec.get("twinId")),0)<=1,
                        "TWIN_DUPLICATE_CONTROLLER",409)
                self.reconcile(cr)
            except (TwinError,HttpFailure,KeyError,ValueError,TypeError,OSError) as exc:
                code=exc.code if isinstance(exc,TwinError) else "TWIN_RECONCILE_FAILED"
                # Do not log any credentials, request payloads, or remote response bodies.
                try:self._status(cr,"Blocked",code)
                except (TwinError,HttpFailure,KeyError,ValueError,TypeError,OSError):pass
                print("TemporalTwin reconciliation blocked: "+code,flush=True)


def read_artifact(root: Path, ident: str, max_bytes: int=16*1024*1024) -> bytes:
    """Model SDK helper for verified digest-named files on a twin-scoped read-only PVC."""
    digest(ident)
    require(0<max_bytes<=64*1024*1024)
    root=Path(root); path=root/ident
    require(root.is_dir() and root.resolve()==root and not path.is_symlink(),"TWIN_ARTIFACT_PATH_INVALID")
    if not hasattr(os,"O_NOFOLLOW"):
        raise TwinError("TWIN_ARTIFACT_PLATFORM_UNSUPPORTED",503)
    with os.fdopen(os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK),"rb") as file:
        import stat
        require(stat.S_ISREG(os.fstat(file.fileno()).st_mode),"TWIN_ARTIFACT_PATH_INVALID")
        content=file.read(max_bytes+1)
    require(len(content)<=max_bytes and hashlib.sha256(content).hexdigest()==ident,"TWIN_ARTIFACT_DIGEST_MISMATCH",409)
    return content


def main():
    namespace=slug(os.environ["POD_NAMESPACE"])
    kube=RestClient("https://kubernetes.default.svc",Path("/var/run/secrets/kubernetes.io/serviceaccount/token"),
                    Path("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"))
    engine=RestClient(os.environ["NGINX_QA_TWIN_ENGINE_URL"],Path("/run/twin-engine/token"),
                      os.environ.get("NGINX_QA_TWIN_ENGINE_CA"))
    images=json.loads(os.environ.get("NGINX_QA_TWIN_ALLOWED_IMAGES","[]"))
    pvcs=json.loads(os.environ.get("NGINX_QA_TWIN_ARTIFACT_PVCS","{}"))
    require(isinstance(images,list) and all(isinstance(x,str) for x in images) and isinstance(pvcs,dict),
            "TWIN_OPERATOR_CONFIG_INVALID")
    reconciler=Reconciler(kube,engine,namespace,images,pvcs)
    while True:
        try:reconciler.run_once()
        except (HttpFailure,TwinError,OSError,ValueError,KeyError,TypeError):
            print("TemporalTwin list reconciliation failed; retrying",flush=True)
        time.sleep(10)


if __name__=="__main__":
    main()
