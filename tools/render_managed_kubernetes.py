"""Render the opt-in Managed Runtime v3 Kubernetes/K3s control plane.

Produces an ordinary Kubernetes List; no cluster credentials, Helm or third
party Python dependency. The operator provisions the existing PostgreSQL
authority, shared RWX claim and versioned config/Secret objects separately.
"""
from __future__ import annotations

import argparse
import ipaddress
import json
from pathlib import Path
import re

PART = "nginx-qa-v3"
LABEL = "app.kubernetes.io/part-of"
COMPONENT = "app.kubernetes.io/component"
PREFIX = "qa-v3-"
ROLES = ("controller", "agent", "intake", "publisher")
DNS = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
ENV = re.compile(r"QA_GIT_[A-Z0-9_]{1,100}\Z")
DEFAULT = {
    "namespace": "nginx-qa",
    "server_image": "nginxqa-server:local",
    "gateway_image": "nginx:1.28-alpine",
    "image_pull_policy": "IfNotPresent",
    "artifact_claim": "qa-v3-artifacts",
    "authority_secret": "qa-v3-authority",
    "workflow_config": "qa-v3-workflow",
    "scan_config": "qa-v3-secret-policy",
    "agent_secret": "qa-v3-agent-auth",
    "intake_secret": None,
    "publisher_secret": None,
    "intake_files": [],
    "publisher_files": [],
    "intake_env": {},
    "replicas": {"controller": 2, "agent": 2, "intake": 2, "publisher": 2},
    "database_cidrs": [],
    "database_port": 5432,
    "git_egress_cidrs": [],
    "ingress_namespaces": [],
    "require_distinct_hosts": False,
    "artifact_quota_bytes": 34359738368,
    "storage_reserve_bytes": 268435456,
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def dns(value):
    require(isinstance(value, str) and DNS.fullmatch(value), "invalid Kubernetes resource name")
    return value


def key(value):
    require(isinstance(value, str) and KEY.fullmatch(value), "invalid input filename/key")
    return value


def cidrs(values, *, database=False):
    require(isinstance(values, list) and len(values) <= 64, "invalid network CIDR list")
    normalized = []
    for value in values:
        require(isinstance(value, str), "invalid network CIDR")
        net = ipaddress.ip_network(value, strict=True)
        require(not database or net.prefixlen > 0, "database egress cannot be unrestricted")
        normalized.append(str(net))
    require(len(set(normalized)) == len(normalized), "duplicate network CIDR")
    return normalized


def validate(raw):
    require(isinstance(raw, dict) and not set(raw) - set(DEFAULT), "unknown Kubernetes deployment option")
    cfg = {**DEFAULT, **raw}
    cfg["replicas"] = {**DEFAULT["replicas"], **raw.get("replicas", {})} if isinstance(raw.get("replicas", {}), dict) else None
    for field in ("namespace", "artifact_claim", "authority_secret", "workflow_config", "scan_config", "agent_secret"):
        dns(cfg[field])
    require(cfg["namespace"] not in ("default", "kube-system", "kube-public", "kube-node-lease"),
            "use a dedicated application namespace")
    for field in ("intake_secret", "publisher_secret"):
        if cfg[field] is not None:
            dns(cfg[field])
    for field in ("server_image", "gateway_image"):
        value = cfg[field]
        require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/@-]{0,511}", value)
                and (":" in value.rsplit("/", 1)[-1] or "@sha256:" in value)
                and not value.endswith(":latest"), "explicit reviewed image tag or digest required")
    require(cfg["image_pull_policy"] in ("Always", "IfNotPresent", "Never"), "invalid image pull policy")
    require(isinstance(cfg["replicas"], dict) and set(cfg["replicas"]) == set(ROLES)
            and all(type(n) is int and 1 <= n <= 8 for n in cfg["replicas"].values()), "invalid replica count")
    require(type(cfg["database_port"]) is int and 1 <= cfg["database_port"] <= 65535, "invalid database port")
    cfg["database_cidrs"] = cidrs(cfg["database_cidrs"], database=True)
    require(bool(cfg["database_cidrs"]), "explicit database CIDR required")
    cfg["git_egress_cidrs"] = cidrs(cfg["git_egress_cidrs"])
    require(type(cfg["require_distinct_hosts"]) is bool, "invalid host-spread option")
    for field in ("artifact_quota_bytes", "storage_reserve_bytes"):
        require(type(cfg[field]) is int and 0 < cfg[field] <= 2**50, "invalid storage quota")
    require(cfg["artifact_quota_bytes"] > cfg["storage_reserve_bytes"], "artifact quota must exceed reserve")
    require(isinstance(cfg["ingress_namespaces"], list) and len(cfg["ingress_namespaces"]) <= 32, "invalid ingress namespaces")
    for value in cfg["ingress_namespaces"]:
        dns(value)
    for field, secret, reserved in (("intake_files","intake_secret",{"intake.json","bot-token"}),
                                     ("publisher_files","publisher_secret",{"targets.json"})):
        values = cfg[field]
        require(isinstance(values, list) and len(values) <= 24, "invalid credential file list")
        for value in values:
            key(value)
        require(len(set(values)) == len(values) and not set(values)&reserved, "duplicate credential filename")
        require(not values or cfg[secret], "credential files require enabled component")
    require(isinstance(cfg["intake_env"], dict) and len(cfg["intake_env"]) <= 24, "invalid intake credential mapping")
    for name, ref in cfg["intake_env"].items():
        require(isinstance(name,str) and ENV.fullmatch(name) and isinstance(ref, dict) and set(ref)=={"secret","key"},
                "only QA_GIT_* environment credentials allowed")
        dns(ref["secret"]); key(ref["key"])
    require(not cfg["intake_env"] or cfg["intake_secret"], "intake credentials require intake")
    return cfg


def labels(role=None):
    result = {LABEL: PART}
    if role:
        result[COMPONENT] = role
    return result


def obj(cfg, api, kind, name, *, role=None, scope=True, **body):
    metadata = {"name": name, "labels": labels(role)}
    if scope:
        metadata["namespace"] = cfg["namespace"]
    return {"apiVersion":api,"kind":kind,"metadata":metadata,**body}


def namespace(cfg):
    result = obj(cfg, "v1", "Namespace", cfg["namespace"], scope=False)
    result["metadata"]["labels"].update({"pod-security.kubernetes.io/enforce":"restricted",
        "pod-security.kubernetes.io/audit":"restricted","pod-security.kubernetes.io/warn":"restricted"})
    return result


def container_security():
    return {"allowPrivilegeEscalation":False,"readOnlyRootFilesystem":True,"runAsNonRoot":True,
            "runAsUser":10001,"runAsGroup":10001,"capabilities":{"drop":["ALL"]},
            "seccompProfile":{"type":"RuntimeDefault"}}


def resources(cpu, memory, disk):
    return {"requests":{"cpu":"100m","memory":"64Mi","ephemeral-storage":"128Mi"},
            "limits":{"cpu":cpu,"memory":memory,"ephemeral-storage":disk}}


def container(cfg, name, command, args, mounts, env, *, image=None, memory="512Mi", cpu="1", disk="4Gi"):
    return {"name":name,"image":image or cfg["server_image"],"imagePullPolicy":cfg["image_pull_policy"],
            "command":command,"args":args,"env":env,"volumeMounts":mounts,
            "securityContext":container_security(),"resources":resources(cpu,memory,disk)}


def mount(name, path, sub=None, readonly=False):
    result={"name":name,"mountPath":path,"readOnly":readonly}
    if sub:
        result["subPath"]=sub
    return result


def env(cfg):
    return [{"name":k,"value":str(v)} for k,v in (
        ("NGINX_QA_MANAGED_CLUSTER_CONFIG","/cluster-config/authority.json"),
        ("NGINX_QA_MANAGED_SECRET_POLICY","/secret-policy/policy.json"),
        ("NGINX_QA_ARTIFACT_QUOTA_BYTES",cfg["artifact_quota_bytes"]),
        ("NGINX_QA_STORAGE_RESERVE_BYTES",cfg["storage_reserve_bytes"]))]


def http_probe(port):
    return {"httpGet":{"path":"/healthz","port":port},"periodSeconds":5,"timeoutSeconds":4,"failureThreshold":3}


def pod_spec(cfg, role, *, bootstrap=False, nginx_config=None):
    # EmptyDir is per Pod. The non-root init owns its subdirectories; no
    # fsGroup application to the shared PVC (native supervisor requires 0770).
    sources = [("authority","secret",cfg["authority_secret"],("authority.json","dsn"),("ca.pem","client.crt","client.key")),
               ("secret-policy","configMap",cfg["scan_config"],("policy.json",),())]
    if role in ("controller","agent","intake"):
        sources.append(("workflow","configMap",cfg["workflow_config"],("workflow.json",),()))
    if role in ("agent","intake"):
        sources.append(("agent-auth","secret",cfg["agent_secret"],("roles.json",),("sessions.json",)))
    if role=="intake":
        sources.append(("intake-config","secret",cfg["intake_secret"],("intake.json",*cfg["intake_files"]),("bot-token",)))
    if role=="publisher":
        sources.append(("publication","secret",cfg["publisher_secret"],("targets.json",*cfg["publisher_files"]),()))
    if role=="agent":
        require(isinstance(nginx_config,str) and nginx_config,"gateway config required")
        sources.append(("gateway-config","configMap",PREFIX+"gateway-config",("nginx.conf",),()))
    targets={"authority":"cluster-config"}
    directories=["managed-v3","tmp"]
    if role=="agent":
        directories += ["agent-control","gateway-tmp"]
    if role=="intake":
        directories += ["intake-work"]
    inputs=[]; files=[]; config_mounts=[]; volumes=[]
    for name,kind,ref,required,optional in sources:
        target=targets.get(name,name)
        directories.append(target)
        spec={"secretName":ref} if kind=="secret" else {"name":ref}
        volumes.append({"name":name,kind:{**spec,"defaultMode":0o444}})
        inputs.append(mount(name,"/inputs/"+name,readonly=True))
        files.extend([[name,f,target,False] for f in required])
        files.extend([[name,f,target,True] for f in optional])
        if name!="gateway-config":
            config_mounts.append(mount("scratch","/"+target,target,True))
    # Separate private temporary dirs for every container; shared socket only.
    size="12Gi" if role=="intake" else "4Gi"
    volumes += [{"name":"scratch","emptyDir":{"sizeLimit":size}},
                {"name":"artifacts","persistentVolumeClaim":{"claimName":cfg["artifact_claim"]}}]
    setup=container(cfg,"prepare",["python","-m","nginx_qa.managed_v3_kube"],
                    ["prepare","--check-artifacts","--plan",json.dumps({"dirs":directories,"files":files},separators=(",",":"))],
                    [mount("scratch","/prepared"),mount("artifacts","/managed-artifacts",readonly=True),*inputs],[],memory="128Mi",cpu="250m",disk="256Mi")
    mounts=[mount("scratch","/managed-v3","managed-v3"),mount("scratch","/tmp","tmp"),
            mount("artifacts","/managed-artifacts",readonly=(role=="publisher")),*config_mounts]
    common=env(cfg)
    if role=="bootstrap":
        command=["python","-m","nginx_qa.managed_runtime_v3"]; args=["cluster-init"]
        containers=[container(cfg,"bootstrap",command,args,mounts,common)]
    elif role=="controller":
        main=container(cfg,"controller",["python","-m","nginx_qa.managed_runtime_v3"],
                       ["dispatch","--loop","--config","/workflow/workflow.json"],mounts,common)
        main["readinessProbe"]={"exec":{"command":["python","-m","nginx_qa.managed_v3_kube","ready","--role",role]},
                                "periodSeconds":10,"timeoutSeconds":8,"failureThreshold":3}
        containers=[main]
    elif role=="agent":
        mounts.append(mount("scratch","/agent-control","agent-control"))
        agent=container(cfg,"agent-api",["python","-m","nginx_qa.managed_v3_agent_http"],[],mounts,common)
        gateway=container(cfg,"gateway",["nginx","-g","daemon off;"],[],
                          [mount("scratch","/tmp","gateway-tmp"),mount("scratch","/agent-control","agent-control",True),
                           mount("scratch","/etc/nginx/nginx.conf","gateway-config/nginx.conf",True)],[],
                          image=cfg["gateway_image"],memory="128Mi",cpu="250m",disk="128Mi")
        gateway["ports"]=[{"name":"http","containerPort":8080}]
        gateway["readinessProbe"]=http_probe(8080)
        containers=[agent,gateway]
    elif role=="intake":
        mounts.append(mount("scratch","/intake-work","intake-work"))
        common += [{"name":name,"valueFrom":{"secretKeyRef":{"name":ref["secret"],"key":ref["key"]}}}
                   for name,ref in sorted(cfg["intake_env"].items())]
        main=container(cfg,"intake",["python","-m","nginx_qa.managed_v3_intake_http"],[],mounts,common,
                       memory="1Gi",disk="12Gi")
        main["ports"]=[{"name":"http","containerPort":8081}]
        main["readinessProbe"]=http_probe(8081)
        containers=[main]
    else:
        main=container(cfg,"publisher",["python","-m","nginx_qa.managed_runtime_v3"],
                       ["publish","--loop","--config","/publication/targets.json"],mounts,common)
        main["readinessProbe"]={"exec":{"command":["python","-m","nginx_qa.managed_v3_kube","ready","--role",role]},
                                "periodSeconds":10,"timeoutSeconds":8,"failureThreshold":3}
        containers=[main]
    spec={"serviceAccountName":PREFIX+"control","automountServiceAccountToken":False,
          "enableServiceLinks":False,"restartPolicy":"Never" if bootstrap else "Always",
          "terminationGracePeriodSeconds":30,"securityContext":{"runAsNonRoot":True,"runAsUser":10001,"runAsGroup":10001,
          "seccompProfile":{"type":"RuntimeDefault"}},"nodeSelector":{"kubernetes.io/os":"linux"},
          "initContainers":[setup],"containers":containers,"volumes":volumes}
    if not bootstrap:
        term={"labelSelector":{"matchLabels":labels(role)},"topologyKey":"kubernetes.io/hostname"}
        anti={"requiredDuringSchedulingIgnoredDuringExecution":[term]} if cfg["require_distinct_hosts"] else {
            "preferredDuringSchedulingIgnoredDuringExecution":[{"weight":100,"podAffinityTerm":term}]}
        spec["affinity"]={"podAntiAffinity":anti}
    return spec


def network_policies(cfg):
    def policy(name, selector, types, **rules):
        return obj(cfg,"networking.k8s.io/v1","NetworkPolicy",PREFIX+name,
                   spec={"podSelector":selector,"policyTypes":types,**rules})
    all_app={"matchLabels":labels()}
    def component(roles):
        return {"matchLabels":labels(),"matchExpressions":[{"key":COMPONENT,"operator":"In","values":roles}]}
    def blocks(values):
        return [{"ipBlock":{"cidr":v}} for v in values]
    policies=[policy("default-deny",{},["Ingress","Egress"],ingress=[],egress=[]),
              policy("dns",all_app,["Egress"],egress=[{"to":[{"namespaceSelector":{"matchLabels":{
                  "kubernetes.io/metadata.name":"kube-system"}},"podSelector":{"matchLabels":{"k8s-app":"kube-dns"}}}],
                  "ports":[{"protocol":"UDP","port":53},{"protocol":"TCP","port":53}]}]),
              policy("database",all_app,["Egress"],egress=[{"to":blocks(cfg["database_cidrs"]),
                  "ports":[{"protocol":"TCP","port":cfg["database_port"]}]}])]
    if cfg["git_egress_cidrs"]:
        policies.append(policy("git-egress",component(["intake","publisher"]),["Egress"],
                      egress=[{"to":blocks(cfg["git_egress_cidrs"]),"ports":[{"protocol":"TCP","port":443},
                                                                           {"protocol":"TCP","port":22}]}]))
    allowed=[{"podSelector":{}}]+[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":n}}}
                                for n in cfg["ingress_namespaces"]]
    for role,port in (("agent",8080),("intake",8081)):
        policies.append(policy(role+"-ingress",component([role]),["Ingress"],
                                ingress=[{"from":allowed,"ports":[{"protocol":"TCP","port":port}]}]))
    return policies


def render(raw, nginx_config, *, phase="deploy"):
    cfg=validate(raw)
    items=[namespace(cfg)]
    if phase=="namespace":
        return {"apiVersion":"v1","kind":"List","items":items}
    items.append(obj(cfg,"v1","ServiceAccount",PREFIX+"control",automountServiceAccountToken=False))
    items+=network_policies(cfg)
    if phase=="bootstrap":
        items.append(obj(cfg,"batch/v1","Job",PREFIX+"bootstrap",role="bootstrap",
                         spec={"backoffLimit":0,"activeDeadlineSeconds":180,"template":{"metadata":{"labels":labels("bootstrap")},
                         "spec":pod_spec(cfg,"bootstrap",bootstrap=True)}}))
    else:
        require(phase=="deploy","invalid deployment phase")
        items.append(obj(cfg,"v1","ConfigMap",PREFIX+"gateway-config",data={"nginx.conf":nginx_config}))
        roles=["controller","agent"] + [r for r in ("intake","publisher") if cfg[r+"_secret"]]
        for role in roles:
            name=PREFIX+role
            replicas=cfg["replicas"][role]
            items.append(obj(cfg,"apps/v1","Deployment",name,role=role,spec={
                "replicas":replicas,"selector":{"matchLabels":labels(role)},
                "strategy":{"type":"RollingUpdate","rollingUpdate":({"maxUnavailable":1,"maxSurge":0} if cfg["require_distinct_hosts"] else {"maxUnavailable":0,"maxSurge":1})},
                "revisionHistoryLimit":2,"progressDeadlineSeconds":600,
                "template":{"metadata":{"labels":labels(role)},"spec":pod_spec(cfg,role,nginx_config=nginx_config)}}))
            if replicas>=2:
                items.append(obj(cfg,"policy/v1","PodDisruptionBudget",name,role=role,
                                 spec={"minAvailable":replicas-1,"selector":{"matchLabels":labels(role)}}))
            if role in ("agent","intake"):
                port=8080 if role=="agent" else 8081
                items.append(obj(cfg,"v1","Service",name,role=role,spec={"type":"ClusterIP","selector":labels(role),
                              "ports":[{"name":"http","port":port,"targetPort":"http"}]}))
    return {"apiVersion":"v1","kind":"List","items":items}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config",type=Path,required=True)
    parser.add_argument("--phase",choices=("namespace","bootstrap","deploy"),default="deploy")
    args=parser.parse_args()
    try:
        document=json.loads(args.config.read_text(encoding="utf-8"))
        gateway=(Path(__file__).resolve().parents[1]/"deploy/cluster/nginx.conf").read_text(encoding="utf-8")
        print(json.dumps(render(document,gateway,phase=args.phase),indent=2))
    except (OSError,ValueError,TypeError,KeyError):
        parser.exit(2,"invalid Kubernetes deployment configuration\n")


if __name__ == "__main__":
    main()
