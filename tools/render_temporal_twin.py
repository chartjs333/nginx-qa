"""Render the independent Temporal Digital Twin PostgreSQL/Kubernetes profile."""
from __future__ import annotations

import argparse
import ipaddress
import json
from pathlib import Path
import uuid

from nginx_qa.temporal_twin import TwinError, exact, require
from nginx_qa.temporal_twin_operator import API, GROUP, VERSION, PLURAL, PART, SA, namespace, image, security

PREFIX = "temporal-twin"
LABEL = "app.kubernetes.io/part-of"
ROLE = "app.kubernetes.io/component"

DEFAULT = {"namespace": "temporal-twin", "server_image": "nginxqa-server:local",
           "pull_policy": "IfNotPresent", "authority_id": None,
           "database_cidrs": [], "database_port": 5432, "kube_api_cidrs": [],
           "kube_api_ports": [443, 6443], "ingress_namespaces": [],
           "database_secret": "temporal-twin-db", "policy_secret": "temporal-twin-policy",
           "operator_secret": "temporal-twin-operator", "catalog_config": "temporal-twin-catalog", "game_enabled": False}


def validate(raw):
    require(isinstance(raw, dict) and not set(raw) - set(DEFAULT), "UNKNOWN_DEPLOYMENT_OPTION")
    cfg = {**DEFAULT, **raw}
    require(type(cfg["game_enabled"]) is bool, "INVALID_GAME_OPTION")
    for k in ("namespace", "database_secret", "policy_secret", "operator_secret", "catalog_config"):
        namespace(cfg[k])
    require(cfg["namespace"] not in {"default", "kube-system", "kube-public", "kube-node-lease", "nginx-qa"},
            "DEDICATED_NAMESPACE_REQUIRED")
    image(cfg["server_image"])
    require(cfg["pull_policy"] in ("Always", "IfNotPresent", "Never"))
    try:
        cfg["authority_id"] = str(uuid.UUID(cfg["authority_id"]))
    except (ValueError, TypeError, AttributeError):
        raise TwinError("INVALID_AUTHORITY") from None
    for field in ("database_cidrs", "kube_api_cidrs"):
        values = cfg[field]
        require(isinstance(values, list) and 1 <= len(values) <= 64, "EXPLICIT_EGRESS_CIDRS_REQUIRED")
        networks = [ipaddress.ip_network(v, strict=True) for v in values]
        require(all(n.prefixlen > 0 for n in networks), "UNRESTRICTED_EGRESS_REJECTED")
        cfg[field] = [str(n) for n in networks]
    require(type(cfg["database_port"]) is int and 1 <= cfg["database_port"] <= 65535)
    require(isinstance(cfg["kube_api_ports"], list) and 1 <= len(cfg["kube_api_ports"]) <= 8
            and all(type(p) is int and 1 <= p <= 65535 for p in cfg["kube_api_ports"]))
    require(isinstance(cfg["ingress_namespaces"], list) and len(cfg["ingress_namespaces"]) <= 32)
    for ns in cfg["ingress_namespaces"]:
        namespace(ns)
    return cfg


def labels(role=None):
    return {LABEL: PART, **({ROLE: role} if role else {})}


def obj(cfg, api, kind, name, namespaced=True, **data):
    return {"apiVersion": api, "kind": kind,
            "metadata": {"name": name, "labels": labels(), **({"namespace": cfg["namespace"]} if namespaced else {})},
            **data}


def crd(cfg):
    spec = {"type": "object", "required": ["twinId", "branch"], "properties": {
        "twinId": {"type": "string", "pattern": "^[a-z0-9][a-z0-9_-]{0,62}$"},
        "branch": {"type": "string", "pattern": "^[a-z0-9][a-z0-9_-]{0,62}$"},
        "snapshot": {"type": "string", "pattern": "^[a-f0-9]{64}$"},
        "suspend": {"type": "boolean", "default": False},
        "followGame": {"type": "boolean", "default": False}}}
    status = {"type": "object", "properties": {
        "observedGeneration": {"type": "integer", "format": "int64"},
        "phase": {"type": "string", "enum": ["Ready", "Applying", "Blocked", "Suspended"]},
        "reason": {"type": "string", "maxLength": 128},
        "targetSnapshot": {"type": "string", "pattern": "^[a-f0-9]{64}$"},
        "activeSnapshot": {"type": "string", "pattern": "^[a-f0-9]{64}$"}}}
    return obj(cfg, "apiextensions.k8s.io/v1", "CustomResourceDefinition", PLURAL + "." + GROUP, False,
               spec={"group": GROUP, "scope": "Namespaced",
                     "names": {"plural": PLURAL, "singular": "temporaltwin", "kind": "TemporalTwin",
                               "shortNames": ["ttwin"]},
                     "versions": [{"name": VERSION, "served": True, "storage": True,
                         "schema": {"openAPIV3Schema": {"type": "object", "required": ["spec"],
                                                        "properties": {"spec": spec, "status": status}}},
                         "subresources": {"status": {}},
                         "additionalPrinterColumns": [{"name": "Phase", "type": "string", "jsonPath": ".status.phase"},
                                                      {"name": "Twin", "type": "string", "jsonPath": ".spec.twinId"}]}]})


def pod(cfg, role, *, bootstrap=False):
    env = []
    volumes = [{"name": "tmp", "emptyDir": {"sizeLimit": "128Mi"}}]
    mounts = [{"name": "tmp", "mountPath": "/tmp"}]
    def volume(name, field, reference, path):
        spec = {"secretName": reference} if field == "secret" else {"name": reference}
        volumes.append({"name": name, field: {**spec, "defaultMode": 0o444}})
        mounts.append({"name": name, "mountPath": path, "readOnly": True})
    if role == "operator":
        service = f"http://{PREFIX}-api.{cfg['namespace']}.svc:8085"
        volume("operator-token", "secret", cfg["operator_secret"], "/operator-token")
        volume("catalog", "configMap", cfg["catalog_config"], "/catalog")
        env += [{"name": "TWIN_ENDPOINT", "value": service},
                {"name": "TWIN_OPERATOR_TOKEN_FILE", "value": "/operator-token/token"},
                {"name": "TWIN_CATALOG_FILE", "value": "/catalog/modules.json"},
                {"name": "TWIN_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}}]
        command = ["python", "-m", "nginx_qa.temporal_twin_operator"]
        args = []
    else:
        volume("db", "secret", cfg["database_secret"], "/db")
        env += [{"name": "TWIN_AUTHORITY_ID", "value": cfg["authority_id"]},
                {"name": "TWIN_DB_DSN_FILE", "value": "/db/dsn"}]
        command = ["python", "-m", "nginx_qa.temporal_twin_http"]
        args = ["init"] if bootstrap else ["serve", "--host", "0.0.0.0", "--port", "8085"]
        if not bootstrap:
            volume("policy", "secret", cfg["policy_secret"], "/policy")
            env.append({"name": "TWIN_POLICY_FILE", "value": "/policy/policy.json"})
            if cfg["game_enabled"]:
                env.append({"name":"TWIN_GAME_ENABLED","value":"1"})
    container = {"name": role, "image": cfg["server_image"], "imagePullPolicy": cfg["pull_policy"],
                 "command": command, "args": args, "env": env, "volumeMounts": mounts,
                 "securityContext": security(),
                 "resources": {"requests": {"cpu": "50m", "memory": "64Mi", "ephemeral-storage": "32Mi"},
                               "limits": {"cpu": "1", "memory": "512Mi", "ephemeral-storage": "256Mi"}}}
    if role == "api":
        container["ports"] = [{"name": "http", "containerPort": 8085}]
        container["readinessProbe"] = {"httpGet": {"path": "/healthz", "port": "http"}, "periodSeconds": 5,
                                       "timeoutSeconds": 4}
    spec = {"serviceAccountName": PREFIX + ("-operator" if role == "operator" else "-api"),
            "automountServiceAccountToken": role == "operator", "enableServiceLinks": False,
            "restartPolicy": "Never" if bootstrap else "Always", "nodeSelector": {"kubernetes.io/os": "linux"},
            "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                                "seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [container], "volumes": volumes}
    if role == "api":
        spec["affinity"] = {"podAntiAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [
            {"weight": 100, "podAffinityTerm": {"topologyKey": "kubernetes.io/hostname",
                                              "labelSelector": {"matchLabels": labels("api")}}}]}}
    return spec


def policies(cfg):
    def net(name, role, types, **rules):
        selector = {"matchLabels": labels(role)} if role else {}
        return obj(cfg, "networking.k8s.io/v1", "NetworkPolicy", PREFIX + "-" + name,
                   spec={"podSelector": selector, "policyTypes": types, **rules})
    dns = {"to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
                   "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}}],
           "ports": [{"protocol": "TCP", "port": 53}, {"protocol": "UDP", "port": 53}]}
    db = {"to": [{"ipBlock": {"cidr": v}} for v in cfg["database_cidrs"]],
          "ports": [{"protocol": "TCP", "port": cfg["database_port"]}]}
    engine = {"to": [{"podSelector": {"matchLabels": labels("api")}}],
              "ports": [{"protocol": "TCP", "port": 8085}]}
    apiserver = {"to": [{"ipBlock": {"cidr": v}} for v in cfg["kube_api_cidrs"]],
                 "ports": [{"protocol": "TCP", "port": p} for p in cfg["kube_api_ports"]]}
    peers = [{"podSelector": {"matchLabels": labels(role)}} for role in ("module", "operator")]
    peers += [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": ns}}}
              for ns in cfg["ingress_namespaces"]]
    return [net("deny", None, ["Ingress", "Egress"], ingress=[], egress=[]),
            net("api-egress", "api", ["Egress"], egress=[dns, db]),
            net("bootstrap-egress", "bootstrap", ["Egress"], egress=[dns, db]),
            net("operator-egress", "operator", ["Egress"], egress=[dns, engine, apiserver]),
            net("module-egress", "module", ["Egress"], egress=[dns, engine]),
            net("api-ingress", "api", ["Ingress"], ingress=[{"from": peers,
                                                              "ports": [{"protocol": "TCP", "port": 8085}]}])]


def render(raw, phase="deploy"):
    cfg = validate(raw)
    ns = obj(cfg, "v1", "Namespace", cfg["namespace"], False)
    ns["metadata"]["labels"].update({"pod-security.kubernetes.io/enforce": "restricted",
                                     "pod-security.kubernetes.io/audit": "restricted",
                                     "pod-security.kubernetes.io/warn": "restricted"})
    items = [ns]
    if phase == "namespace":
        return {"apiVersion": "v1", "kind": "List", "items": items}
    for account in (PREFIX + "-api", PREFIX + "-operator", SA):
        items.append(obj(cfg, "v1", "ServiceAccount", account, automountServiceAccountToken=False))
    items += policies(cfg)
    if phase == "game":
        require(cfg["game_enabled"], "GAME_NOT_ENABLED")
        spec = pod(cfg, "bootstrap", bootstrap=True)
        spec["containers"][0]["args"] = ["init-game"]
        items.append(obj(cfg, "batch/v1", "Job", PREFIX + "-game-migration",
                         spec={"backoffLimit": 0, "activeDeadlineSeconds": 180,
                               "template": {"metadata": {"labels": labels("bootstrap")}, "spec": spec}}))
    elif phase == "bootstrap":
        items.append(obj(cfg, "batch/v1", "Job", PREFIX + "-bootstrap",
                         spec={"backoffLimit": 0, "activeDeadlineSeconds": 180,
                               "template": {"metadata": {"labels": labels("bootstrap")},
                                            "spec": pod(cfg, "bootstrap", bootstrap=True)}}))
    else:
        require(phase == "deploy")
        items.append(crd(cfg))
        # Narrow namespaced role. Deployment creation is powerful, hence the
        # dedicated trusted namespace and restricted admission, not an admin SA.
        items.append(obj(cfg, "rbac.authorization.k8s.io/v1", "Role", PREFIX + "-operator", rules=[
            {"apiGroups": [GROUP], "resources": [PLURAL], "verbs": ["get", "list"]},
            {"apiGroups": [GROUP], "resources": [PLURAL + "/status"], "verbs": ["get", "patch"]},
            {"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["get", "list", "create", "patch", "delete"]}]))
        items.append(obj(cfg, "rbac.authorization.k8s.io/v1", "RoleBinding", PREFIX + "-operator",
                         roleRef={"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": PREFIX + "-operator"},
                         subjects=[{"kind": "ServiceAccount", "name": PREFIX + "-operator", "namespace": cfg["namespace"]}]))
        items.append(obj(cfg, "v1", "ResourceQuota", PREFIX, spec={"hard": {
            "count/deployments.apps": "140", "pods": "160", "requests.cpu": "16",
            "requests.memory": "16Gi", "limits.cpu": "160", "limits.memory": "80Gi",
            "requests.ephemeral-storage": "16Gi", "limits.ephemeral-storage": "40Gi"}}))
        for role, replicas in (("api", 2), ("operator", 1)):
            items.append(obj(cfg, "apps/v1", "Deployment", PREFIX + "-" + role,
                         spec={"replicas": replicas, "selector": {"matchLabels": labels(role)},
                               "strategy": {"type": "Recreate" if role == "operator" else "RollingUpdate"},
                               "template": {"metadata": {"labels": labels(role)}, "spec": pod(cfg, role)}}))
        items.append(obj(cfg, "policy/v1", "PodDisruptionBudget", PREFIX + "-api",
                         spec={"minAvailable": 1, "selector": {"matchLabels": labels("api")}}))
        items.append(obj(cfg, "v1", "Service", PREFIX + "-api", spec={"type": "ClusterIP",
                         "selector": labels("api"), "ports": [{"name": "http", "port": 8085, "targetPort": "http"}]}))
    return {"apiVersion": "v1", "kind": "List", "items": items}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--phase", choices=("namespace", "bootstrap", "game", "deploy"), default="deploy")
    args = parser.parse_args()
    try:
        print(json.dumps(render(json.loads(args.config.read_text(encoding="utf-8")), args.phase), indent=2))
    except (OSError, ValueError, TypeError, KeyError):
        parser.exit(2, "invalid temporal twin deployment configuration\n")


if __name__ == "__main__":
    main()
