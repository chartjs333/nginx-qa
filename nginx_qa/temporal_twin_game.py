"""Game corrections and immutable scenario registry on the existing authority.

Only reviewed results may create a new simulation branch. The observed ledger
is never rewritten. The public game API cannot bind or approve a native job.
"""
from .temporal_twin import canonical, decode, digest, exact, instant, key, name, require, sha
from .temporal_twin_organs import organ_graph, simulate
from . import temporal_twin_development as development
from . import temporal_twin_physiology as physiology

MAX_SCENARIOS = 48
MAX_ARTIFACT = 64 * 1024
MAX_ARTIFACTS = 160
DDL = (
    """CREATE TABLE IF NOT EXISTS game_artifacts (
        twin TEXT NOT NULL REFERENCES twins(id), id TEXT NOT NULL, body TEXT NOT NULL,
        PRIMARY KEY(twin,id))""",
    """CREATE TABLE IF NOT EXISTS game_scenarios (
        twin TEXT NOT NULL REFERENCES twins(id), id TEXT NOT NULL, actor TEXT NOT NULL,
        request_id TEXT NOT NULL, fingerprint TEXT NOT NULL, artifact TEXT NOT NULL,
        status TEXT NOT NULL, binding TEXT, result TEXT, error TEXT,
        PRIMARY KEY(twin,id), UNIQUE(twin,actor,request_id),
        FOREIGN KEY(twin,artifact) REFERENCES game_artifacts(twin,id))""",
    """CREATE TABLE IF NOT EXISTS game_selection (
        twin TEXT PRIMARY KEY REFERENCES twins(id), scenario TEXT NOT NULL,
        FOREIGN KEY(twin,scenario) REFERENCES game_scenarios(twin,id))""",
)


def expected_physiology(proposal):
    """Version 1 stored reports; format 2 compact legacy-sized free graphs.

    Format 2 is pinned to reference-v1 and no adult profile, so the full
    challenge can be independently reconstructed without enlarging the
    original proposal envelope or changing its graph/artifact quota.
    """
    if "physiology" in proposal:
        return proposal["physiology"]
    if proposal.get("format") == 2:
        return physiology.evaluate(organ_graph(proposal["graph"], proposal["time"]))
    return None


def task_marker(ident, artifact, proposal):
    """Bounded synthetic task; never export the original anchor or dates."""
    value = {"scenario": ident, "request_sha256": artifact, "graph": proposal["graph"]}
    meta = proposal.get("development")
    if meta is not None:
        value["development"] = {k: meta[k] for k in ("course", "stage", "transition")}
    report = expected_physiology(proposal)
    if report is not None:
        value["physiology_challenge"] = physiology.challenge(report)
    return value


class Game:
    def __init__(self, store):
        self.store = store

    def initialize(self):
        # Explicit additive migration, identity checked by existing Store.tx.
        with self.store.tx(write=True) as c:
            for stmt in DDL:
                c.execute(stmt)

    def ready(self):
        with self.store.tx() as c:
            c.execute("SELECT id FROM game_scenarios LIMIT 0")
            c.execute("SELECT id FROM game_artifacts LIMIT 0")
            c.execute("SELECT scenario FROM game_selection LIMIT 0")

    @staticmethod
    def _put(c, twin, value):
        body = canonical(value, MAX_ARTIFACT)
        ident = digest(value)
        row = c.execute("SELECT body FROM game_artifacts WHERE twin=? AND id=?", (twin, ident)).fetchone()
        if row:
            require(row[0] == body, "ARTIFACT_INTEGRITY", 503)
        else:
            require(c.execute("SELECT COUNT(*) FROM game_artifacts WHERE twin=?", (twin,)).fetchone()[0]
                    < MAX_ARTIFACTS, "GAME_ARTIFACT_QUOTA", 409)
            c.execute("INSERT INTO game_artifacts VALUES(?,?,?)", (twin, ident, body))
        return ident

    @staticmethod
    def _get(c, twin, ident):
        row = c.execute("SELECT body FROM game_artifacts WHERE twin=? AND id=?", (name(twin), sha(ident))).fetchone()
        require(row, "ARTIFACT_NOT_FOUND", 404)
        value = decode(row[0], MAX_ARTIFACT)
        require(digest(value) == ident, "ARTIFACT_INTEGRITY", 503)
        return value

    def artifact(self, twin, ident):
        with self.store.tx() as c:
            return self._get(c, twin, ident)

    @staticmethod
    def _row(c, twin, ident):
        row = c.execute("""SELECT id,actor,artifact,status,binding,result,error FROM game_scenarios
                           WHERE twin=? AND id=?""", (name(twin), sha(ident))).fetchone()
        require(row, "SCENARIO_NOT_FOUND", 404)
        return {"id": row[0], "actor": row[1], "artifact": row[2], "status": row[3],
                "binding": decode(row[4]) if row[4] else None,
                "result": decode(row[5]) if row[5] else None, "error": row[6]}

    def get(self, twin, ident):
        with self.store.tx() as c:
            info = self._row(c, twin, ident)
            return {**info, "proposal": self._get(c, twin, info["artifact"])}

    def list(self, twin):
        with self.store.tx() as c:
            return [self._row(c, twin, row[0]) for row in c.execute(
                "SELECT id FROM game_scenarios WHERE twin=? ORDER BY id LIMIT ?", (name(twin), MAX_SCENARIOS))]

    def public_list(self, twin):
        with self.store.tx() as c:
            result = []
            for ident, artifact in c.execute("SELECT id,artifact FROM game_scenarios WHERE twin=? ORDER BY id LIMIT ?",
                                             (name(twin), MAX_SCENARIOS)):
                row = self._row(c, twin, ident)
                public = {k: row[k] for k in ("id", "artifact", "status", "result", "error")}
                meta = self._get(c, twin, artifact).get("development")
                if meta:
                    public["development"] = {k: meta[k] for k in ("course", "stage", "transition")}
                result.append(public)
            return result

    @staticmethod
    def _select(c, twin, ident):
        c.execute("""INSERT INTO game_selection(twin,scenario) VALUES(?,?)
                     ON CONFLICT(twin) DO UPDATE SET scenario=excluded.scenario""", (twin, ident))

    def select(self, twin, ident):
        with self.store.tx(write=True) as c:
            row = self._row(c, twin, ident)
            require(row["status"] == "applied", "SCENARIO_NOT_APPLIED", 409)
            self._select(c, twin, ident)
            return row["result"]

    def plan(self, twin):
        with self.store.tx() as c:
            selected = c.execute("SELECT scenario FROM game_selection WHERE twin=?", (name(twin),)).fetchone()
            require(selected, "NO_REVIEWED_SCENARIO", 404)
            row = self._row(c, twin, selected[0])
            require(row["status"] == "applied", "SCENARIO_NOT_APPLIED", 409)
            snap = self.store._snap(c, twin, row["result"]["snapshot"])
            require(snap["mode"] == "simulation", "INVALID_SCENARIO_BASE", 409)
            return {"snapshot": snap["id"], "twin": twin, "branch": "game", "mode": "simulation",
                    "time": snap["time"], "nodes": [{"id": k, "module": v["module"]}
                                                   for k, v in sorted(snap["graph"]["nodes"].items())]}

    def permits_projection(self, twin, snapshot):
        return any(row["status"] == "applied" and row["result"]["snapshot"] == snapshot for row in self.list(twin))

    def _development_context(self, c, twin, snap):
        meta = snap["change"].get("development")
        if meta is None:
            return (snap, 0) if development.root(snap) else None
        exact(meta, ("course", "origin", "stage", "transition"))
        require(meta["course"] == development.COURSE and meta["stage"] in development.INDEX
                and meta["transition"] in ("advance", "correction") and snap["mode"] == "simulation",
                "DEVELOPMENT_PROVENANCE_INVALID", 409)
        origin = self.store._snap(c, twin, meta["origin"])
        index = development.INDEX[meta["stage"]]
        require(development.root(origin) and development.matches(snap["graph"], index)
                and snap["time"] >= development.time_for(origin, index), "DEVELOPMENT_PROVENANCE_INVALID", 409)
        row = self._row(c, twin, snap["change"]["scenario"])
        require(row["status"] == "applied" and row["result"]["snapshot"] == snap["id"]
                and self._get(c, twin, row["artifact"]).get("development") == meta,
                "DEVELOPMENT_PROVENANCE_INVALID", 409)
        return origin, index

    def _correction_metadata(self, c, twin, snap, state, at, parent):
        context = self._development_context(c, twin, snap)
        if context is None:
            return None
        origin, index = context
        if not development.matches(state, index):
            return None  # free sandbox branch, not a certified course stage
        if index+1 < len(development.STAGES) and at >= development.time_for(origin, index+1):
            return None
        if snap["mode"] == "simulation" and parent != snap["change"].get("scenario"):
            return None
        return development.metadata(origin["id"], development.STAGES[index][0], "correction")

    def _existing_request(self, c, twin, actor, request, fingerprint):
        old = c.execute("SELECT id,fingerprint FROM game_scenarios WHERE twin=? AND actor=? AND request_id=?",
                        (twin, actor, request)).fetchone()
        if old:
            require(old[1] == fingerprint, "IDEMPOTENCY_CONFLICT", 409)
            return self._row(c, twin, old[0])

    def _insert_proposal(self, c, twin, actor, request, fingerprint, body, at, state, meta=None):
        require(c.execute("SELECT COUNT(*) FROM game_scenarios WHERE twin=?", (twin,)).fetchone()[0]
                < MAX_SCENARIOS, "GAME_SCENARIO_QUOTA", 409)
        proposal = {"format": 1, "synthetic": True, "base": body["base"], "time": at,
                    "graph": body["graph"], "parent": body.get("parent"), "simulation": simulate(state)}
        if meta is not None:
            proposal["development"] = meta
        stage = meta["stage"] if meta else None
        proposal["physiology"] = physiology.evaluate(state, stage, body.get("physiology_profile"),
            version=physiology.CURRENT_VERSION if stage else physiology.VERSION)
        if stage is None and len(canonical(proposal)) > MAX_ARTIFACT:
            # New proposal, same-sized envelope as a legacy free graph.
            # The format marks the mandatory derived native challenge.
            del proposal["physiology"]
            proposal["format"] = 2
        artifact = self._put(c, twin, proposal)
        ident = digest([twin, actor, request, artifact])
        c.execute("""INSERT INTO game_scenarios(twin,id,actor,request_id,fingerprint,artifact,status)
                     VALUES(?,?,?,?,?,?,'pending')""", (twin, ident, actor, request, fingerprint, artifact))
        return self._row(c, twin, ident)

    def _stage_requests(self, c, twin, base):
        rows = []
        for ident, artifact in c.execute("SELECT id,artifact FROM game_scenarios WHERE twin=? ORDER BY id",
                                         (twin,)):
            proposal = self._get(c, twin, artifact)
            if proposal["base"] == base and proposal.get("development", {}).get("transition") == "advance":
                rows.append(self._row(c, twin, ident))
        return rows

    def propose(self, twin, actor, body):
        twin, actor = name(twin), name(actor)
        exact(body, ("request_id", "base", "time", "graph"), ("parent", "physiology_profile"))
        request, base, at = key(body["request_id"]), sha(body["base"]), instant(body["time"])
        state = organ_graph(body["graph"], at)
        canonical(body, MAX_ARTIFACT)
        fingerprint = digest(body)
        with self.store.tx(write=True) as c:
            old = self._existing_request(c, twin, actor, request, fingerprint)
            if old:
                return old
            snap = self.store._snap(c, twin, base)
            require(snap["mode"] != "forecast" and at >= snap["time"], "INVALID_SCENARIO_BASE", 409)
            parent = body.get("parent")
            if parent is not None:
                previous = self._row(c, twin, parent)
                require(previous["status"] == "applied" and previous["result"]["snapshot"] == base,
                        "SCENARIO_PARENT_MISMATCH", 409)
            meta = self._correction_metadata(c, twin, snap, state, at, parent)
            if "physiology_profile" in body:
                require(meta is not None and meta["stage"] == "adult" and body["physiology_profile"] in physiology.PROFILES,
                        "INVALID_PHYSIOLOGY_PROFILE", 409)
            elif meta and meta["stage"] == "adult" and snap["mode"] == "simulation":
                # A correction retains the parent reference experiment unless
                # the player explicitly chooses a new fictional profile.
                previous = self._get(c, twin, snap["change"]["artifact"]).get("physiology")
                if previous:
                    body = {**body, "physiology_profile": previous["profile"]}
            return self._insert_proposal(c, twin, actor, request, fingerprint, body, at, state, meta)

    def propose_development(self, twin, actor, body):
        # The client supplies neither topology, time nor a privileged stage tag.
        twin, actor = name(twin), name(actor)
        exact(body, ("request_id", "base"))
        request, base = key(body["request_id"]), sha(body["base"])
        fingerprint = digest(["development", body])
        with self.store.tx(write=True) as c:
            old = self._existing_request(c, twin, actor, request, fingerprint)
            if old:
                return old
            snap = self.store._snap(c, twin, base)
            context = self._development_context(c, twin, snap)
            require(context is not None, "DEVELOPMENT_BASE_REQUIRED", 409)
            origin, index = context
            at, graph, meta = development.transition(snap, origin, index)
            require(not any(r["status"] != "blocked" for r in self._stage_requests(c, twin, base)),
                    "DEVELOPMENT_ALREADY_REQUESTED", 409)
            parent = snap["change"]["scenario"] if snap["mode"] == "simulation" else None
            generated = {"base": base, "time": at, "graph": graph, "parent": parent}
            return self._insert_proposal(c, twin, actor, request, fingerprint, generated, at,
                                         organ_graph(graph, at), meta)

    def development_info(self, twin, ident):
        twin, ident = name(twin), sha(ident)
        with self.store.tx() as c:
            snap = self.store._snap(c, twin, ident)
            info = {"course": development.COURSE, "synthetic": True, "validated": False,
                    "stages": development.stages(), "current": None, "lineage": [], "next": None}
            context = self._development_context(c, twin, snap)
            if context is None:
                return info
            origin, index = context
            info["current"] = development.describe(index)
            info["origin"] = origin["id"]
            # Follow only the chosen immutable ancestry (including corrections).
            # Other scenarios remain available via the ordinary game history.
            seen = set()
            cursor = snap
            for _ in range(MAX_SCENARIOS+1):
                stage = cursor["change"].get("development", {}).get("stage", "cell")
                if stage not in seen:
                    info["lineage"].append({"stage": stage, "snapshot": cursor["id"], "time": cursor["time"]})
                    seen.add(stage)
                if cursor["id"] == origin["id"]:
                    break
                require(cursor["parent"], "DEVELOPMENT_PROVENANCE_INVALID", 409)
                cursor = self.store._snap(c, twin, cursor["parent"])
            else:
                require(False, "DEVELOPMENT_PROVENANCE_INVALID", 409)
            info["lineage"].reverse()
            require([row["stage"] for row in info["lineage"]] == [s[0] for s in development.STAGES[:index+1]],
                    "DEVELOPMENT_PROVENANCE_INVALID", 409)
            if index+1 < len(development.STAGES):
                following = {**development.describe(index+1), **development.difference(index),
                             "time": development.time_for(origin, index+1), "status": "ready"}
                existing = self._stage_requests(c, twin, ident)
                live = next((r for r in existing if r["status"] != "blocked"), None)
                row = live or (existing[-1] if existing else None)
                if row:
                    following.update(status=row["status"], scenario=row["id"], result=row["result"], error=row["error"])
                info["next"] = following
            return info

    def physiology_for_snapshot(self, twin, ident, node=None):
        """Read stored reviewed physiology; old snapshots are explicit previews.

        No observations are passed to the reference calculation or exported.
        Module readers receive only the authorised node, not the full report.
        """
        with self.store.tx() as c:
            snap = self.store._snap(c, twin, ident)
            report = None
            provenance = "reference-preview"
            if snap["change"].get("kind") == "reviewed-scenario":
                row = self._row(c, twin, snap["change"]["scenario"])
                require(row["status"] == "applied" and row["result"]["snapshot"] == ident
                        and row["result"]["artifact"] == snap["change"]["artifact"], "PHYSIOLOGY_ARTIFACT_MISMATCH", 409)
                report = self._get(c, twin, row["result"]["artifact"]).get("physiology")
                if report is not None:
                    provenance = "reviewed-artifact"
            if report is None:
                context = self._development_context(c, twin, snap)
                stage = development.STAGES[context[1]][0] if context else None
                # No numerical reference values for a legacy adult snapshot:
                # the user must create a new reviewed experiment to get them.
                report = physiology.evaluate(snap["graph"], stage if stage != "adult" else None,
                    version=physiology.CURRENT_VERSION if stage and stage != "adult" else physiology.VERSION)
            data = physiology.local_report(report, node) if node is not None else report
            return {**data, "provenance": provenance}

    def bind(self, twin, ident, binding):
        exact(binding, ("project", "sprint", "intake", "source_commit"))
        for value in binding.values():
            key(value)
        with self.store.tx(write=True) as c:
            old = self._row(c, twin, ident)
            if old["binding"] is not None:
                require(old["binding"] == binding, "NATIVE_BINDING_CONFLICT", 409)
                return old
            require(old["status"] == "pending", "SCENARIO_NOT_PENDING", 409)
            c.execute("UPDATE game_scenarios SET binding=?,status='submitted' WHERE twin=? AND id=?",
                      (canonical(binding), twin, ident))
            return self._row(c, twin, ident)

    def block(self, twin, ident, code):
        key(code)
        with self.store.tx(write=True) as c:
            old = self._row(c, twin, ident)
            if old["status"] in ("pending", "submitted"):
                c.execute("UPDATE game_scenarios SET status='blocked',error=? WHERE twin=? AND id=?",
                          (code, twin, ident))
            return self._row(c, twin, ident)

    def apply_verified(self, twin, ident, proof):
        """Internal trusted bridge only, after reading the real native ledger.

        No HTTP route invokes this method. Exact application and artifact
        publication are one transaction; a restart can replay the same proof.
        """
        exact(proof, ("binding", "result_key", "commit", "bundle", "reviewers", "marker"))
        sha(proof["bundle"])
        review = proof["reviewers"]
        require(isinstance(review, list) and len(review) == 2 and all(isinstance(x, str) for x in review)
                and len(set(review)) == 2, "REVIEW_QUORUM_REQUIRED", 409)
        with self.store.tx(write=True) as c:
            record = self._row(c, twin, ident)
            proposal = self._get(c, twin, record["artifact"])
            marker = task_marker(ident, record["artifact"], proposal)
            require(record["binding"] == proof["binding"] and digest(proof["marker"]) == digest(marker),
                    "NATIVE_PROOF_MISMATCH", 409)
            if record["status"] == "applied":
                require(record["result"]["proof"] == digest(proof), "NATIVE_PROOF_CONFLICT", 409)
                return record
            require(record["status"] == "submitted", "SCENARIO_NOT_SUBMITTED", 409)
            base = self.store._snap(c, twin, proposal["base"])
            state = organ_graph(proposal["graph"], proposal["time"])
            meta = proposal.get("development")
            if meta is not None:
                if meta.get("transition") == "advance":
                    context = self._development_context(c, twin, base)
                    require(context is not None, "DEVELOPMENT_PROVENANCE_INVALID", 409)
                    at, expected_graph, expected_meta = development.transition(base, *context)
                    require(proposal["time"] == at and proposal["graph"] == expected_graph and meta == expected_meta,
                            "DEVELOPMENT_PROVENANCE_INVALID", 409)
                else:
                    require(meta == self._correction_metadata(c, twin, base, state, proposal["time"], proposal["parent"]),
                            "DEVELOPMENT_PROVENANCE_INVALID", 409)
            # Preserve current incarnation metadata when a compatible node persists.
            from .temporal_twin import graph
            state = graph(proposal["graph"], proposal["time"], base["graph"])
            calculated = simulate(state)
            previous_report = expected_physiology(proposal)
            if previous_report is not None:
                updated = physiology.evaluate(state, meta["stage"] if meta else None, previous_report["profile"],
                                              version=previous_report["model"])
                require(updated == previous_report, "PHYSIOLOGY_ARTIFACT_MISMATCH", 409)
                calculated["physiology"] = updated
            # Older pending proposals have no physiology challenge and retain
            # their original result contract rather than retroactive approval.
            output = self._put(c, twin, calculated)
            proof_id = self._put(c, twin, proof)
            branch = "scenario-" + ident[:48]
            receipt = self.store._append(c, twin, branch, "simulation", base["id"], proposal["time"], state,
                        {"kind": "reviewed-scenario", "scenario": ident, "artifact": output, "proof": proof_id,
                         **({"development": meta} if meta is not None else {})},
                        "scenario-" + ident, "game-controller", digest([ident, proof_id]), new_branch=True)
            result = {"snapshot": receipt["snapshot"], "branch": branch, "artifact": output, "proof": proof_id}
            c.execute("UPDATE game_scenarios SET status='applied',result=? WHERE twin=? AND id=?",
                      (canonical(result), twin, ident))
            self._select(c, twin, ident)
            return self._row(c, twin, ident)
