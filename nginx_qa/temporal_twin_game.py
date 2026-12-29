"""Game corrections and immutable scenario registry on the existing authority.

Only reviewed results may create a new simulation branch. The observed ledger
is never rewritten. The public game API cannot bind or approve a native job.
"""
from .temporal_twin import canonical, decode, digest, exact, instant, key, name, require, sha
from .temporal_twin_organs import organ_graph, simulate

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

    def propose(self, twin, actor, body):
        twin, actor = name(twin), name(actor)
        exact(body, ("request_id", "base", "time", "graph"), ("parent",))
        request, base, at = key(body["request_id"]), sha(body["base"]), instant(body["time"])
        state = organ_graph(body["graph"], at)
        canonical(body, MAX_ARTIFACT)
        fingerprint = digest(body)
        with self.store.tx(write=True) as c:
            old = c.execute("SELECT id,fingerprint FROM game_scenarios WHERE twin=? AND actor=? AND request_id=?",
                            (twin, actor, request)).fetchone()
            if old:
                require(old[1] == fingerprint, "IDEMPOTENCY_CONFLICT", 409)
                return self._row(c, twin, old[0])
            snap = self.store._snap(c, twin, base)
            require(snap["mode"] != "forecast" and at >= snap["time"], "INVALID_SCENARIO_BASE", 409)
            parent = body.get("parent")
            if parent is not None:
                previous = self._row(c, twin, parent)
                require(previous["status"] == "applied" and previous["result"]["snapshot"] == base,
                        "SCENARIO_PARENT_MISMATCH", 409)
            require(c.execute("SELECT COUNT(*) FROM game_scenarios WHERE twin=?", (twin,)).fetchone()[0]
                    < MAX_SCENARIOS, "GAME_SCENARIO_QUOTA", 409)
            proposal = {"format": 1, "synthetic": True, "base": base, "time": at,
                        "graph": body["graph"], "parent": parent, "simulation": simulate(state)}
            artifact = self._put(c, twin, proposal)
            ident = digest([twin, actor, request, artifact])
            c.execute("""INSERT INTO game_scenarios(twin,id,actor,request_id,fingerprint,artifact,status)
                         VALUES(?,?,?,?,?,?,'pending')""", (twin, ident, actor, request, fingerprint, artifact))
            return self._row(c, twin, ident)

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
            marker = {"scenario": ident, "request_sha256": record["artifact"], "graph": proposal["graph"]}
            require(record["binding"] == proof["binding"] and digest(proof["marker"]) == digest(marker),
                    "NATIVE_PROOF_MISMATCH", 409)
            if record["status"] == "applied":
                require(record["result"]["proof"] == digest(proof), "NATIVE_PROOF_CONFLICT", 409)
                return record
            require(record["status"] == "submitted", "SCENARIO_NOT_SUBMITTED", 409)
            base = self.store._snap(c, twin, proposal["base"])
            organ_graph(proposal["graph"], proposal["time"])
            # Preserve current incarnation metadata when a compatible node persists.
            from .temporal_twin import graph
            state = graph(proposal["graph"], proposal["time"], base["graph"])
            output = self._put(c, twin, simulate(state))
            proof_id = self._put(c, twin, proof)
            branch = "scenario-" + ident[:48]
            receipt = self.store._append(c, twin, branch, "simulation", base["id"], proposal["time"], state,
                        {"kind": "reviewed-scenario", "scenario": ident, "artifact": output, "proof": proof_id},
                        "scenario-" + ident, "game-controller", digest([ident, proof_id]), new_branch=True)
            result = {"snapshot": receipt["snapshot"], "branch": branch, "artifact": output, "proof": proof_id}
            c.execute("UPDATE game_scenarios SET status='applied',result=? WHERE twin=? AND id=?",
                      (canonical(result), twin, ident))
            self._select(c, twin, ident)
            return self._row(c, twin, ident)
