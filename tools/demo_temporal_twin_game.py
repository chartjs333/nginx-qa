"""Start a local, isolated game for one synthetic person (no native authority).

For the real native-review and Kubernetes qualifications use Temporal Twin CI.
This lab accepts observations and queues corrections but cannot fake reviews.
"""
import argparse
import hashlib
import json
from pathlib import Path
import secrets
import uuid

from nginx_qa.temporal_twin import Store
from nginx_qa.temporal_twin_game import Game
from nginx_qa.temporal_twin_http import Policy, create_app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--port", type=int, default=8085)
    args = parser.parse_args()
    root = args.directory.resolve()
    root.mkdir(mode=0o700, exist_ok=False)
    twin = "synthetic-person"
    identity = str(uuid.uuid4())
    store = Store(identity=identity, sqlite_path=root/"authority.sqlite")
    store.initialize()
    game = Game(store)
    game.initialize()
    store.create(twin, "admin", {"request_id":"initial", "time":"2000-01-01T00:00:00Z",
                 "graph":{"nodes":[{"id":"genome","kind":"organ-model","module":"genome",
                          "params":{"level":0.5,"gain":0.6}}],"edges":[]}})
    policy = {"actors":{}}
    for role in ("player","source"):
        token = secrets.token_hex(32)
        path = root/(role+".token")
        with path.open("x",encoding="ascii") as f:
            f.write(token)
        path.chmod(0o600)
        policy["actors"][role] = {"sha256":hashlib.sha256(token.encode()).hexdigest(),"role":role,
                                   "twins":[twin],"enabled":True,
                                   **({"scope":{"genome":["progress"]}} if role=="source" else {})}
    (root/"authority-id").write_text(identity,encoding="ascii")
    (root/"policy.json").write_text(json.dumps(policy),encoding="utf-8")
    print("Local game: http://127.0.0.1:"+str(args.port)+"/game")
    print("Use the local player.token and source.token files, then open the Development tab.")
    print("The first cell and stage plan are available. Advancement waits for the existing native review authority.")
    import uvicorn
    uvicorn.run(create_app(store,lambda:Policy(policy),game),host="127.0.0.1",port=args.port,access_log=False)


if __name__ == "__main__":
    main()
