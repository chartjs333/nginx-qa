"""Opt-in, synthetic Git conflict qualification using the genuine Responses API.

Only the fixture below is transmitted. No repository material, credentials in
prompts, generated code execution, or external Git publication.
"""
import ast
import os
from pathlib import Path
import sys
import tempfile

from nginx_qa import managed_v3_ai as ai
from nginx_qa.managed_git_safety import git, git_env
from nginx_qa.managed_runtime_v3 import RuntimeStore
from nginx_qa.managed_v3_integration import conflict_seed
from nginx_qa.managed_v3_publication import install_bundle, bundle_repo

ENDPOINT="https://api.openai.com/v1/responses"


def qualify(model,key):
    if not ai.MODEL.fullmatch(model) or not key:
        raise ValueError("AI model and API key required")
    with tempfile.TemporaryDirectory(prefix="managed-ai-qualification-") as tmp:
        root=Path(tmp)
        store=RuntimeStore(root/"state",root/"artifacts")
        repo=root/"repo";repo.mkdir()
        env=dict(git_env(),GIT_AUTHOR_NAME="QA",GIT_AUTHOR_EMAIL="qa@example.invalid",
                 GIT_COMMITTER_NAME="QA",GIT_COMMITTER_EMAIL="qa@example.invalid")
        git(repo,"init","--initial-branch=base","--template=")
        path=repo/"settings.py"
        path.write_text('CONFIG = {"timeout": 10, "retries": 1}\n',encoding="utf-8")
        git(repo,"add",".");git(repo,"commit","-m","base",env=env)
        base=git(repo,"rev-parse","HEAD").stdout.decode().strip()
        inputs=[]
        for side,content in (("left",'CONFIG = {"timeout": 30, "retries": 1}\n'),
                             ("right",'CONFIG = {"timeout": 10, "retries": 3}\n')):
            git(repo,"checkout","-B",side,base)
            path.write_text(content,encoding="utf-8")
            git(repo,"add",".");git(repo,"commit","-m",side,env=env)
            bundle=root/(side+".bundle")
            git(repo,"bundle","create",str(bundle),"HEAD")
            inputs.append(install_bundle(store,bundle))
        artifact,head=conflict_seed(store,inputs)
        gate={"id":"synthetic-real-llm","artifact":artifact,"head":head,"seed":head,
              "parents":[h for _,h in inputs]}
        policy={"model":model,"max_repair_cycles":2,"timeout_seconds":120}
        for round_ in range(3):
            gate["repair_cycle"]=round_
            request=ai.begin(gate,policy,reason="CONFLICT" if round_==0 else "REVIEW_REJECTED",
                feedback="" if round_==0 else "Preserve timeout=30 and retries=3. Add the exact comment # Qualification: both parent settings retained. Only the CONFIG literal assignment and a comment are allowed.")
            with bundle_repo(store.artifacts/(gate["artifact"]+".bundle"),head=gate["head"],scratch=store.scratch) as (bare,_):
                data=ai.context(bare,request)
            response=ai.model_call(request,data,ENDPOINT,key)
            artifact,head=ai.apply(store,gate,response)
            with bundle_repo(store.artifacts/(artifact+".bundle"),head=head,scratch=store.scratch) as (bare,_):
                assert git(bare,"rev-list","--parents","-n","1",head).stdout.decode().split()==[head,*gate["parents"]]
                proposed=git(bare,"show",head+":settings.py").stdout.decode("utf-8")
                tree=ast.parse(proposed)
                valid=(len(tree.body)==1 and isinstance(tree.body[0],ast.Assign)
                       and len(tree.body[0].targets)==1 and isinstance(tree.body[0].targets[0],ast.Name)
                       and tree.body[0].targets[0].id=="CONFIG")
                if valid:
                    try:
                        valid=ast.literal_eval(tree.body[0].value)=={"timeout":30,"retries":3}
                    except (ValueError,TypeError):
                        valid=False
                # First candidate deliberately receives a human-style correction,
                # even when valid, to qualify the bounded real-API repair loop.
                if round_>0 and valid and "# Qualification: both parent settings retained." in proposed.splitlines():
                    return {"status":"passed","real_llm":True,"calls":round_+1,"verified_parents":2}
            gate.update(artifact=artifact,head=head)
        raise ValueError("synthetic merge did not satisfy independent verifier")


def main():
    import json
    try:
        print(json.dumps(qualify(os.environ.get("NGINX_QA_AI_MODEL",""),os.environ.get("OPENAI_API_KEY",""))))
    except Exception:
        # API error bodies may contain sensitive details; don't log them.
        print("Real LLM qualification failed; check model, credentials, connectivity and verifier.",file=sys.stderr)
        return 1
    return 0


if __name__=="__main__":
    sys.exit(main())
