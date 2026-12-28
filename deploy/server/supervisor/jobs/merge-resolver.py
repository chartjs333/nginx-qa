#!/usr/bin/python3
"""Conservative native merge agent for independent JSON object changes.

Never picks a side of a conflicting scalar/list, structural change, rename,
binary or unknown file. The independent merge verifier is still mandatory.
"""
import http.server
import json
import os
import re
import subprocess
import sys
import threading

MISSING=object()
MAX_BYTES=1024*1024
PATH=re.compile(rb"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*\.json\Z")


class Unresolved(ValueError):
    pass


def require(condition):
    if not condition:
        raise Unresolved("conflict requires explicit semantic resolution")


def equal(a,b):
    if type(a) is not type(b):
        return False
    if isinstance(a,dict):
        return a.keys()==b.keys() and all(equal(a[k],b[k]) for k in a)
    if isinstance(a,list):
        return len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b))
    return a==b


def merge(base,left,right):
    if equal(left,right):
        return left
    if equal(base,left):
        return right
    if equal(base,right):
        return left
    if isinstance(left,dict) and isinstance(right,dict) and (base is MISSING or isinstance(base,dict)):
        base={} if base is MISSING else base
        result={}
        for key in sorted(base.keys()|left.keys()|right.keys()):
            value=merge(base.get(key,MISSING),left.get(key,MISSING),right.get(key,MISSING))
            if value is not MISSING:
                result[key]=value
        return result
    raise Unresolved("incompatible JSON changes")


def unique_pairs(pairs):
    result={}
    for key,value in pairs:
        require(key not in result)
        result[key]=value
    return result


def unsupported(_):
    raise Unresolved("noninteger numeric JSON requires semantic resolver")


def parse(data):
    require(len(data)<=MAX_BYTES)
    return json.loads(data,object_pairs_hook=unique_pairs,parse_constant=unsupported,parse_float=unsupported)


def git(*args,allowed=(0,),data=None):
    env=dict(os.environ,GIT_CONFIG_NOSYSTEM="1",GIT_CONFIG_GLOBAL=os.devnull,
             GIT_NO_REPLACE_OBJECTS="1",GIT_ALLOW_PROTOCOL="file",GIT_TERMINAL_PROMPT="0",
             GIT_AUTHOR_NAME="nginx-qa structural resolver",GIT_AUTHOR_EMAIL="resolver@nginxqa.invalid",
             GIT_COMMITTER_NAME="nginx-qa structural resolver",GIT_COMMITTER_EMAIL="resolver@nginxqa.invalid")
    p=subprocess.run(["git","-c","core.hooksPath="+os.devnull,"-c","core.fsmonitor=false",*args],
                     input=data,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env,timeout=30)
    require(p.returncode in allowed)
    return p.stdout


def blob(oid):
    require(int(git("cat-file","-s",oid))<=MAX_BYTES)
    return parse(git("cat-file","blob",oid))


def resolve():
    parents=git("rev-list","--parents","-n","1","HEAD").split()
    require(len(parents)==3)
    left,right=(s.decode("ascii") for s in parents[1:])
    raw=git("merge-tree","--write-tree","-z",left,right,allowed=(1,))
    require(len(raw)<=MAX_BYTES)
    parts=raw.split(b"\0")
    require(parts[0]==git("rev-parse","HEAD^{tree}").strip())
    require(b"" in parts[1:])
    stages={}
    for line in parts[1:parts.index(b"",1)]:
        meta,path=line.split(b"\t",1)
        mode,oid,stage=meta.split()
        require(PATH.fullmatch(path) and all(p not in (b".",b"..",b".git") for p in path.split(b"/")))
        require(mode in (b"100644",b"100755") and stage in (b"1",b"2",b"3"))
        file=stages.setdefault(path,{})
        require(stage not in file)
        file[stage]=(mode,oid)
    require(0<len(stages)<=64)
    changes=[]
    # Compute every candidate before changing the index. Any unsupported
    # conflict leaves the tracked worktree untouched and fails the job.
    for path,entries in sorted(stages.items()):
        require(set(entries)=={b"1",b"2",b"3"} and len({m for m,_ in entries.values()})==1)
        base,l,r=(blob(entries[s][1].decode("ascii")) for s in (b"1",b"2",b"3"))
        result=merge(base,l,r)
        require(result is not MISSING)
        data=(json.dumps(result,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)+"\n").encode("utf-8")
        require(len(data)<=MAX_BYTES)
        changes.append((path.decode("ascii"),entries[b"1"][0].decode("ascii"),data))
    for path,mode,data in changes:
        oid=git("hash-object","-w","--stdin",data=data).decode("ascii").strip()
        git("update-index","--cacheinfo",mode,oid,path)
        git("checkout-index","--force","--",path)
    git("commit","-m","Resolve disjoint JSON object changes")
    git("diff-index","--quiet","HEAD","--")


def main():
    port=int(os.environ["NGINX_QA_MANAGED_PORT"])
    health=threading.Event()
    lock=threading.Lock()
    probes=0
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            nonlocal probes
            self.send_response(200 if self.path=="/health" else 404)
            self.end_headers()
            if self.path=="/health":
                with lock:
                    probes+=1
                    if probes>=4:
                        health.set()
        def log_message(self,*_):
            pass
    with http.server.ThreadingHTTPServer(("127.0.0.1",port),Handler) as server:
        thread=threading.Thread(target=server.serve_forever,daemon=True)
        thread.start()
        try:
            resolve()
            require(health.wait(45))
        finally:
            server.shutdown()


if __name__=="__main__":
    try:
        main()
    except (Unresolved, OSError, ValueError, KeyError, subprocess.SubprocessError, RecursionError):
        print("Merge resolver: unresolved or unsupported conflict; no approval",file=sys.stderr)
        sys.exit(1)
