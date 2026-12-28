"""Authenticated cluster operator web, API and Telegram ingress.

This service is deliberately not mounted in the agent-only NGINX gateway.
A separate loopback port must be exposed through the operator's TLS proxy.
"""
import asyncio
from contextlib import asynccontextmanager
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import re
from urllib.parse import urlencode, quote

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response

from .git_provider import canonical_remote_from_address, FileLockTimeout
from .managed_import import ManagedImportError, _strict_json_object
from .managed_runtime_v3 import RuntimeStore, read_json, digest
from .managed_v3_agent import AgentProtocol
from .managed_v3_cluster_db import ClusterUnavailable
from .managed_v3_intake import Intake, PHONE, REQUEST_ID, error, safe_issues

MAX_BODY=1024*1024
SECURITY={"Cache-Control":"no-store","X-Content-Type-Options":"nosniff",
          "Referrer-Policy":"no-referrer","X-Frame-Options":"DENY",
          "Content-Security-Policy":"default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"}


def reply(value,status=200):
    return JSONResponse(value,status,headers=SECURITY)


async def body(request):
    if request.headers.get("content-type","").split(";",1)[0].strip().lower()!="application/json":
        raise error("INVALID_MANAGED_SPRINT_REQUEST",400)
    raw=bytearray()
    async for chunk in request.stream():
        if len(raw)+len(chunk)>MAX_BODY:
            raise error("CLUSTER_INTAKE_BODY_TOO_LARGE",413)
        raw.extend(chunk)
    try:
        result=_strict_json_object(bytes(raw))
        json.dumps(result,ensure_ascii=False).encode("utf-8",errors="strict")
        return result
    except (ValueError,RecursionError):
        raise error("INVALID_MANAGED_SPRINT_REQUEST",400) from None


def operator(intake,project,request):
    values=request.headers.getlist("authorization")
    if len(values)!=1 or not values[0].startswith("Bearer "):
        raise error("CLUSTER_INTAKE_AUTH_REQUIRED",401)
    intake.authorize(project,values[0][7:])


def descriptor(intake,payload,project=None):
    """Allow canonical start request, explicit project wrapper, or managed_git
    candidate. Do not interpret arbitrary legacy JSON as a managed manifest.
    """
    if not isinstance(payload,dict):
        raise error("INVALID_MANAGED_SPRINT_REQUEST",400)
    value=dict(payload)
    refs=[value.pop(k) for k in ("project_id","project_phone") if k in value]
    if any(not isinstance(p,str) or not PHONE.fullmatch(p) for p in refs) or len(set(refs))>1:
        raise error("CLUSTER_PROJECT_REFERENCE_CONFLICT",400)
    if refs and project is not None and refs[0]!=project:
        raise error("CLUSTER_PROJECT_REFERENCE_CONFLICT",409)
    project=project or (refs[0] if refs else None)
    repository=value.pop("git_address",None)
    if repository is not None:
        canonical=canonical_remote_from_address(repository)
        matches=[key for key,cfg in intake.policy["projects"].items() if any(
                    repo["canonical_remote"]==canonical for repo in cfg["repositories"].values())]
        if not canonical or (project not in matches if project is not None else len(matches)!=1):
            raise error("CLUSTER_PROJECT_REFERENCE_CONFLICT",409)
        project=project or matches[0]
    if project is None:
        raise error("CLUSTER_PROJECT_REFERENCE_REQUIRED",400)
    manifest=value.pop("manifest",None)
    manifest_hash=None
    if manifest is not None:
        if not isinstance(manifest,dict) or manifest.get("sprint_type")!="managed_workspace_v1":
            raise error("MANAGED_GIT_START_REQUIRED",400)
        try:
            manifest_hash=digest(manifest)
        except (ValueError,RecursionError):
            raise error("INVALID_MANAGED_SPRINT_REQUEST",400) from None
    if set(value)=={"request"}:
        value=value["request"]
    elif set(value)=={"kind","request"} and value["kind"]=="managed_git":
        value=value["request"]
    elif set(value)=={"candidate"} and isinstance(value["candidate"],dict) and set(value["candidate"])=={"kind","request"} and value["candidate"]["kind"]=="managed_git":
        value=value["candidate"]["request"]
    if not isinstance(value,dict) or set(value)!={"repository_id","ref","manifest_path","idempotency_key"}:
        raise error("MANAGED_GIT_START_REQUIRED",400)
    if repository is not None:
        spec=intake.project(project)["repositories"].get(value["repository_id"]) if isinstance(value["repository_id"],str) else None
        if not spec or spec["canonical_remote"]!=canonical:
            raise error("CLUSTER_PROJECT_REFERENCE_CONFLICT",409)
    return project,value,manifest_hash


class Telegram:
    def __init__(self,config):
        self.config=config

    def verify(self,request):
        if not self.config:
            raise error("CLUSTER_TELEGRAM_NOT_CONFIGURED",503)
        values=request.headers.getlist("x-telegram-bot-api-secret-token")
        if len(values)!=1 or not hmac.compare_digest(hashlib.sha256(values[0].encode()).hexdigest(),self.config["webhook_sha256"]):
            raise error("CLUSTER_TELEGRAM_FORBIDDEN",403)

    def token(self):
        path=Path(self.config["bot_token_file"])
        if path.is_symlink() or not path.is_file() or path.stat().st_size>1024:
            raise error("CLUSTER_TELEGRAM_NOT_CONFIGURED",503)
        token=path.read_text(encoding="ascii").strip()
        if not re.fullmatch(r"[0-9]{3,20}:[A-Za-z0-9_-]{20,128}",token):
            raise error("CLUSTER_TELEGRAM_NOT_CONFIGURED",503)
        return token

    @staticmethod
    def _call(path,fields=None):
        # Fixed HTTPS origin with certificate verification. Never follow a
        # redirect or reflect the bot token/response body in diagnostics.
        connection=http.client.HTTPSConnection("api.telegram.org",timeout=30)
        try:
            if fields is None:
                connection.request("GET",path)
            else:
                connection.request("POST",path,urlencode(fields),{"Content-Type":"application/x-www-form-urlencoded"})
            response=connection.getresponse()
            raw=response.read(MAX_BODY+1)
            if response.status!=200 or len(raw)>MAX_BODY:
                raise error("CLUSTER_TELEGRAM_TRANSPORT_FAILED",503)
            return raw
        except (OSError,http.client.HTTPException):
            raise error("CLUSTER_TELEGRAM_TRANSPORT_FAILED",503) from None
        finally:
            connection.close()

    def _api(self,method,fields):
        raw=self._call("/bot"+self.token()+"/"+method,fields)
        try:
            value=_strict_json_object(raw)
            if value.get("ok") is not True:
                raise ValueError
            return value.get("result")
        except ValueError:
            raise error("CLUSTER_TELEGRAM_TRANSPORT_FAILED",503) from None

    def download(self,document):
        if not isinstance(document,dict) or not isinstance(document.get("file_name"),str) or not document["file_name"].lower().endswith(".json") or not isinstance(document.get("file_id"),str):
            raise error("CLUSTER_TELEGRAM_JSON_REQUIRED",400)
        if type(document.get("file_size")) is int and document["file_size"]>MAX_BODY:
            raise error("CLUSTER_INTAKE_BODY_TOO_LARGE",413)
        result=self._api("getFile",{"file_id":document["file_id"]})
        path=result.get("file_path") if isinstance(result,dict) else None
        if not isinstance(path,str) or not re.fullmatch(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*",path) or any(p in (".","..") for p in path.split("/")):
            raise error("CLUSTER_TELEGRAM_TRANSPORT_FAILED",503)
        return self._call("/file/bot"+self.token()+"/"+quote(path,safe="/"))

    def send(self,chat,text):
        self._api("sendMessage",{"chat_id":str(chat),"text":text})


def create_app(intake,telegram=None):
    @asynccontextmanager
    async def lifespan(app):
        stop=asyncio.Event()
        async def reconcile():
            while not stop.is_set():
                try:
                    await asyncio.to_thread(intake.recover_once)
                except (ClusterUnavailable,FileLockTimeout,ValueError,RuntimeError,OSError):
                    # No local fallback or credential-bearing traceback.
                    # Health and the durable receipt expose authority state.
                    pass
                try:
                    await asyncio.wait_for(stop.wait(),timeout=5)
                except TimeoutError:
                    pass
        task=asyncio.create_task(reconcile())
        try:
            yield
        finally:
            stop.set()
            await task
    app=FastAPI(docs_url=None,redoc_url=None,openapi_url=None,lifespan=lifespan)
    telegram=telegram or Telegram(intake.policy.get("telegram"))

    @app.exception_handler(ManagedImportError)
    async def managed_error(request,exc):
        # Transport public contract exposes stable codes only; the full v2
        # preflight envelope may contain private local paths.
        detail={"error":exc.code,"correlation_id":exc.envelope["detail"]["correlation_id"],
                "phase":exc.envelope["detail"].get("phase","VALIDATE")}
        issues=safe_issues(exc)
        if issues:
            detail["issues"]=issues
        return reply({"detail":detail},exc.http_status)

    @app.exception_handler(ClusterUnavailable)
    @app.exception_handler(FileLockTimeout)
    async def unavailable(request,exc):
        return reply({"detail":{"error":"MANAGED_CLUSTER_UNAVAILABLE"}},503)

    @app.get("/healthz")
    async def health():
        def check():
            with intake.store.connect() as c:
                c.execute("SELECT id FROM v3_intake_requests LIMIT 0")
        try:
            await asyncio.to_thread(check)
            return reply({"ready":True})
        except (ClusterUnavailable,ValueError,RuntimeError,OSError):
            return reply({"ready":False},503)

    @app.post("/api/v1/projects/{project}/sprints/start-from-git")
    @app.post("/api/v1/projects/{project}/agents/import")
    @app.post("/api/v1/projects/{project}/actors/import")
    async def start(project:str,request:Request):
        operator(intake,project,request)
        _,payload,manifest_hash=descriptor(intake,await body(request),project)
        staged=await asyncio.to_thread(intake.stage,project,payload,manifest_hash=manifest_hash)
        result=await asyncio.to_thread(intake.activate,project,staged["id"])
        return reply(result.response,result.http_status)

    @app.post("/api/v1/projects/{project}/pending-sprints")
    async def stage(project:str,request:Request):
        operator(intake,project,request)
        _,payload,manifest_hash=descriptor(intake,await body(request),project)
        result=await asyncio.to_thread(intake.stage,project,payload,manifest_hash=manifest_hash,source="web" if request.headers.get("x-nginx-qa-intake") == "web" else "api")
        return reply(result,200 if result["deduplicated"] else 201)

    @app.get("/api/v1/projects/{project}/pending-sprints")
    async def list_pending(project:str,request:Request):
        operator(intake,project,request)
        return reply({"sprints":await asyncio.to_thread(intake.list,project)})

    @app.get("/api/v1/projects/{project}/pending-sprints/{ident}")
    async def detail(project:str,ident:str,request:Request):
        operator(intake,project,request)
        return reply(await asyncio.to_thread(intake.detail,project,ident))

    @app.post("/api/v1/projects/{project}/pending-sprints/{ident}/start")
    async def activate(project:str,ident:str,request:Request):
        operator(intake,project,request)
        result=await asyncio.to_thread(intake.activate,project,ident)
        return reply(result.response,result.http_status)

    @app.get("/api/v1/projects/{project}/sprints")
    async def history(project:str,request:Request):
        operator(intake,project,request)
        def items():
            with intake.store.connect() as c:
                return [{"id":r["sprint"],"status":json.loads(r["state_json"])["legacy_status"]} for r in c.execute(
                    "SELECT sprint,state_json FROM sprints WHERE project=? ORDER BY sprint LIMIT 512",(project,))]
        return reply({"sprints":await asyncio.to_thread(items)})

    @app.post("/api/v1/telegram/agents/sequential")
    @app.post("/api/v1/telegram/agents/parallel")
    @app.post("/api/v1/telegram/agents")
    @app.post("/api/v1/telegram/actors")
    async def telegram_update(request:Request):
        telegram.verify(request)
        update=await body(request)
        message=update.get("message")
        if not isinstance(message,dict) or type(update.get("update_id")) is not int:
            raise error("CLUSTER_TELEGRAM_MESSAGE_REQUIRED",400)
        chat=(message.get("chat") or {}).get("id") if isinstance(message.get("chat"),dict) else None
        user=(message.get("from") or {}).get("id") if isinstance(message.get("from"),dict) else None
        if type(chat) is not int or type(user) is not int or not any({"chat_id":chat,"user_id":user} in cfg.get("telegram_senders",[]) for cfg in intake.policy["projects"].values()):
            raise error("CLUSTER_INTAKE_FORBIDDEN",403)
        text=message.get("text")
        if isinstance(text,str) and text.startswith("/start_sprint "):
            parts=text.split()
            if len(parts)!=3 or not PHONE.fullmatch(parts[1]) or not REQUEST_ID.fullmatch(parts[2]):
                raise error("CLUSTER_TELEGRAM_COMMAND_INVALID",400)
            project,ident=parts[1:]
            intake.telegram_authorize(project,chat,user)
            await asyncio.to_thread(intake.bind_telegram_start,project,ident,digest(["telegram",update["update_id"]]))
            result=await asyncio.to_thread(intake.activate,project,ident)
            await asyncio.to_thread(telegram.send,chat,"Спринт активирован: "+result.response["sprint_id"])
            return reply({"ok":True,**result.response})
        try:
            if "document" in message:
                raw=await asyncio.to_thread(telegram.download,message["document"])
            elif isinstance(text,str):
                raw=text.encode("utf-8")
            else:
                raise ValueError
            payload=_strict_json_object(raw)
        except ValueError:
            raise error("CLUSTER_TELEGRAM_JSON_REQUIRED",400) from None
        project,payload,manifest_hash=descriptor(intake,payload)
        intake.telegram_authorize(project,chat,user)
        mode="sequential" if request.url.path.endswith("/sequential") else "parallel"
        staged=await asyncio.to_thread(intake.stage,project,payload,source="telegram",mode=mode,
                                       manifest_hash=manifest_hash,source_key=digest(["telegram",update["update_id"]]))
        await asyncio.to_thread(telegram.send,chat,"Спринт сохранён. Для запуска: /start_sprint "+project+" "+staged["id"])
        return reply({"ok":True,"staged":True,"pending_sprint":staged})

    @app.get("/",response_class=HTMLResponse)
    async def ui():
        return HTMLResponse(HTML,headers=SECURITY)

    @app.get("/ui.js")
    async def js():
        return Response(JS,media_type="text/javascript",headers=SECURITY)

    @app.get("/ui.css")
    async def css():
        return Response(CSS,media_type="text/css",headers=SECURITY)

    return app


HTML='''<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>nginx-qa · Спринты кластера</title><link rel="stylesheet" href="/ui.css"><main><h1>Спринты кластера</h1><section><label>Телефон проекта<input id="project" required inputmode="numeric" maxlength="4" placeholder="9002"></label><label>Ключ оператора<input id="token" type="password" autocomplete="off"></label><button id="refresh">Обновить</button></section><section><h2>Загрузить спринт из Git</h2><label>JSON c repository_id, ref, manifest_path и idempotency_key<input id="file" type="file" accept=".json,application/json"></label><details><summary>Если файл — сам Git-манифест спринта</summary><label>Алиас репозитория<input id="repo" placeholder="main"></label><label>Git ref<input id="ref" placeholder="refs/heads/main"></label><label>Путь манифеста в Git<input id="manifest" placeholder="orchestration/sprint.json"></label><label>Уникальный ключ запроса (сохраните для повтора)<input id="key" maxlength="200"></label></details><button id="upload">Загрузить</button> <button id="uploadStart">Загрузить и запустить</button><p id="status" role="status"></p></section><h2>Ожидающие спринты</h2><div id="pending"></div><h2>История кластера</h2><div id="history"></div></main><script src="/ui.js" defer></script></html>'''
CSS='''*{box-sizing:border-box}body{font:16px system-ui,sans-serif;background:#f3f5f9;color:#19212e;margin:0}main{max-width:920px;margin:3rem auto;padding:0 1.5rem}h1{font-size:2rem;margin:0 0 1.8rem}h2{font-size:1.15rem;margin:1.5rem 0 .8rem}section,.row{background:white;border:1px solid #dce1e9;padding:1.2rem;border-radius:10px;margin-bottom:.7rem}label{display:block;margin-bottom:1rem}input{display:block;width:100%;margin-top:.4rem;padding:.65rem;border:1px solid #a6afbc;border-radius:5px;font:inherit}button{background:#214b85;color:white;border:0;border-radius:5px;padding:.65rem 1rem;cursor:pointer;font:inherit}button:disabled{opacity:.5;cursor:default}.row{display:flex;justify-content:space-between;gap:1rem;align-items:center;overflow-wrap:anywhere}.row span{min-width:0}#status{min-height:1.5rem;color:#234d84}@media(max-width:560px){main{margin:1.2rem auto}.row{flex-direction:column;align-items:flex-start}}'''
JS='''"use strict";
const $=id=>document.getElementById(id);const status=t=>{$("status").textContent=t;};
function route(){const p=$("project").value;if(!/^\\d{4}$/.test(p))throw Error("Укажите телефон проекта");return "/api/v1/projects/"+p;}
async function api(path,method="GET",payload){const headers={"Authorization":"Bearer "+$("token").value,"Content-Type":"application/json","X-Nginx-QA-Intake":"web"};const r=await fetch(path,{method,headers,body:payload===undefined?undefined:JSON.stringify(payload),cache:"no-store"});const v=await r.json();if(!r.ok)throw Error(v.detail?.error||"Ошибка запроса");return v;}
function row(parent,text,action){const div=document.createElement("div");div.className="row";const span=document.createElement("span");span.textContent=text;div.append(span);if(action){const b=document.createElement("button");b.textContent="Запустить";b.onclick=()=>run(async()=>{if(!confirm("Активировать спринт в кластере?"))return;b.disabled=true;await action();await refresh();});div.append(b);}parent.append(div);}
async function refresh(){const base=route(),p=await api(base+"/pending-sprints"),h=await api(base+"/sprints");$("pending").replaceChildren();$("history").replaceChildren();for(const s of p.sprints){row($("pending"),s.manifest_path+" · "+s.ref+" · "+s.status+(s.error?" · "+s.error.body.detail.error:""),["pending","activating"].includes(s.status)?()=>api(base+"/pending-sprints/"+s.id+"/start","POST"):null);}for(const s of h.sprints)row($("history"),s.id+" · "+s.status);status("Список обновлён");}
async function run(fn){try{await fn();}catch(e){status(e.message);}}
$("refresh").onclick=()=>run(refresh);
async function upload(start){const f=$("file").files[0];if(!f||f.size>1048576)throw Error("Выберите JSON до 1 МБ");let payload=JSON.parse(await f.text());if(payload.sprint_type==="managed_workspace_v1"){const request={repository_id:$("repo").value,ref:$("ref").value,manifest_path:$("manifest").value,idempotency_key:$("key").value};if(Object.values(request).some(v=>!v))throw Error("Укажите Git-источник и ключ запроса");payload={request,manifest:payload};}if(start&&!confirm("Загрузить и активировать спринт?"))return;const value=await api(route()+(start?"/sprints/start-from-git":"/pending-sprints"),"POST",payload);$("file").value="";await refresh();status(start?"Спринт активирован: "+value.sprint_id:"Спринт сохранён. Нажмите «Запустить».");}
$("upload").onclick=()=>run(()=>upload(false));$("uploadStart").onclick=()=>run(()=>upload(true));'''


def main():
    import uvicorn
    store=RuntimeStore("/managed-v3","/managed-artifacts")
    workflow=read_json(Path("/workflow/workflow.json"))
    roles=read_json(Path("/agent-auth/roles.json"))
    sessions_file=Path("/agent-auth/sessions.json")
    protocol=AgentProtocol(store,roles,"/managed-results",workflow.get("nodes",{}),
                           sessions=read_json(sessions_file) if sessions_file.exists() else {},integration=workflow.get("integration",{}))
    intake=Intake(store,read_json(Path("/intake-config/intake.json")),"/intake-work",workflow,protocol)
    uvicorn.run(create_app(intake),host="0.0.0.0",port=8081,access_log=False,log_level="warning")


if __name__=="__main__":
    main()
