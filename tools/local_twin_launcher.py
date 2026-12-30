"""Cross-platform host launcher. Requires Docker Desktop/Engine with Compose.

No Docker installation/elevation, deletion of volumes, credentials in
command-line arguments, or changes to an existing standalone game.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile

ROOT=Path(__file__).resolve().parents[1]
PROJECT="nginxqa-twin-local"
MODELS={"qwen2.5:3b","qwen2.5-coder:3b","llama3.2:3b"}
DEFAULT="llama3.2:3b"
ROLES=("BUILD","REVIEW_A","REVIEW_B")


class LauncherError(RuntimeError):
    pass


def private_dir():
    # The host stores exported *player* credentials and launcher settings.
    # The database and role keys stay inside private named Docker volumes.
    home=Path(os.environ.get("LOCALAPPDATA") or Path.home())/".nginxqa-twin"
    home.mkdir(mode=0o700,exist_ok=True)
    if home.is_symlink() or home.resolve()!=home.absolute():
        raise LauncherError("Unsafe launcher settings directory.")
    return home


def configuration(home):
    p=home/"launcher.json"
    if not p.exists():
        return None
    if p.is_symlink() or p.stat().st_size>4096:
        raise LauncherError("Invalid launcher settings.")
    data=json.loads(p.read_text(encoding="utf-8"))
    if set(data)!={"mode","port","models"} or data["mode"] not in ("reference","llm") or type(data["port"]) is not int or not 1024<=data["port"]<=65535 or set(data["models"])!=set(ROLES) or not all(v in MODELS for v in data["models"].values()):
        raise LauncherError("Invalid launcher settings.")
    return data


def backup_configuration(path):
    """Read only the first, bounded manifest; the container checks all hashes."""
    if path is None or not path.is_file() or path.is_symlink():
        raise LauncherError("Select an existing trusted private backup.")
    with tarfile.open(path,"r|gz") as tar:
        header=tar.next()
        if header is None:raise LauncherError("Empty backup.")
        if header.name!="backup-manifest.json":return None
        if not header.isfile() or not 0<header.size<=8*1024*1024:
            raise LauncherError("Invalid backup manifest.")
        with tar.extractfile(header) as f:
            info=json.load(f)
        roles={r.lower().replace("_","-"):r for r in ROLES}
        if info.get("format")!=2 or info.get("mode") not in ("reference","llm") or set(info.get("models",{}))!=set(roles) or not all(m in MODELS for m in info["models"].values()):
            raise LauncherError("Invalid backup mode or model manifest.")
        return {"mode":info["mode"],"models":{roles[k]:v for k,v in info["models"].items()}}


def save_configuration(home,data):
    p=home/"launcher.json"
    temp=home/("launcher-"+os.urandom(8).hex()+".tmp")
    try:
        private_file(temp,json.dumps(data).encode())
        os.replace(temp,p)
    finally:
        temp.unlink(missing_ok=True)


def private_file(path,content):
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"wb") as f:
        f.write(content);f.flush();os.fsync(f.fileno())


def compose_args(root,config,project=PROJECT):
    env={**os.environ,"TWIN_AGENT_MODE":config["mode"],"TWIN_LOCAL_PORT":str(config["port"])}
    env.update({"TWIN_"+role+"_MODEL":v for role,v in config["models"].items()})
    command=["docker","compose","-p",project,"-f",str(root/"compose.twin.local.yaml"),"--profile","setup","--profile","ai"]
    # Explicit service lists control what starts; profile ai is enabled for
    # stopping/restarting the isolated model service as well.
    return command,env


class Launcher:
    def __init__(self,root,home,config,*,runner=subprocess.run,project=PROJECT):
        if not re.fullmatch(r"nginxqa-twin-local(?:-[a-z0-9][a-z0-9-]{0,30})?",project):
            raise LauncherError("Invalid dedicated local instance.")
        self.root,self.home,self.config,self.runner=root,home,config,runner
        self.project=project
        self.base,self.env=compose_args(root,config,project)
    def run(self,*args,**kwargs):
        return self.runner([*self.base,*args],cwd=self.root,env=self.env,check=True,**kwargs)
    def docker_check(self):
        try:
            self.runner(["docker","info"],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            self.runner(["docker","compose","version"],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        except (OSError,subprocess.CalledProcessError):
            raise LauncherError("Start Docker Desktop/Engine (Linux containers) first.") from None
    def running(self):
        r=self.run("ps","--status","running","--services",capture_output=True,text=True)
        return set(r.stdout.split())
    def installed(self):
        # Existing Docker volume is stronger evidence than a mutable host
        # settings file. An interrupted install must not implicitly import.
        r=self.runner(["docker","volume","inspect",self.project+"_twin-state"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=False)
        return r.returncode==0
    def setup(self,source=None,*,build=True):
        if build:self.run("build","bootstrap","runtime")
        if source is not None:
            # Bind only a user-selected source read-only; Docker Desktop
            # handles a Windows drive letter in the volume source.
            source=source.resolve(strict=True)
            if not source.is_dir() or "," in str(source):
                raise LauncherError("Select the existing game directory (not a database file).")
            self.run("run","--rm","--no-deps","-T","--volume",str(source)+":/import-game:ro",
                     "bootstrap","prepare","--import-game","/import-game")
        else:
            self.run("run","--rm","--no-deps","-T","bootstrap","prepare")
    def start(self,source=None,*,new=False,build=True):
        self.docker_check()
        existed=self.installed()
        running=self.running()
        if source is not None and existed:
            raise LauncherError("The appliance has an existing volume. Import cannot replace it.")
        if not existed and source is None and not new:
            candidates=[p for p in (self.root/"local-game-run",self.root/"synthetic-game") if (p/"authority.sqlite").is_file()]
            if candidates:
                raise LauncherError("Existing game detected. Stop that game and run INSTALL with --import-game <directory>, or explicitly --new.")
            raise LauncherError("First launch requires an explicit choice: --import-game <directory> to retain your game, or --new for a separate synthetic person.")
        if "runtime" in running:
            # Do not restart a live game on an idempotent start. If settings
            # changed, explicitly stop first (preserves all volumes).
            old=configuration(self.home)
            if old!=self.config:
                raise LauncherError("Stop the local appliance before changing port or AI mode.")
            self.run("up","-d","--wait","--wait-timeout","240","database","runtime","gateway")
            print("The local twin is already running.")
            self.finish()
            return
        self.setup(source,build=build)
        save_configuration(self.home,self.config)
        if self.config["mode"]=="llm":
            self.run("up","-d","--wait","--wait-timeout","180","llm")
            for model in sorted(set(self.config["models"].values())):
                # This is an explicitly requested local download; no API key.
                self.run("exec","-T","llm","ollama","pull",model)
        # A reference start never silently invokes the model service.
        elif "llm" in running:
            self.run("stop","llm")
        self.run("up","-d","--wait","--wait-timeout","240","database","runtime","gateway")
        self.finish()
    def finish(self):
        credentials=self.home/"player.token"
        r=self.run("exec","-T","runtime","python","-m","tools.local_temporal_twin","token","--role","player",capture_output=True)
        token=r.stdout.strip()
        if not re.fullmatch(rb"[!-~]{32,512}",token):
            raise LauncherError("Player credential export failed; the appliance is preserved.")
        if credentials.exists():
            if credentials.is_symlink() or credentials.read_bytes().strip()!=token:
                raise LauncherError("Existing player token differs. No credential overwritten; inspect the appliance.")
        else:
            private_file(credentials,token)
        print("Game: http://127.0.0.1:"+str(self.config["port"])+"/game")
        print("Twin: synthetic-person; player token file:",credentials)
        print("Agent mode:",self.config["mode"],"(reference = no language model)")
    def stop(self):
        self.docker_check()
        self.run("stop","gateway","runtime","database","llm")
    def status(self):
        self.docker_check();self.run("ps","-a")
    def restore(self,archive,*,confirm_empty=False,legacy=False,build=True):
        """Restore to an explicitly empty dedicated instance; preserve old volumes."""
        self.docker_check()
        if not confirm_empty:
            raise LauncherError("Restore requires --confirm-empty and a trusted private backup.")
        archive=archive.absolute()
        if not archive.is_file() or archive.is_symlink() or archive.resolve()!=archive or "," in str(archive):
            raise LauncherError("Select an existing private backup archive.")
        if configuration(self.home) is not None or (self.home/"player.token").exists():
            raise LauncherError("Restore requires new instance settings. Use --instance with a new name.")
        # Test all control volumes, not only the game state: partial loss must
        # not silently overwrite the surviving DB, secret, or live containers.
        for name in ("twin-state","twin-postgres","postgres-secret"):
            r=self.runner(["docker","volume","inspect",self.project+"_"+name],
                          stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=False)
            if r.returncode==0:
                raise LauncherError("Restore destination has existing volumes. Select a fresh --instance.")
        if self.running():
            raise LauncherError("Restore destination is running.")
        if build:self.run("build","bootstrap","runtime")
        env_options=[]
        for name in ("TWIN_AGENT_MODE",*("TWIN_"+role+"_MODEL" for role in ROLES)):
            env_options.extend(("--env",name+"="+self.env[name]))
        self.run("run","--rm","--no-deps","-T",*env_options,
                 "--volume",str(archive)+":/private-twin-backup.tar.gz:ro","bootstrap",
                 "restore-state","--archive","/private-twin-backup.tar.gz",
                 *(("--trusted-legacy-backup",) if legacy else ()))
        self.run("up","-d","--wait","--wait-timeout","180","database")
        self.run("run","--rm","--no-deps","-T","runtime","restore-db")
        save_configuration(self.home,self.config)
        if self.config["mode"]=="llm":
            self.run("up","-d","--wait","--wait-timeout","180","llm")
            for model in sorted(set(self.config["models"].values())):
                self.run("exec","-T","llm","ollama","pull",model)
        self.run("up","-d","--wait","--wait-timeout","240","database","runtime","gateway")
        self.finish()

    def backup(self,target):
        self.docker_check()
        need_restart="runtime" in self.running()
        target=target.absolute()
        if target.exists() or target.is_symlink():
            raise LauncherError("Backup already exists; choose a new file.")
        # Offline backup streams binary through Compose stdout. The DB stays
        # online, but the game's sole writer is stopped and fenced in container.
        if need_restart:self.run("stop","gateway","runtime")
        try:
            self.run("up","-d","--wait","--wait-timeout","180","database")
            fd=os.open(target,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
            try:
                with os.fdopen(fd,"wb") as f:
                    self.run("run","--rm","--no-deps","-T","runtime","backup",stdout=f)
                    f.flush();os.fsync(f.fileno())
            except BaseException:
                target.unlink(missing_ok=True)
                raise
            print("Private backup:",target,"(contains credentials; do not share)")
        finally:
            if need_restart:self.run("up","-d","--wait","--wait-timeout","240","runtime","gateway")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command",choices=("install","start","stop","status","backup","restore"))
    parser.add_argument("--import-game",type=Path,help="copy existing STOPPED standalone game from this private directory")
    parser.add_argument("--new",action="store_true",help="explicitly start a separate new synthetic person")
    parser.add_argument("--mode",choices=("reference","llm"))
    parser.add_argument("--port",type=int)
    for role in ROLES:
        parser.add_argument("--"+role.lower().replace("_","-")+"-model",choices=sorted(MODELS))
    parser.add_argument("--output",type=Path)
    parser.add_argument("--instance",help="separate dedicated instance name, e.g. recovered")
    parser.add_argument("--archive",type=Path,help="trusted private backup for restore")
    parser.add_argument("--confirm-empty",action="store_true")
    parser.add_argument("--trusted-legacy-backup",action="store_true",help="explicitly accept pre-manifest backups")
    parser.add_argument("--open-browser",action="store_true")
    args=parser.parse_args()
    try:
        home=private_dir()
        project=PROJECT
        if args.instance:
            if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,30}",args.instance):
                raise LauncherError("Invalid instance name.")
            project+="-"+args.instance
            home=home/("instance-"+args.instance)
            home.mkdir(mode=0o700,exist_ok=True)
            if home.is_symlink() or home.resolve()!=home.absolute():raise LauncherError("Unsafe instance settings directory.")
        old=configuration(home) or {"mode":"reference","port":8085,"models":{r:DEFAULT for r in ROLES}}
        if args.command=="restore":
            saved=backup_configuration(args.archive)
            if saved is None and not args.trusted_legacy_backup:
                raise LauncherError("Legacy archive requires --trusted-legacy-backup and its original mode/model settings.")
            if saved is not None:old={**old,**saved}
        config={"mode":args.mode or old["mode"],"port":args.port if args.port is not None else old["port"],
                "models":{r:getattr(args,r.lower()+"_model") or old["models"][r] for r in ROLES}}
        if not 1024<=config["port"]<=65535:raise LauncherError("Invalid port.")
        if args.import_game and args.new:raise LauncherError("Select import or new, not both.")
        launcher=Launcher(ROOT,home,config,project=project)
        if args.command in ("install","start"):
            launcher.start(args.import_game,new=args.new)
            if args.open_browser:
                import webbrowser
                webbrowser.open("http://127.0.0.1:"+str(config["port"])+"/game")
        elif args.command=="stop":launcher.stop()
        elif args.command=="status":launcher.status()
        elif args.command=="restore":
            if args.archive is None:raise LauncherError("Restore requires --archive <private backup>.")
            launcher.restore(args.archive,confirm_empty=args.confirm_empty,legacy=args.trusted_legacy_backup)
            if args.open_browser:
                import webbrowser
                webbrowser.open("http://127.0.0.1:"+str(config["port"])+"/game")
        else:
            target=args.output or home/("backup-"+datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")+".tar.gz")
            launcher.backup(target)
    except (LauncherError,OSError,subprocess.CalledProcessError,ValueError,tarfile.TarError,KeyError,TypeError) as exc:
        parser.exit(1,"Local Twin: "+(str(exc) if isinstance(exc,LauncherError) else "Launch failed. Existing volumes were not deleted. Check Docker logs.")+"\n")


if __name__=="__main__":
    main()
