// Single native placement authority. Persistent per-run files and a bounded
// placement index: no in-memory registry/queue and no Docker socket.
#include "managed_pool_protocol.hpp"
#include <cerrno>
#include <csignal>
#include <cstring>
#include <filesystem>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <poll.h>
#include <sstream>
#include <stdexcept>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>
namespace fs=std::filesystem;
using namespace managed_pool;
using namespace std::chrono;
namespace {
volatile sig_atomic_t stopping=0;
void signal_stop(int) { stopping=1; }
void require(bool ok,const std::string& why) { if (!ok) throw std::runtime_error(why); }
struct Fd {
    int fd;
    explicit Fd(int n):fd(n){if(n<0)throw std::runtime_error(std::strerror(errno));}
    ~Fd(){close(fd);}
    Fd(const Fd&)=delete; Fd& operator=(const Fd&)=delete;
};
std::string env(const char* key,const char* fallback){const char* p=getenv(key);return p?p:fallback;}
std::string quote(const std::string& s) {
    std::string out="\"";
    for(unsigned char c:s) {
        if(c=='"'||c=='\\') { out+='\\'; out+=char(c); }
        else if(c<32) { char b[7]; std::snprintf(b,sizeof b,"\\u%04x",c); out+=b; }
        else out+=char(c);
    }
    return out+"\"";
}
std::string error(const std::string& code){return "{\"ok\":false,\"error\":"+quote(code)+"}\n";}
void write_all(int fd,const std::string& s) {
    size_t pos=0; while(pos<s.size()) {auto n=write(fd,s.data()+pos,s.size()-pos);
        if(n<0&&errno==EINTR)continue;
        require(n>0,"write failed"); pos+=size_t(n);}
}
std::string read_line(int fd,size_t max) {
    std::string out; char buf[1024];
    while(out.size()<=max) {auto n=read(fd,buf,sizeof buf);
        if(n<0&&errno==EINTR)continue;
        require(n>0,"incomplete frame"); out.append(buf,size_t(n));
        auto i=out.find('\n'); if(i!=std::string::npos) {
            require(i<=max&&i+1==out.size(),"invalid frame"); return out.substr(0,i);
        }
    }
    throw std::runtime_error("frame too large");
}
void timeout(int fd) {
    timeval t{1,0};
    require(setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&t,sizeof t)==0 &&
            setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&t,sizeof t)==0,"socket timeout failed");
}
sockaddr_un address(const fs::path& file) {
    sockaddr_un a{};a.sun_family=AF_UNIX;
    require(file.string().size()<sizeof a.sun_path,"socket path too long");
    std::strcpy(a.sun_path,file.c_str());return a;
}
void fsync_dir(const fs::path& dir){Fd fd(open(dir.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC));require(fsync(fd.fd)==0,"directory fsync failed");}
void make_dir(const fs::path& dir) {
    if (fs::create_directory(dir)) fsync_dir(dir.parent_path());
    require(fs::is_directory(dir) && !fs::is_symlink(dir),"invalid authority directory");
}
void atomic_write(const fs::path& path,const std::string& body) {
    auto tmp=path;tmp+=".tmp";
    Fd fd(open(tmp.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC|O_NOFOLLOW,0600));
    write_all(fd.fd,body);
    require(fsync(fd.fd)==0 && rename(tmp.c_str(),path.c_str())==0,"durable write failed");
    fsync_dir(path.parent_path());
}
std::optional<std::string> read_file(const fs::path& p,size_t max=65536) {
    if (!fs::exists(p)) return std::nullopt;
    Fd fd(open(p.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW));
    struct stat st{};
    require(fstat(fd.fd,&st)==0&&S_ISREG(st.st_mode)&&st.st_size>=0&&size_t(st.st_size)<=max,"oversized/corrupt state");
    std::string s; char buf[1024]; for(;;){auto n=read(fd.fd,buf,sizeof buf);if(n<0&&errno==EINTR)continue;
        require(n>=0,"read failed");if(!n)break;s.append(buf,size_t(n));require(s.size()<=max,"state expanded");}
    return s;
}
bool terminal(const std::string& p){return p=="completed"||p=="failed"||p=="stopped";}
bool worker_phase(const std::string& p){return p=="idle"||p=="pending"||p=="running"||terminal(p);}
bool run_phase(const std::string& p){return p=="prepared"||p=="dispatching"||p=="pending"||p=="running"||p=="healthy"||p=="stopping"||p=="uncertain"||terminal(p);}
long long exit_number(const std::string& s){return s=="-1"?-1:integer(s,0,255);}
struct Worker {
    std::string slot,phase,generation,job,reason,incarnation;
    long long pid,attempts,last_exit,started,deadline,quota,period,ram,pids;
    bool healthy,managed;
    static Worker parse(const std::string& data,const std::string& slot) {
        auto f=split(data,'\t');
        require(f.size()==18&&f[0]=="v1"&&f[1]==slot&&worker_phase(f[2])&&
            (f[3]=="-"||id(f[3]))&&(f[4]=="-"||id(f[4]))&&
            (f[8]=="0"||f[8]=="1")&&(f[11]=="-"||id(f[11]))&&
            (f[16]=="0"||f[16]=="1")&&f[17].size()==32&&
            f[17].find_first_not_of("0123456789abcdef")==std::string::npos,"invalid worker receipt");
        Worker w{slot,f[2],f[3],f[4],f[11],f[17],
            integer(f[5],0,4294967294LL),integer(f[6],0,10),exit_number(f[7]),integer(f[9],0,99999999999LL),
            integer(f[10],0,99999999999LL),integer(f[12],1,1000000000),integer(f[13],1,1000000000),
            integer(f[14],1,1099511627776LL),integer(f[15],1,65536),f[8]=="1",f[16]=="1"};
        require(w.phase=="idle" ? (w.generation=="-"&&!w.managed&&w.pid==0)
                               : (id(w.generation)&&id(w.job)&&w.managed),"worker scope is not managed");
        return w;
    }
    bool free()const{return (phase=="idle"||terminal(phase))&&pid==0;}
};
struct Placement {
    std::string generation, previous, incarnation;
    std::string wire()const{return generation+"\t"+previous+"\t"+incarnation+"\n";}
    static Placement parse(std::string s) {
        require(!s.empty()&&s.back()=='\n',"bad placement");s.pop_back();auto f=split(s,'\t');
        require(f.size()==3&&id(f[0])&&(f[1]=="-"||id(f[1]))&&f[2].size()==32&&
                f[2].find_first_not_of("0123456789abcdef")==std::string::npos,"bad placement identity");
        return {f[0],f[1],f[2]};
    }
};
struct Run {
    Spec spec;
    std::string phase="prepared",slot="-",reason="-";
    bool cancel=false;
    long long attempts=0,last_exit=-1,started=0,deadline=0,created=now_seconds(),uid_pid=0;
    long long checkpoint_seq=0;
    std::vector<std::string> checkpoints = {};
    static Run load(const std::string& s) {
        auto lines=split(s,'\n');
        require(lines.size()>=4&&lines.back().empty()&&lines[0]=="v1","bad run version");
        Run r{Spec::parse(split(lines[1],' '))};
        auto f=split(lines[2],'\t');
        require(f.size()==11&&run_phase(f[0])&&(f[1]=="-"||id(f[1]))&&(f[2]=="-"||id(f[2]))&&
                (f[3]=="0"||f[3]=="1"),"bad run state");
        r.phase=f[0];r.slot=f[1];r.reason=f[2];r.cancel=f[3]=="1";
        r.attempts=integer(f[4],0,10);r.last_exit=exit_number(f[5]);r.started=integer(f[6],0,99999999999LL);
        r.deadline=integer(f[7],0,99999999999LL);r.created=integer(f[8],1,99999999999LL);
        r.uid_pid=integer(f[9],0,4294967294LL);r.checkpoint_seq=integer(f[10],0,1000000000);
        require(lines.size()<=68,"unbounded checkpoint file");
        for(size_t i=3;i+1<lines.size();++i) {
            auto e=split(lines[i],'\t');
            require(e.size()==6&&run_phase(e[2])&&(e[5]=="-"||id(e[5])),"bad checkpoint");
            integer(e[0],1,r.checkpoint_seq);integer(e[1],1,99999999999LL);integer(e[3],0,10);exit_number(e[4]);
            r.checkpoints.push_back(lines[i]);
        }
        return r;
    }
    std::string header()const {
        return join({phase,slot,reason,cancel?"1":"0",std::to_string(attempts),std::to_string(last_exit),
            std::to_string(started),std::to_string(deadline),std::to_string(created),
            std::to_string(uid_pid),std::to_string(checkpoint_seq)},'\t');
    }
    void checkpoint() {
        ++checkpoint_seq;
        checkpoints.push_back(join({std::to_string(checkpoint_seq),std::to_string(now_seconds()),phase,
            std::to_string(attempts),std::to_string(last_exit),reason},'\t'));
        if(checkpoints.size()>64)checkpoints.erase(checkpoints.begin());
    }
    std::string wire()const {
        std::string s="v1\n"+spec.wire()+"\n"+header()+"\n";
        for(const auto& e:checkpoints)s+=e+"\n";
        return s;
    }
    std::string json()const {
        std::ostringstream s;s<<"{\"ok\":true,\"generation\":"<<quote(spec.generation)
            <<",\"project\":"<<quote(spec.project)<<",\"sprint\":"<<quote(spec.sprint)
            <<",\"assignment\":"<<quote(spec.assignment)<<",\"process\":"<<quote(spec.process)
            <<",\"job\":"<<quote(spec.job)<<",\"slot\":"<<quote(slot)<<",\"phase\":"<<quote(phase)
            <<",\"reason\":"<<quote(reason)<<",\"attempts\":"<<attempts<<",\"last_exit\":"<<last_exit
            <<",\"port\":"<<spec.port<<",\"health_path\":"<<quote(spec.health)
            <<",\"cpu_percent\":"<<spec.cpu_percent<<",\"memory_bytes\":"<<spec.memory
            <<",\"process_count\":"<<spec.pids<<",\"wall_time_seconds\":"<<spec.wall
            <<",\"started_epoch\":"<<started<<",\"deadline_epoch\":"<<deadline
            <<",\"namespace_pid\":"<<uid_pid<<",\"stop_requested\":"<<(cancel?"true":"false")
            <<",\"artifact\":"<<(spec.artifact.empty()?"null":quote(spec.artifact))
            <<",\"git_head\":"<<(spec.head.empty()?"null":quote(spec.head))
            <<",\"git_branch\":"<<(spec.branch.empty()?"null":quote(spec.branch))
            <<",\"git_cwd\":"<<(spec.cwd.empty()?"null":quote(spec.cwd))
            <<",\"checkpoint_sequence\":"<<checkpoint_seq<<",\"checkpoints\":[";
        bool first=true;for(const auto& line:checkpoints){auto e=split(line,'\t');if(!first)s<<",";first=false;
            s<<"{\"seq\":"<<e[0]<<",\"time\":"<<e[1]<<",\"phase\":"<<quote(e[2])
              <<",\"attempts\":"<<e[3]<<",\"last_exit\":"<<e[4]<<",\"reason\":"<<quote(e[5])<<"}";}
        s<<"]}\n";return s.str();
    }
};
struct Pool {
    fs::path root,control,sockets;
    std::vector<std::string> slots;
    std::map<std::string,std::optional<Worker>> observed;
#ifdef SUPERVISOR_POOL_TEST
    bool fake=false;
#endif
    fs::path run_path(const std::string& gen)const {require(id(gen),"invalid run ID");return root/"runs"/gen;}
    fs::path placement_path(const std::string& slot)const{return root/"slots"/slot;}
    std::optional<Run> load(const std::string& gen)const {
        auto data=read_file(run_path(gen));if(!data)return std::nullopt;
        auto r=Run::load(*data);require(r.spec.generation==gen,"run file identity mismatch");return r;
    }
    void save(Run& r,bool event=true){if(event)r.checkpoint();atomic_write(run_path(r.spec.generation),r.wire());}
    std::optional<Placement> placement(const std::string& slot)const {
        auto data=read_file(placement_path(slot),1024);if(!data)return std::nullopt;return Placement::parse(*data);
    }
    void release(const std::string& slot){require(unlink(placement_path(slot).c_str())==0,"placement release failed");fsync_dir(root/"slots");}
    fs::path index_path(const Spec& s,bool create) {
        auto p=root/"process";
        for(const auto& name:{s.project,s.sprint,s.assignment}) {p/=name;if(create)make_dir(p);}
        return p/s.process;
    }
    bool indexed(const Spec& s) {auto v=read_file(index_path(s,false),2048);return v&&*v==s.wire()+"\n";}
    std::optional<std::string> contact(const std::string& slot,const std::string& command) {
        try {
#ifdef SUPERVISOR_POOL_TEST
            if(fake) {
                if(command=="inspect"){auto r=read_file(sockets/slot/"inspect",4096);if(!r)return std::nullopt;if(!r->empty()&&r->back()=='\n')r->pop_back();return r;}
                if(command.rfind("supports ",0)==0)return "available\t3";
                std::ofstream log(sockets/slot/"commands",std::ios::app);log<<command<<'\n';
                return std::nullopt; // always simulate lost reply, inspect is authority
            }
#endif
            Fd fd(socket(AF_UNIX,SOCK_STREAM|SOCK_CLOEXEC,0));timeout(fd.fd);
            auto addr=address(sockets/slot/"supervisor.sock");
            if(connect(fd.fd,reinterpret_cast<sockaddr*>(&addr),sizeof addr)<0)return std::nullopt;
            write_all(fd.fd,command+"\n");return read_line(fd.fd,4096);
        } catch(const std::exception&) {return std::nullopt;}
    }
    std::optional<Worker> inspect(const std::string& slot) {
        auto r=contact(slot,"inspect");
        if(!r)return std::nullopt;
        try{return Worker::parse(*r,slot);}catch(const std::exception&){return std::nullopt;}
    }
    void change(Run& r,const std::string& phase,const std::string& reason) {
        if(r.phase==phase&&r.reason==reason)return;
        r.phase=phase;r.reason=reason;save(r);
    }
    void reconcile_slot(const std::string& slot,const std::optional<Worker>& w) {
        auto p=placement(slot);if(!p)return;
        auto maybe=load(p->generation);require(bool(maybe),"placement has no run");
        auto r=*maybe;
        // Terminal snapshot is itself durable proof from the matching executor.
        if(terminal(r.phase)){release(slot);return;}
        if(r.slot!=slot){require(r.slot=="-"&&r.phase=="prepared","placement run slot conflict");r.slot=slot;change(r,"dispatching","-");}
        if(!w){change(r,r.cancel?"stopping":"uncertain","executor_unavailable");return;}
        if(w->incarnation!=p->incarnation){change(r,"uncertain","executor_identity_changed");return;}
        if(w->generation==r.spec.generation) {
            if(w->job!=r.spec.job||!w->managed){change(r,"uncertain","worker_identity_conflict");return;}
            if(w->attempts<r.attempts){change(r,"uncertain","attempt_counter_regressed");return;}
            if(r.cancel && !w->free()) {
                change(r,"stopping","-");contact(slot,"stop "+r.spec.generation);return;
            }
            if(terminal(w->phase)&&!w->free()){change(r,r.cancel?"stopping":"uncertain","await_namespace_fence");return;}
            auto before=r.header();
            r.attempts=w->attempts;r.last_exit=w->last_exit;r.started=w->started;
            r.deadline=w->deadline;r.uid_pid=w->pid;r.reason=w->reason;
            r.phase=w->healthy&&w->phase=="running"?"healthy":w->phase;
            if(r.header()!=before)save(r);
            if(terminal(r.phase))release(slot);
            return;
        }
        if(w->generation==p->previous&&w->free()) {
            if(r.reason=="worker_rejected"&&!r.cancel)return;
            // A lost ACK is replayed ONLY to the original executor and CAS predecessor.
            if(r.attempts>0){change(r,"uncertain","executor_generation_regressed");return;}
            // If stop arrived before ACK, persist a cancelled generation on
            // the worker, fencing even a delayed copy of the original start.
            change(r,r.cancel?"stopping":"dispatching","-");
            auto response=contact(slot,std::string(r.cancel?"managed-cancel ":"managed-start ")+p->previous+" "+r.spec.wire());
            if(response && response->find("{\"ok\":false,")==0) {
                // The command was rejected; never assign elsewhere based solely
                // on this response. Keep placement pinned for investigation.
                change(r,"uncertain","worker_rejected");
            }
        } else change(r,"uncertain","worker_generation_conflict");
    }
    void tick() {
        for(const auto& s:slots) {
            auto w=inspect(s);observed[s]=w;
            reconcile_slot(s,w);
        }
    }
    std::string pool_status() {
        std::ostringstream out;out<<"{\"ok\":true,\"slots\":[";
        bool first=true;for(const auto& s:slots) {
            if(!first)out<<",";
            first=false;
            auto p=placement(s);auto w=observed[s];
            out<<"{\"slot\":"<<quote(s)<<",\"generation\":"<<quote(p?p->generation:"-")
               <<",\"reachable\":"<<(w?"true":"false");
            if(w)out<<",\"worker_phase\":"<<quote(w->phase)<<",\"cpu_quota_us\":"<<w->quota
                <<",\"cpu_period_us\":"<<w->period<<",\"memory_limit_bytes\":"<<w->ram
                <<",\"pids_limit\":"<<w->pids<<",\"available\":"<<(!p&&w->free()?"true":"false");
            else out<<",\"available\":false";
            out<<"}";
        }
        out<<"]}\n";return out.str();
    }
    std::string prepare(const Spec& s) {
        auto existing=load(s.generation);
        if(existing && existing->spec.wire()!=s.wire())return error("generation_conflict");
        auto idx=index_path(s,true);
        auto prior=read_file(idx,2048);
        if(prior && *prior!=s.wire()+"\n")return error("process_conflict");
        if(!existing){Run r{s};save(r);existing=r;}
        if(!prior)atomic_write(idx,s.wire()+"\n");
        return existing->json();
    }
    std::string launch(const std::string& generation) {
        auto maybe=load(generation);if(!maybe)return error("unknown_run");auto r=*maybe;
        if(!indexed(r.spec))return error("process_conflict");
        if(terminal(r.phase)||r.cancel)return r.json();
        for(const auto& s:slots) {
            auto p=placement(s);if(!p)continue;
            if(p->generation==generation){reconcile_slot(s,inspect(s));return load(generation)->json();}
            auto other=load(p->generation);require(bool(other),"placement missing run");
            if(other->spec.project==r.spec.project&&other->spec.sprint==r.spec.sprint&&
               other->spec.assignment==r.spec.assignment)return error("assignment_busy");
        }
        // A previously placed generation cannot be dispatched anew to another slot.
        if(r.phase!="prepared"||r.slot!="-")return error("placement_conflict");
        std::optional<Worker> chosen;bool compatible=false;
        for(const auto& s:slots) {
            auto w=inspect(s);observed[s]=w;
            if(!w||!r.spec.fits(w->quota,w->period,w->ram,w->pids))continue;
            auto support=contact(s,"supports "+r.spec.job);
            if(!support||support->rfind("available\t",0)!=0)continue;
            compatible=true;
            if(placement(s)||!w->free())continue;
            // Best fit: reserve the smallest RAM class, then the smallest CPU class.
            if(!chosen||w->ram<chosen->ram||(w->ram==chosen->ram&&
                static_cast<long double>(w->quota)/w->period<static_cast<long double>(chosen->quota)/chosen->period))chosen=w;
        }
        if(!chosen)return error(compatible?"no_capacity":"no_compatible_executor");
        const auto s=chosen->slot;
        // Persist placement BEFORE sending any command. Recoverable even if the
        // daemon dies before updating the run. Only the bounded slot index is read.
        Placement p{generation,chosen->generation,chosen->incarnation};
        atomic_write(placement_path(s),p.wire());
        r.slot=s;change(r,"dispatching","-");
        reconcile_slot(s,chosen);
        return load(generation)->json();
    }
    std::string halt(const std::string& gen) {
        auto maybe=load(gen);if(!maybe)return error("unknown_run");auto r=*maybe;
        if(terminal(r.phase))return r.json();
        for(const auto& s:slots) {
            auto p=placement(s);if(!p||p->generation!=gen)continue;
            if(!r.cancel){r.cancel=true;r.slot=s;r.phase="stopping";r.reason="-";save(r);}
            reconcile_slot(s,inspect(s));return load(gen)->json();
        }
        if(r.phase!="prepared"||r.slot!="-")return error("placement_conflict");
        r.cancel=true;change(r,"stopped","operator_stopped");return r.json();
    }
    std::string command(const std::string& line) {
        auto f=split(line,' ');
        if(f.size()==1&&f[0]=="pool")return pool_status();
        if((f.size()==16||f.size()==20)&&f[0]=="prepare") {
            std::optional<Spec> parsed;
            try{parsed=Spec::parse(f,1);}catch(const std::invalid_argument&){return error("invalid_command");}
            return prepare(*parsed);
        }
        if(f.size()==2&&id(f[1])) {
            if(f[0]=="launch")return launch(f[1]);
            if(f[0]=="stop")return halt(f[1]);
            if(f[0]=="status"){auto r=load(f[1]);return r?r->json():error("unknown_run");}
        }
        return error("invalid_command");
    }
    void serve(bool stdio=false) {
        Fd lock(open((root/"lock").c_str(),O_RDWR|O_CREAT|O_CLOEXEC|O_NOFOLLOW,0600));
        require(flock(lock.fd,LOCK_EX|LOCK_NB)==0,"pool already owned");
        for(const auto& name:{"runs","slots","process"})make_dir(root/name);
        // If the configured pool drops a slot with a durable placement, fail
        // closed instead of silently allocating that assignment twice.
        for(const auto& file:fs::directory_iterator(root/"slots")) {
            auto name=file.path().filename().string();
            if(name.size()>4&&name.substr(name.size()-4)==".tmp")continue;
            require(std::find(slots.begin(),slots.end(),name)!=slots.end(),"configured pool omitted an owned slot");
        }
        tick();
        auto next=steady_clock::now()+milliseconds(500);
#ifdef SUPERVISOR_POOL_TEST
        if(stdio) {
            while(!stopping){
                if(steady_clock::now()>=next){tick();next=steady_clock::now()+milliseconds(500);}
                pollfd p{STDIN_FILENO,POLLIN,0};int n=poll(&p,1,100);
                if(n<0&&errno==EINTR)continue;
                require(n>=0,"test poll failed");
                if(n>0&&(p.revents&POLLIN)){std::string line;if(!std::getline(std::cin,line))break;std::cout<<command(line)<<std::flush;}
                else if(n>0&&(p.revents&POLLHUP))break;
            }return;
        }
#else
        (void)stdio;
#endif
        Fd listener(socket(AF_UNIX,SOCK_STREAM|SOCK_CLOEXEC,0));auto addr=address(control);
        if(unlink(control.c_str())!=0)require(errno==ENOENT,"stale pool socket removal failed");
        require(bind(listener.fd,reinterpret_cast<sockaddr*>(&addr),sizeof addr)==0&&chmod(control.c_str(),0660)==0&&listen(listener.fd,32)==0,"pool listen failed");
        while(!stopping) {
            if(steady_clock::now()>=next){tick();next=steady_clock::now()+milliseconds(500);}
            pollfd p{listener.fd,POLLIN,0};int n=poll(&p,1,100);
            if(n<0&&errno==EINTR)continue;
            require(n>=0,"pool poll failed");
            if(n>0&&(p.revents&POLLIN)) {
                int raw=accept4(listener.fd,nullptr,nullptr,SOCK_CLOEXEC);
                if(raw<0&&errno==EINTR)continue;
                Fd fd(raw);timeout(fd.fd);std::string req;
                try{req=read_line(fd.fd,2048);}catch(const std::exception&){try{write_all(fd.fd,error("invalid_command"));}catch(...){}continue;}
                auto response=command(req); // persistence errors must stop the authority
                try{write_all(fd.fd,response);}catch(const std::exception&){}
            }
        }
        unlink(control.c_str());
    }
};
} // namespace

int main(int argc,char** argv) {
    try{
        signal(SIGPIPE,SIG_IGN);signal(SIGTERM,signal_stop);signal(SIGINT,signal_stop);umask(0077);
        fs::path root="/pool-state",control="/pool-control/pool.sock",sockets="/executors";
        auto slots=split(env("NGINX_QA_POOL_SLOTS","slot-a,slot-b"),',');
        require(!slots.empty()&&slots.size()<=16,"invalid slot count");
        for(size_t i=0;i<slots.size();++i)
            require(id(slots[i])&&std::find(slots.begin(),slots.begin()+static_cast<long>(i),slots[i])==slots.begin()+static_cast<long>(i),"invalid or duplicate slot");
#ifdef SUPERVISOR_POOL_TEST
        root=env("POOL_TEST_ROOT","/pool-state");control=env("POOL_TEST_SOCKET","/pool-control/pool.sock");sockets=env("POOL_TEST_EXECUTORS","/executors");
#endif
        if(argc>=3&&std::string(argv[1])=="--ctl"){
            std::string command=argv[2];for(int i=3;i<argc;++i)command+=" "+std::string(argv[i]);
            Fd fd(socket(AF_UNIX,SOCK_STREAM|SOCK_CLOEXEC,0));timeout(fd.fd);
            auto addr=address(control);require(connect(fd.fd,reinterpret_cast<sockaddr*>(&addr),sizeof addr)==0,"pool unavailable");
            write_all(fd.fd,command+"\n");auto reply=read_line(fd.fd,65536);std::cout<<reply<<'\n';
            return reply.rfind("{\"ok\":true",0)==0?0:2;
        }
        bool stdio=false;
#ifdef SUPERVISOR_POOL_TEST
        stdio=argc==2&&std::string(argv[1])=="--test-stdio";
#endif
        require(argc==1||stdio,"invalid pool command");
        Pool pool{root,control,sockets,slots,{}};
#ifdef SUPERVISOR_POOL_TEST
        pool.fake=env("POOL_TEST_FAKE","0")=="1";
#endif
        pool.serve(stdio);return 0;
    }catch(const std::exception& e){std::cerr<<"managed-pool: "<<e.what()<<'\n';return 1;}
}
