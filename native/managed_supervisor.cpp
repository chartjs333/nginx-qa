// Linux Server Edition execution authority. Runs as PID 1 in a dedicated
// cgroup/PID namespace; restarting that namespace is our process-tree fence.
#include "managed_pool_protocol.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <grp.h>
#include <iostream>
#include <map>
#include <poll.h>
#include <regex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/file.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;
using namespace std::chrono;
namespace {
constexpr uid_t worker_uid = 10002;
constexpr gid_t control_gid = 10001;
volatile sig_atomic_t shutdown_requested = 0;
void on_signal(int) { shutdown_requested = 1; }
void require(bool ok, const std::string& why) { if (!ok) throw std::runtime_error(why); }
struct Fd {
    int fd;
    explicit Fd(int v) : fd(v) { if (fd < 0) throw std::runtime_error(std::strerror(errno)); }
    ~Fd() { close(fd); }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
};
std::string env(const char* name, const char* fallback) {
    const char* value = getenv(name); return value ? value : fallback;
}
std::string read_line(const fs::path& path) {
    std::ifstream file(path); std::string line;
    require(bool(std::getline(file, line)), "cannot read " + path.string());
    return line;
}
long long number(const std::string& s) {
    require(!s.empty() && s.size() <= 18 && s.find_first_not_of("0123456789") == std::string::npos,
            "invalid finite integer");
    return std::stoll(s);
}
bool identifier(const std::string& s) {
    return s != "-" && s.size() <= 96 && !s.empty() && s.find_first_not_of(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == std::string::npos;
}
std::vector<std::string> split(const std::string& line, char delimiter) {
    std::vector<std::string> fields; size_t pos = 0;
    for (;;) {
        auto end = line.find(delimiter, pos);
        fields.push_back(line.substr(pos, end - pos));
        if (end == std::string::npos) return fields;
        pos = end + 1;
    }
}
std::string json(const std::string& in) {
    std::string out = "\"";
    for (unsigned char c : in) {
        if (c == '"' || c == '\\') { out += '\\'; out += char(c); }
        else if (c < 32) { char buf[7]; std::snprintf(buf, sizeof buf, "\\u%04x", c); out += buf; }
        else out += char(c);
    }
    return out + "\"";
}
void write_all(int fd, const std::string& value) {
    size_t sent = 0;
    while (sent < value.size()) {
        ssize_t n = write(fd, value.data() + sent, value.size() - sent);
        if (n < 0 && errno == EINTR) continue;
        require(n > 0, "write failed"); sent += size_t(n);
    }
}
std::string receive(int fd, size_t max) {
    std::string line; char buf[512];
    while (line.size() <= max) {
        ssize_t n = read(fd, buf, sizeof buf);
        if (n < 0 && errno == EINTR) continue;
        require(n > 0, "incomplete request");
        line.append(buf, size_t(n));
        auto end = line.find('\n');
        if (end != std::string::npos) {
            require(end <= max && end + 1 == line.size(), "invalid request framing");
            return line.substr(0, end);
        }
    }
    throw std::runtime_error("request too large");
}
sockaddr_un address(const fs::path& path) {
    sockaddr_un addr{}; addr.sun_family = AF_UNIX;
    require(path.string().size() < sizeof addr.sun_path, "socket path too long");
    std::strcpy(addr.sun_path, path.c_str());
    return addr;
}
void timeout(int fd) {
    timeval t{1, 0};
    require(setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &t, sizeof t) == 0 &&
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &t, sizeof t) == 0, "socket timeout");
}
struct Limits {
    long long quota, period, memory, pids, swap;
    static Limits read(const fs::path& root) {
        auto cpu = split(read_line(root / "cpu.max"), ' ');
        require(cpu.size() == 2, "invalid cpu.max");
        Limits l{number(cpu[0]), number(cpu[1]), number(read_line(root / "memory.max")),
                 number(read_line(root / "pids.max")), number(read_line(root / "memory.swap.max"))};
        require(l.quota > 0 && l.period > 0 && l.memory > 0 && l.pids > 0 && l.swap == 0,
                "finite CPU, RAM, PID and zero swap limits are required");
        double expected = std::stod(env("NGINX_QA_SUPERVISOR_CPUS", "0.5"));
        require(expected > 0 && expected <= 64 && double(l.quota) / l.period <= expected + 0.00001 &&
                l.memory <= number(env("NGINX_QA_SUPERVISOR_MEMORY_BYTES", "268435456")) &&
                l.pids <= number(env("NGINX_QA_SUPERVISOR_PIDS", "64")),
                "actual cgroup limits exceed configured budget");
        return l;
    }
};
struct Job { std::string spec; int max_attempts; std::vector<std::string> argv; };
std::map<std::string, Job> jobs(const fs::path& manifest, const fs::path& job_root) {
    std::ifstream file(manifest); require(bool(file), "cannot open jobs manifest");
    std::map<std::string, Job> result; std::string line;
    while (std::getline(file, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.empty() || line[0] == '#') continue;
        require(line.size() <= 8192 && line.find('\0') == std::string::npos && result.size() < 256,
                "manifest exceeds bounds");
        auto fields = split(line, '\t');
        require(fields.size() >= 3 && fields.size() <= 64 && identifier(fields[0]), "invalid job row");
        auto attempts = number(fields[1]);
        require(attempts >= 1 && attempts <= 10, "attempt limit must be 1..10");
        fs::path executable(fields[2]);
        require(executable.is_absolute(), "job requires absolute executable");
        auto resolved = fs::canonical(executable);
        auto relative = resolved.lexically_relative(fs::canonical(job_root));
        require(!relative.empty() && *relative.begin() != ".." && fs::is_regular_file(resolved),
                "executable must be inside trusted jobs mount");
        std::vector<std::string> args(fields.begin() + 2, fields.end());
        args.front() = resolved.string();
        require(result.emplace(fields[0], Job{line, int(attempts), std::move(args)}).second,
                "duplicate job identifier");
    }
    return result;
}
struct State {
    std::string phase = "idle", job = "-", generation = "-", spec;
    int attempts = 0, last_exit = -1;
    // Managed-only slots have a durable per-generation workspace UID and
    // deadline. Old v1 state remains readable by the compatibility executor.
    std::string managed_spec, reason = "-";
    long long uid_counter = 10999, assigned_uid = 0, started = 0, deadline = 0, startup_deadline = 0;
    bool healthy = false;
    bool managed() const { return !managed_spec.empty(); }
    managed_pool::Spec policy() const { return managed_pool::Spec::parse(managed_pool::split(managed_spec, ' ')); }
    bool active() const { return phase == "pending" || phase == "running"; }
    static State load(const fs::path& path) {
        if (!fs::exists(path)) return {};
        std::ifstream file(path); std::string header, spec, extra;
        require(bool(std::getline(file, header)) && bool(std::getline(file, spec)) &&
                spec.size() <= 8192, "invalid durable state");
        auto f = split(header, '\t');
        require((f.size() == 6 && f[0] == "v1") || (f.size() == 13 && f[0] == "v2"), "invalid durable state header");
        State s; s.phase = f[1]; s.job = f[2]; s.generation = f[3];
        auto attempts = number(f[4]);
        require(attempts <= 10, "invalid attempt count");
        s.attempts = int(attempts);
        auto exit = f[5] == "-1" ? -1 : number(f[5]);
        require(exit <= 255, "invalid exit code");
        s.last_exit = int(exit); s.spec = spec;
        if (f[0] == "v2") {
            s.uid_counter = managed_pool::integer(f[6], 10999, 59999);
            s.assigned_uid = managed_pool::integer(f[7], 0, 59999);
            s.started = number(f[8]); s.deadline = number(f[9]); s.startup_deadline = number(f[10]);
            require(f[11] == "0" || f[11] == "1", "invalid health");
            s.healthy = f[11] == "1"; s.reason = f[12];
            require(s.reason == "-" || identifier(s.reason), "invalid terminal reason");
            require(bool(std::getline(file, s.managed_spec)) && s.managed_spec.size() <= 2048,
                    "invalid managed state");
            if (s.managed()) {
                auto policy = s.policy();
                require(policy.generation == s.generation && policy.job == s.job &&
                        s.assigned_uid >= 11000 && s.assigned_uid <= s.uid_counter &&
                        s.attempts <= policy.attempts, "managed identity conflict");
            } else require(s.assigned_uid == 0, "invalid legacy UID");
        }
        require(!std::getline(file, extra), "unexpected state data");
        require(s.phase == "idle" || s.phase == "pending" || s.phase == "running" ||
                s.phase == "failed" || s.phase == "completed" || s.phase == "stopped", "invalid phase");
        require((s.phase == "idle" && s.job == "-" && s.generation == "-" && s.attempts == 0 && spec.empty()) ||
                (s.phase != "idle" && identifier(s.job) && identifier(s.generation) && !spec.empty()),
                "invalid state identity");
        return s;
    }
    void save(const fs::path& dir) const {
        auto tmp = dir / "state.tmp";
        Fd fd(open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
        write_all(fd.fd, "v2\t" + phase + "\t" + job + "\t" + generation + "\t" +
                  std::to_string(attempts) + "\t" + std::to_string(last_exit) + "\t" +
                  std::to_string(uid_counter) + "\t" + std::to_string(assigned_uid) + "\t" +
                  std::to_string(started) + "\t" + std::to_string(deadline) + "\t" +
                  std::to_string(startup_deadline) + "\t" + (healthy ? "1" : "0") + "\t" +
                  reason + "\n" + spec + "\n" + managed_spec + "\n");
        require(fsync(fd.fd) == 0, "state fsync failed");
        require(rename(tmp.c_str(), (dir / "state").c_str()) == 0, "state rename failed");
        Fd directory(open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
        require(fsync(directory.fd) == 0, "state directory fsync failed");
    }
};
struct Service {
    fs::path state_dir, socket_path, work_dir, cgroup;
    Limits limits;
    std::map<std::string, Job> allowed;
    State state;
    pid_t child = -1;
    bool recycle = false;
    steady_clock::time_point ready = steady_clock::now();
    steady_clock::time_point next_probe = steady_clock::now();
    steady_clock::time_point monotonic_deadline = steady_clock::time_point::max();
    int health_failures = 0;
    std::string slot = env("NGINX_QA_SUPERVISOR_SLOT", "-");
    bool managed_only = env("NGINX_QA_SUPERVISOR_MANAGED_ONLY", "0") == "1";
    std::string incarnation = "-";
    void load_incarnation() {
        auto path=state_dir/"executor-id";
        if (!fs::exists(path)) {
            Fd random(open("/dev/urandom",O_RDONLY|O_CLOEXEC));
            unsigned char raw[16]; size_t done=0;
            while (done<sizeof raw) {
                auto n=read(random.fd,raw+done,sizeof raw-done);
                if (n<0 && errno==EINTR) continue;
                require(n>0,"random read failed"); done+=size_t(n);
            }
            static const char hex[]="0123456789abcdef";
            std::string value; for (auto c:raw) {value+=hex[c>>4]; value+=hex[c&15];}
            auto tmp=state_dir/"executor-id.tmp";
            Fd fd(open(tmp.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC|O_NOFOLLOW,0600));
            write_all(fd.fd,value+"\n");
            require(fsync(fd.fd)==0 && rename(tmp.c_str(),path.c_str())==0,"executor ID persistence failed");
            Fd dir(open(state_dir.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC));
            require(fsync(dir.fd)==0,"executor ID directory fsync failed");
        }
        incarnation=read_line(path);
        require(incarnation.size()==32 && incarnation.find_first_not_of("0123456789abcdef")==std::string::npos,
                "invalid executor identity");
    }
    bool collected_generation(const std::string& generation) const {
        const fs::path gate=env("NGINX_QA_MANAGED_RESULT_ROOT","/managed-results");
        if (!identifier(generation)) return false;
        Fd fd(open(gate.c_str(),O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC));
        if(fd.fd<0)return false;
        struct stat st{};
        if(fstatat(fd.fd,(generation+".collected").c_str(),&st,AT_SYMLINK_NOFOLLOW)!=0)return false;
        if(!S_ISREG(st.st_mode)||st.st_nlink!=1)return false;
#ifndef SUPERVISOR_TEST
        if(st.st_uid!=0||st.st_gid!=control_gid||(st.st_mode&0777)!=0640)return false;
#endif
        return true;
    }
    void bind_work_volume() {
        if (!managed_only) return;
        const auto marker=work_dir/".executor-id";
        const auto temporary=work_dir/".executor-id.tmp";
        if (!fs::exists(marker)) {
            // An existing workspace may belong to a state volume that was
            // deleted/restored. Never reset the monotonic UID allocator into it.
            for (const auto& entry:fs::directory_iterator(work_dir))
                require(entry.path()==temporary, "unbound nonempty executor work volume");
            Fd fd(open(temporary.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC|O_NOFOLLOW,0600));
            write_all(fd.fd,incarnation+"\n");
            require(fsync(fd.fd)==0&&rename(temporary.c_str(),marker.c_str())==0,"work identity persistence failed");
            Fd dir(open(work_dir.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC));
            require(fsync(dir.fd)==0,"work identity directory fsync failed");
        }
        struct stat st{};
        require(lstat(marker.c_str(),&st)==0&&S_ISREG(st.st_mode)&&(st.st_mode&0777)==0600,
                "invalid work volume identity");
#ifndef SUPERVISOR_TEST
        require(st.st_uid==0&&st.st_gid==0,"work volume marker owner mismatch");
#endif
        require(read_line(marker)==incarnation,"executor state/work volume identity mismatch");
        // Streaming validation, bounded by the finite UID range. Detect an old
        // state snapshot that would otherwise recycle a previous worker UID.
        for(const auto& entry:fs::directory_iterator(work_dir)) {
            const auto path=entry.path();
            if(path==marker)continue;
            const auto name=path.filename().string();
            auto rc=lstat(path.c_str(),&st);
            // A terminal archived generation may be removed concurrently
            // by GC. Only an authoritative tombstone excuses disappearance.
            if(rc!=0&&errno==ENOENT&&collected_generation(name))continue;
            require(identifier(name)&&rc==0&&S_ISDIR(st.st_mode)&&
                (st.st_mode&0777)==0700&&state.phase!="idle","orphan executor workspace");
#ifndef SUPERVISOR_TEST
            if(st.st_uid==0&&st.st_gid==0) {
                require(path.filename()==state.generation&&state.managed()&&fs::is_empty(path),
                        "orphan root-owned workspace");
            } else require(st.st_uid>=11000&&st.st_uid<=static_cast<uid_t>(state.uid_counter)&&st.st_gid==st.st_uid,
                           "workspace UID history exceeds executor state");
#endif
        }
    }
    int attempt_budget(const State& s, const Job& job) const {
        return s.managed() ? int(std::min<long long>(s.policy().attempts, job.max_attempts)) : job.max_attempts;
    }
    long long current_time() const { return managed_pool::now_seconds(); }
    void update_deadline() {
        if (state.managed() && state.deadline > 0) {
            const auto remaining = std::max(0LL, state.deadline - current_time());
            monotonic_deadline = steady_clock::now() + seconds(std::min(remaining, state.policy().wall));
        } else monotonic_deadline = steady_clock::time_point::max();
    }
    fs::path generation_work() const { return state.managed() ? work_dir / state.generation : work_dir; }
    void prepare_workspace() {
        if (!state.managed()) return;
        auto path = generation_work();
        if (mkdir(path.c_str(), 0700) != 0) require(errno == EEXIST, "work directory creation failed");
        struct stat st{};
        require(lstat(path.c_str(), &st) == 0 && S_ISDIR(st.st_mode) && (st.st_mode & 0777) == 0700,
                "unsafe generation workspace");
#ifndef SUPERVISOR_TEST
        // Recovery from a crash between mkdir and chown is safe only for a
        // root-owned, empty directory that was never delivered to a worker.
        if (st.st_uid == 0 && st.st_gid == 0 && fs::is_empty(path)) {
            require(chown(path.c_str(), uid_t(state.assigned_uid), gid_t(state.assigned_uid)) == 0, "work owner failed");
            require(lstat(path.c_str(), &st) == 0, "work stat failed");
        }
        require(st.st_uid == uid_t(state.assigned_uid) && st.st_gid == gid_t(state.assigned_uid), "generation owner mismatch");
#endif
        Fd dir(open(work_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
        require(fsync(dir.fd) == 0, "work directory fsync failed");
    }
    bool port_free(int port) const {
        int sock = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (sock < 0) return false;
        Fd fd(sock);
        sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        int reuse=1;
        if (setsockopt(fd.fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) != 0) return false;
        return bind(fd.fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) == 0;
    }
    bool probe(const managed_pool::Spec& p) const {
        // Bounded local HTTP check. The net namespace is private and only
        // this single process tree may open a listening TCP socket.
        int raw = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
        if (raw < 0) return false;
        Fd fd(raw);
        sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(int(p.port));
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        int rc = connect(fd.fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr);
        if (rc < 0 && errno != EINPROGRESS) return false;
        pollfd poller{fd.fd, POLLOUT, 0};
        if (poll(&poller, 1, 150) <= 0) return false;
        int error=0; socklen_t len=sizeof error;
        if (getsockopt(fd.fd,SOL_SOCKET,SO_ERROR,&error,&len)!=0 || error) return false;
        const auto request = "GET " + p.health + " HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
        if (send(fd.fd, request.data(), request.size(), MSG_NOSIGNAL) != ssize_t(request.size())) return false;
        std::string line;
        const auto end = steady_clock::now() + milliseconds(200);
        while (line.size() < 256 && steady_clock::now() < end) {
            poller.events = POLLIN; poller.revents = 0;
            auto ms = duration_cast<milliseconds>(end - steady_clock::now()).count();
            if (poll(&poller, 1, int(std::max(1LL, static_cast<long long>(ms)))) <= 0) break;
            char buf[256]; auto n = read(fd.fd, buf, sizeof buf);
            if (n <= 0) break;
            line.append(buf, size_t(n));
            if (line.find("\r\n") != std::string::npos)
                return line.size() >= 13 &&
                    (line.compare(0,9,"HTTP/1.0 ") == 0 || line.compare(0,9,"HTTP/1.1 ") == 0) &&
                    line[9] == '2' && line[10] >= '0' && line[10] <= '9' &&
                    line[11] >= '0' && line[11] <= '9' &&
                    (line[12] == ' ' || line[12] == '\r');
        }
        return false;
    }
    void failed_attempt(const std::string& why, int exit) {
        State next = state; next.healthy = false; next.reason = why; next.last_exit = exit;
        next.phase = (current_time() >= next.deadline ||
                      steady_clock::now() >= monotonic_deadline ||
                      next.attempts >= attempt_budget(next, allowed.at(next.job))) ? "failed" : "pending";
        persist(next); recycle = true;
    }
    void monitor() {
        if (!state.managed() || !state.active()) return;
        if (state.deadline > 0 && (current_time() >= state.deadline || steady_clock::now() >= monotonic_deadline)) {
            State next=state; next.phase="failed"; next.healthy=false; next.reason="wall_timeout"; next.last_exit=124;
            persist(next); recycle=true; return;
        }
        if (state.phase != "running" || child <= 0 || steady_clock::now() < next_probe) return;
        next_probe = steady_clock::now() + milliseconds(250);
        auto policy=state.policy();
        if (probe(policy)) {
            health_failures=0;
            if (!state.healthy) { State next=state; next.healthy=true; persist(next); }
        } else {
            ++health_failures;
            if ((!state.healthy && current_time() >= state.startup_deadline) ||
                (state.healthy && health_failures >= 3)) failed_attempt("health_timeout", 124);
        }
    }
    std::string inspect() const {
        // TSV only for the trusted pool control channel; no arbitrary strings.
        return managed_pool::join({"v1",slot,state.phase,state.generation,state.job,
            std::to_string(child > 0 ? child : 0),std::to_string(state.attempts),std::to_string(state.last_exit),
            state.healthy ? "1" : "0",std::to_string(state.started),std::to_string(state.deadline),state.reason,
            std::to_string(limits.quota),std::to_string(limits.period),std::to_string(limits.memory),
            std::to_string(limits.pids),state.managed() ? "1" : "0",incarnation}, '\t') + "\n";
    }

    void persist(State next) { next.save(state_dir); state = std::move(next); }
    void recover() {
        if (!state.active()) return;
        auto it = allowed.find(state.job);
        State next = state;
        next.healthy = false;
        if (it == allowed.end() || it->second.spec != state.spec ||
            state.attempts >= attempt_budget(state,it->second) ||
            (state.managed() && (!state.policy().fits(limits.quota,limits.period,limits.memory,limits.pids) ||
            (state.deadline && current_time() >= state.deadline)))) {
            next.phase = "failed"; next.reason = "recovery_exhausted";
        } else {
            next.phase = "pending";
            ready = steady_clock::now() + seconds(state.managed() ? state.policy().backoff : std::min(5, state.attempts));
            if (state.phase == "running" && state.managed()) next.reason = "interrupted";
        }
        persist(next);
        update_deadline();
    }
    std::string status() const {
        std::ostringstream out;
        out << "{\"ok\":true,\"phase\":" << json(state.phase)
            << ",\"job\":" << json(state.job) << ",\"generation\":" << json(state.generation)
            << ",\"attempts\":" << state.attempts << ",\"last_exit\":" << state.last_exit
            << ",\"pid\":" << (child > 0 ? child : 0)
            << ",\"cpu_quota_us\":" << limits.quota << ",\"cpu_period_us\":" << limits.period
            << ",\"memory_limit_bytes\":" << limits.memory << ",\"pids_limit\":" << limits.pids
            << ",\"swap_limit_bytes\":" << limits.swap
            << ",\"slot\":" << json(slot) << ",\"healthy\":" << (state.healthy ? "true" : "false")
            << ",\"started_epoch\":" << state.started << ",\"deadline_epoch\":" << state.deadline
            << ",\"reason\":" << json(state.reason);
        try { auto current = number(read_line(cgroup / "memory.current")); out << ",\"memory_current_bytes\":" << current; }
        catch (const std::exception&) {} // monitoring is optional, quota verification is not
        out << "}\n";
        return out.str();
    }
    static std::string error(const char* code) { return std::string("{\"ok\":false,\"error\":\"") + code + "\"}\n"; }
    std::string command(const std::string& request) {
        auto f = split(request, ' ');
        if (f.size() == 1 && f[0] == "status") return status();
        if (f.size() == 1 && f[0] == "inspect") return inspect();
        if (f.size() == 2 && f[0] == "supports" && identifier(f[1])) {
            auto it=allowed.find(f[1]);
            return it == allowed.end() ? "missing\n" : "available\t"+std::to_string(it->second.max_attempts)+"\n";
        }
        if ((f.size() == 17 || f.size() == 21) && (f[0] == "managed-start" || f[0] == "managed-cancel") &&
            (f[1] == "-" || identifier(f[1]))) {
            if (!managed_only || !identifier(slot)) return error("managed_only");
            managed_pool::Spec policy;
            try { policy=managed_pool::Spec::parse(f,2); }
            catch (const std::exception&) { return error("invalid_command"); }
            if (state.generation == policy.generation)
                return state.managed_spec == policy.wire() ? status() : error("generation_conflict");
            if (state.generation != f[1]) return error("generation_conflict");
            if (state.active()) return error("busy");
            auto it=allowed.find(policy.job);
            bool cancelled=f[0]=="managed-cancel";
            if (!cancelled && it == allowed.end()) return error("unknown_job");
            if (!cancelled && !policy.fits(limits.quota,limits.period,limits.memory,limits.pids)) return error("limits");
            if (!cancelled && state.uid_counter >= 59999) return error("workspace_exhausted");
            State next;
            next.phase=cancelled ? "stopped" : "pending";
            next.reason=cancelled ? "operator_stopped" : "-";
            next.job=policy.job; next.generation=policy.generation;
            next.spec=it==allowed.end() ? "cancelled" : it->second.spec;
            next.managed_spec=policy.wire(); next.uid_counter=std::min(59999LL,state.uid_counter+1); next.assigned_uid=next.uid_counter;
            persist(next); ready=steady_clock::now(); update_deadline();
            return status();
        }
        if (f.size() == 4 && f[0] == "start" && identifier(f[1]) && identifier(f[2]) && (f[3] == "-" || identifier(f[3]))) {
            if (managed_only) return error("managed_only");
            if (state.generation == f[2]) return state.job == f[1] ? status() : error("generation_conflict");
            if (state.generation != f[3]) return error("generation_conflict");
            if (state.active()) return error("busy");
            auto it = allowed.find(f[1]);
            if (it == allowed.end()) return error("unknown_job");
            State next; next.phase = "pending"; next.job = f[1]; next.generation = f[2]; next.spec = it->second.spec;
            persist(next); ready = steady_clock::now();
            return status();
        }
        if (f.size() == 2 && f[0] == "stop" && identifier(f[1])) {
            if (state.generation != f[1]) return error("generation_conflict");
            if (!state.active()) return status();
            State next = state; next.phase = "stopped"; next.healthy = false; next.reason = "operator_stopped";
            persist(next); recycle = true;
            return status();
        }
        return error("invalid_command");
    }
    [[noreturn]] static void worker_error(const char* stage, int code = 126) {
        // No argv or credential data in logs; only the failed setup stage.
        const int saved = errno;
        dprintf(STDERR_FILENO, "managed-supervisor: worker %s failed (errno %d)\n", stage, saved);
        _exit(code);
    }
    // Only the supervisor can traverse the artifact gate. The unprivileged
    // attempt receives one open, immutable content-addressed bundle descriptor.
    int open_artifact(const managed_pool::Spec& p) const {
        if (p.artifact.empty()) return -1;
        auto root=fs::path(env("NGINX_QA_MANAGED_ARTIFACT_ROOT","/managed-artifacts"));
        Fd gate(open(root.c_str(), O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC));
        struct stat st{};
        require(fstat(gate.fd,&st)==0 && S_ISDIR(st.st_mode),"invalid artifact gate");
#ifndef SUPERVISOR_TEST
        require(st.st_uid==0 && st.st_gid==control_gid && (st.st_mode&0777)==0770,
                "artifact gate is not private");
#endif
        int fd=openat(gate.fd,(p.artifact+".bundle").c_str(),O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
        if(fd<0) throw std::runtime_error("workspace bundle missing");
        if(fstat(fd,&st)!=0 || !S_ISREG(st.st_mode) || st.st_size<=0 || st.st_size>2147483648LL) {
            close(fd); throw std::runtime_error("invalid workspace bundle");
        }
        return fd;
    }
    static void workspace_command(std::vector<std::string> args, const std::vector<char*>& envp,
                                  bool quiet=false) {
        std::vector<char*> argv;
        for(auto& a:args) argv.push_back(a.data());
        argv.push_back(nullptr);
        pid_t p=fork();
        if(p==0) {
            if(quiet) {
                int nullfd=open("/dev/null",O_WRONLY|O_CLOEXEC);
                if(nullfd<0||dup2(nullfd,STDOUT_FILENO)<0||dup2(nullfd,STDERR_FILENO)<0) _exit(126);
                close(nullfd);
            }
            execve(argv[0],argv.data(),envp.data()); _exit(127);
        }
        require(p>0,"workspace command fork failed");
        int code=0; pid_t waited;
        do { waited=waitpid(p,&code,0); } while(waited<0&&errno==EINTR);
        require(waited==p&&WIFEXITED(code)&&WEXITSTATUS(code)==0,"workspace command failed");
    }
    void stage_git(const managed_pool::Spec& p,int artifact_fd,
                   const std::vector<char*>& envp) const {
        const auto root=generation_work(), repo=root/"repo", temp=root/"repo.pending";
        const auto input=root/"source.bundle", check=root/"source.sha256";
        auto git=[&](std::vector<std::string> args) {
            std::vector<std::string> cmd{"/usr/bin/git","-c","core.hooksPath=/dev/null",
                "-c","protocol.file.allow=always","-c","protocol.ext.allow=never"};
            cmd.insert(cmd.end(),args.begin(),args.end()); workspace_command(cmd,envp,true);
        };
        // No process from a previous attempt survives the namespace fence.
        // Publish the checkout only after every Git operation succeeds.
        if(!fs::exists(repo)) {
            fs::remove_all(temp); fs::remove(input); fs::remove(check);
            Fd out(open(input.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600));
            char buf[65536]; ssize_t n;
            while((n=read(artifact_fd,buf,sizeof buf))!=0) {
                if(n<0&&errno==EINTR) continue;
                require(n>0,"bundle read failed"); write_all(out.fd,std::string(buf,size_t(n)));
            }
            require(fsync(out.fd)==0,"bundle sync failed");
            { Fd sum(open(check.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600));
              write_all(sum.fd,p.artifact+"  "+input.string()+"\n"); }
            workspace_command({"/usr/bin/sha256sum","--check",check.string()},envp,true);
            git({"clone","--no-checkout","--no-hardlinks","--",input.string(),temp.string()});
            git({"-C",temp.string(),"checkout","-B",p.branch,p.head});
            git({"-C",temp.string(),"remote","remove","origin"});
            fs::rename(temp,repo);
            Fd dir(open(root.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC)); require(fsync(dir.fd)==0,"checkout sync failed");
        }
        fs::remove(input); fs::remove(check);
        struct stat st{};
        require(lstat(repo.c_str(),&st)==0&&S_ISDIR(st.st_mode)&&
                lstat((repo/".git").c_str(),&st)==0&&S_ISDIR(st.st_mode),"invalid isolated Git workspace");
        // Preserve work in progress and descendant commits on retry; never
        // reset a workspace that may contain a completed worker mutation.
        require(read_line(repo/".git"/"HEAD")=="ref: refs/heads/"+p.branch,"workspace branch changed");
        git({"-C",repo.string(),"merge-base","--is-ancestor",p.head,"HEAD"});
        auto current=fs::canonical(repo/p.cwd);
        auto relative=current.lexically_relative(fs::canonical(repo));
        require(!relative.empty()&&*relative.begin()!=".."&&fs::is_directory(current),"workspace cwd escape");
        require(chdir(current.c_str())==0,"workspace cwd failed");
    }
    [[noreturn]] void execute(const Job& job, pid_t parent, int artifact_fd) const {
        // All retained descriptors are CLOEXEC; do not pass API or database credentials.
        if (setsid() < 0) worker_error("setsid");
#ifndef SUPERVISOR_TEST
        uid_t uid = state.managed() ? uid_t(state.assigned_uid) : worker_uid;
        if (setgroups(0, nullptr) < 0 || setgid(uid) < 0 || setuid(uid) < 0 ||
            getuid() != uid || geteuid() != uid) worker_error("drop privileges");
#endif
        // /work belongs to the unprivileged worker. PID1 intentionally lacks
        // CAP_DAC_OVERRIDE, so chdir only AFTER switching to that identity.
        if (chdir(generation_work().c_str()) < 0) worker_error("chdir work");
        if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0 ||
            prctl(PR_SET_PDEATHSIG, SIGKILL) < 0 || getppid() != parent) worker_error("parent fence");
        struct rlimit core{0, 0}; if (setrlimit(RLIMIT_CORE, &core) < 0) worker_error("core limit");
        if (state.managed()) {
            // Hard per-file process limit; aggregate volume limits are handled
            // by storage admission/watchdog and optional host FS quota.
            const auto bytes=managed_pool::integer(env("NGINX_QA_EXECUTOR_FILE_BYTES","2147483648"),16777216,1099511627776LL);
            struct rlimit file_limit{static_cast<rlim_t>(bytes),static_cast<rlim_t>(bytes)};
            if(setrlimit(RLIMIT_FSIZE,&file_limit)<0)worker_error("file limit");
        }
        signal(SIGTERM, SIG_DFL); signal(SIGINT, SIG_DFL); signal(SIGPIPE, SIG_DFL);
        umask(0077);
        // No control socket, state lock or listening socket survives exec.
        std::vector<char*> argv;
        for (auto& arg : job.argv) argv.push_back(const_cast<char*>(arg.c_str()));
        argv.push_back(nullptr);
        std::vector<std::string> variables{"PATH=/usr/bin:/bin", "HOME="+generation_work().string(), "LANG=C.UTF-8"};
        if (state.managed()) {
            auto p=state.policy();
            variables.insert(variables.end(),{
                "NGINX_QA_MANAGED_HOST=127.0.0.1","NGINX_QA_MANAGED_PORT="+std::to_string(p.port),
                "NGINX_QA_MANAGED_PROJECT_ID="+p.project,"NGINX_QA_MANAGED_SPRINT_ID="+p.sprint,
                "NGINX_QA_MANAGED_ASSIGNMENT_ID="+p.assignment,"NGINX_QA_MANAGED_PROCESS_ID="+p.process,
                "NGINX_QA_MANAGED_LAUNCH_NONCE="+p.generation,
                "NGINX_QA_MANAGED_RUNTIME_ROOT="+generation_work().string()});
        }
        if(state.managed()&&!state.policy().artifact.empty()) {
            variables.insert(variables.end(),{"GIT_CONFIG_NOSYSTEM=1","GIT_CONFIG_GLOBAL=/dev/null",
                "GIT_TERMINAL_PROMPT=0","GIT_TEMPLATE_DIR=/nonexistent",
                "NGINX_QA_MANAGED_WORKSPACE="+(generation_work()/"repo").string()});
        }
        std::vector<char*> clean_env; for (auto& v:variables) clean_env.push_back(v.data());
        clean_env.push_back(nullptr);
        if(artifact_fd>=0) {
            try { stage_git(state.policy(),artifact_fd,clean_env); }
            catch(const std::exception&) { worker_error("git workspace",126); }
            close(artifact_fd);
        }
        execve(argv[0], argv.data(), clean_env.data());
        worker_error("execve", 127);
    }
    void launch() {
        if (state.phase != "pending" || steady_clock::now() < ready || recycle || shutdown_requested) return;
        auto it = allowed.find(state.job);
        require(it != allowed.end() && it->second.spec == state.spec &&
                state.attempts < attempt_budget(state,it->second), "invalid launch intent");
        State next = state; next.phase = "running"; ++next.attempts; next.last_exit = -1;
        next.healthy=false; next.reason="-";
        if (next.managed()) {
            auto policy=next.policy();
            if (next.started == 0) { next.started=current_time(); next.deadline=next.started+policy.wall; }
            next.startup_deadline=std::min(next.deadline,current_time()+policy.startup);
            // Consume a durable attempt before touching the work directory or port.
            persist(next);
            update_deadline();
            try { prepare_workspace(); }
            catch (const std::exception& e) { std::cerr<<"managed workspace: "<<e.what()<<'\n'; failed_attempt("workspace_error",126); return; }
            if (!port_free(int(policy.port))) { failed_attempt("port_unavailable",126); return; }
            next_probe=steady_clock::now(); health_failures=0;
        } else persist(next); // durable before fork, including failed fork or killed PID 1
        int artifact_fd=-1;
        if(state.managed()) {
            try { artifact_fd=open_artifact(state.policy()); }
            catch(const std::exception&) { failed_attempt("workspace_artifact",126); return; }
        }
        const pid_t parent = getpid();
        child = fork();
        if (child == 0) execute(it->second, parent,artifact_fd);
        if(artifact_fd>=0) close(artifact_fd);
        if (child < 0) {
            if (state.managed()) failed_attempt("fork_failed",125);
            else { next=state; next.last_exit=125; next.phase="pending"; persist(next); recycle=true; }
        }
    }
    void reap() {
        int code = 0; pid_t pid;
        while ((pid = waitpid(-1, &code, WNOHANG)) > 0) {
            if (pid != child) continue; // reap adopted orphan descendants
            child = -1;
            State next = state;
            next.last_exit = WIFEXITED(code) ? WEXITSTATUS(code) : 128 + WTERMSIG(code);
            if (state.active()) {
                next.healthy=false;
                if (next.last_exit == 0 && (!next.managed() || state.healthy)) { next.phase="completed"; next.reason="completed"; }
                else {
                    next.phase = next.attempts >= attempt_budget(next,allowed.at(next.job)) ? "failed" : "pending";
                    next.reason=next.last_exit == 0 ? "exited_before_health" : "process_exit";
                }
                persist(next);
            }
            // No second launch in this PID namespace, even if a child used setsid.
            recycle = true;
        }
    }
    // Called only at PID1 startup, after the previous namespace and every
    // descendant have been fenced. The exporter executes as the old worker,
    // with exactly one open output descriptor (not access to the result gate).
    void export_completed_workspace() {
        if (!state.managed() || state.phase != "completed" || state.policy().artifact.empty()) return;
        const auto gate_path = fs::path(env("NGINX_QA_MANAGED_RESULT_ROOT", "/managed-results"));
#ifdef SUPERVISOR_TEST
        if (!fs::exists(gate_path)) return;
#endif
        Fd gate(open(gate_path.c_str(), O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC));
        struct stat st{};
        require(fstat(gate.fd,&st)==0 && S_ISDIR(st.st_mode), "invalid result gate");
#ifndef SUPERVISOR_TEST
        require(st.st_uid==0 && st.st_gid==control_gid && (st.st_mode&0777)==0750,
                "result gate is not private");
#endif
        const auto name=state.generation+".bundle", temp=state.generation+".pending",
                   failed=state.generation+".failed";
        const auto collected=state.generation+".collected";
        if(fstatat(gate.fd,collected.c_str(),&st,AT_SYMLINK_NOFOLLOW)==0) {
            // Only the dedicated GC can leave a root-owned durable receipt.
            require(S_ISREG(st.st_mode)&&st.st_nlink==1,"unsafe GC receipt");
#ifndef SUPERVISOR_TEST
            require(st.st_uid==0&&st.st_gid==control_gid&&(st.st_mode&0777)==0640,
                    "invalid GC receipt ownership");
#endif
            return;
        }
        require(errno==ENOENT,"GC receipt inspection failed");
        if (fstatat(gate.fd,name.c_str(),&st,AT_SYMLINK_NOFOLLOW)==0 ||
            fstatat(gate.fd,failed.c_str(),&st,AT_SYMLINK_NOFOLLOW)==0) return;
        unlinkat(gate.fd,temp.c_str(),0);
        Fd out(openat(gate.fd,temp.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600));
        const auto repo=generation_work()/"repo";
        const auto policy=state.policy();
        pid_t p=fork();
        if(p==0) {
            if(setsid()<0) _exit(126);
#ifndef SUPERVISOR_TEST
            const auto uid=uid_t(state.assigned_uid);
            if(setgroups(0,nullptr)<0||setgid(uid)<0||setuid(uid)<0||geteuid()!=uid) _exit(126);
#endif
            if(prctl(PR_SET_NO_NEW_PRIVS,1,0,0,0)<0) _exit(126);
            struct rlimit limit{2147483648ULL,2147483648ULL};
            if(setrlimit(RLIMIT_FSIZE,&limit)<0) _exit(126);
            signal(SIGTERM,SIG_DFL); signal(SIGPIPE,SIG_DFL);
            int nullfd=open("/dev/null",O_WRONLY|O_CLOEXEC);
            if(nullfd<0||dup2(nullfd,STDERR_FILENO)<0) _exit(126);
            close(nullfd);
            std::vector<std::string> variables{"PATH=/usr/bin:/bin", "HOME=/nonexistent",
                "GIT_CONFIG_NOSYSTEM=1","GIT_CONFIG_GLOBAL=/dev/null","GIT_TERMINAL_PROMPT=0",
                "GIT_NO_REPLACE_OBJECTS=1","GIT_ALLOW_PROTOCOL=file"};
            std::vector<char*> envp; for(auto& v:variables) envp.push_back(v.data()); envp.push_back(nullptr);
            try {
                require(read_line(repo/".git"/"HEAD")=="ref: refs/heads/"+policy.branch,"wrong result branch");
                auto git=[&](std::vector<std::string> args, bool quiet) {
                    std::vector<std::string> cmd{"/usr/bin/git","-c","core.hooksPath=/dev/null",
                         "-c","core.fsmonitor=false","-C",repo.string()};
                    cmd.insert(cmd.end(),args.begin(),args.end()); workspace_command(cmd,envp,quiet);
                };
                git({"merge-base","--is-ancestor",policy.head,"HEAD"},true);
                git({"diff-index","--quiet","HEAD","--"},true);
                if(dup2(out.fd,STDOUT_FILENO)<0) _exit(126);
                git({"bundle","create","-","HEAD"},false);
                _exit(0);
            } catch(...) { _exit(126); }
        }
        int status=0; bool success=false, reaped=false;
        if(p>0) {
            auto end=steady_clock::now()+seconds(120);
            while(!shutdown_requested&&steady_clock::now()<end) {
                const auto waited=waitpid(p,&status,WNOHANG);
                if(waited==p) { reaped=true; success=WIFEXITED(status)&&WEXITSTATUS(status)==0; break; }
                if(waited<0&&errno!=EINTR) break;
                usleep(100000);
            }
            // Always kill any remaining exporter process group. No next
            // generation starts until this exporter has finished.
            if(!reaped) {
                kill(-p,SIGKILL); kill(p,SIGKILL);
                while(waitpid(p,&status,0)<0&&errno==EINTR) {}
            }
        }
#ifndef SUPERVISOR_TEST
        // Git configuration belongs to the old worker and could have started
        // helpers outside the exporter session. PID1 is alone in this dedicated
        // namespace; drain every descendant before publishing its output.
        require(getpid()==1,"result export requires isolated PID1");
        if(kill(-1,SIGKILL)<0) require(errno==ESRCH,"result descendant fence failed");
        while(waitpid(-1,&status,0)>=0||errno==EINTR) {}
        require(errno==ECHILD,"result descendant reap failed");
#endif
        if(shutdown_requested) { unlinkat(gate.fd,temp.c_str(),0); return; }
        success=success&&fstat(out.fd,&st)==0&&st.st_size>0&&st.st_size<=2147483648LL;
        if(!success) {
            require(ftruncate(out.fd,0)==0,"result error marker");
        }
#ifndef SUPERVISOR_TEST
        require(fchown(out.fd,0,control_gid)==0,"result owner");
#endif
        require(fchmod(out.fd,0640)==0&&fsync(out.fd)==0&&
            renameat(gate.fd,temp.c_str(),gate.fd,(success?name:failed).c_str())==0&&fsync(gate.fd)==0,
            "result publication failed");
    }
    void serve(bool stdio = false) {
        Fd lock(open((state_dir / "lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600));
        require(flock(lock.fd, LOCK_EX | LOCK_NB) == 0, "another supervisor owns this state");
        state = State::load(state_dir / "state");
        load_incarnation();
        require(managed_only == identifier(slot), "invalid slot configuration");
        require(!managed_only || state.phase == "idle" || state.managed(), "legacy state on pool executor");
        require(managed_only || !state.managed(), "managed state on compatibility executor");
        bind_work_volume();
        recover();
        export_completed_workspace();
#ifdef SUPERVISOR_TEST
        if (stdio) {
            while (!shutdown_requested && !recycle) {
                reap(); if (recycle) break;
                monitor(); if (recycle) break;
                launch(); if (recycle) break;
                pollfd p{STDIN_FILENO, POLLIN, 0};
                int n = poll(&p, 1, 100);
                if (n < 0 && errno == EINTR) continue;
                require(n >= 0, "test poll failed");
                if (n > 0 && (p.revents & POLLIN)) {
                    std::string line; if (!std::getline(std::cin, line)) break;
                    std::cout << command(line) << std::flush;
                } else if (n > 0 && (p.revents & POLLHUP)) break;
            }
            finish();
            return;
        }
#else
        (void)stdio;
#endif
        Fd listener(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
        auto addr = address(socket_path);
        if (unlink(socket_path.c_str()) != 0) require(errno == ENOENT, "stale socket removal failed");
        require(bind(listener.fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) == 0, "bind failed");
#ifndef SUPERVISOR_TEST
        require(chown(socket_path.c_str(), 0, control_gid) == 0, "socket group failed");
#endif
        require(chmod(socket_path.c_str(), 0660) == 0 && listen(listener.fd, 16) == 0, "listen failed");
        while (!shutdown_requested && !recycle) {
            reap(); if (recycle) break;
            monitor(); if (recycle) break;
            launch(); if (recycle) break;
            pollfd p{listener.fd, POLLIN, 0};
            int n = poll(&p, 1, 100);
            if (n < 0 && errno == EINTR) continue;
            require(n >= 0, "poll failed");
            if (n > 0 && (p.revents & POLLIN)) {
                int raw = accept4(listener.fd, nullptr, nullptr, SOCK_CLOEXEC);
                if (raw < 0 && errno == EINTR) continue;
                Fd client(raw); timeout(client.fd);
                std::string request;
                try { request = receive(client.fd, 2048); }
                catch (const std::exception&) { try { write_all(client.fd, error("invalid_command")); } catch (...) {} continue; }
                // Do not swallow persistence failures: fail closed and restart namespace.
                auto response = command(request);
                try { write_all(client.fd, response); } catch (const std::exception&) {} // retry by generation
            }
        }
        finish();
        unlink(socket_path.c_str());
    }
    void finish() {
        if (child > 0) {
            kill(-child, SIGTERM); kill(child, SIGTERM); // child may not have called setsid yet
            for (int i = 0; i < 20; ++i) {
                int code;
                if (waitpid(child, &code, WNOHANG) == child) { child = -1; break; }
                usleep(100000);
            }
            if (child > 0) { kill(-child, SIGKILL); kill(child, SIGKILL); }
        }
        // PID 1 exit is the final fence: the kernel kills ALL remaining processes,
        // even escaped process groups. Docker restarts us with durable desired state.
    }
};
int ctl(const fs::path& path, const std::string& request) {
    Fd client(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0)); timeout(client.fd);
    auto addr = address(path);
    require(connect(client.fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) == 0, "supervisor unavailable");
    write_all(client.fd, request + "\n");
    auto result = receive(client.fd, 4096); std::cout << result << '\n';
    return result.rfind("{\"ok\":true", 0) == 0 ? 0 : 2;
}
} // namespace

int main(int argc, char** argv) {
    try {
        signal(SIGPIPE, SIG_IGN); signal(SIGTERM, on_signal); signal(SIGINT, on_signal);
        fs::path state = "/state", sock = "/control/supervisor.sock", work = "/work",
                 manifest = "/config/jobs.tsv", job_root = "/jobs", cgroup = "/sys/fs/cgroup";
        if (env("NGINX_QA_SUPERVISOR_MANAGED_ONLY","0") == "1") work="/poolwork";
#ifdef SUPERVISOR_TEST
        state = env("SUPERVISOR_TEST_STATE", "/state"); sock = env("SUPERVISOR_TEST_SOCKET", "/control/supervisor.sock");
        work = env("SUPERVISOR_TEST_WORK", "/work"); manifest = env("SUPERVISOR_TEST_MANIFEST", "/config/jobs.tsv");
        job_root = env("SUPERVISOR_TEST_JOBS", "/jobs"); cgroup = env("SUPERVISOR_TEST_CGROUP", "/sys/fs/cgroup");
#endif
        if (argc >= 3 && std::string(argv[1]) == "--ctl") {
            std::string request = argv[2]; for (int i = 3; i < argc; ++i) request += " " + std::string(argv[i]);
            return ctl(sock, request);
        }
        bool test_stdio = false;
#ifdef SUPERVISOR_TEST
        test_stdio = argc == 2 && std::string(argv[1]) == "--test-stdio";
#endif
        require(argc == 1 || test_stdio, "usage: managed-supervisor [--ctl status|start JOB GENERATION PREVIOUS|stop GENERATION]");
#ifndef SUPERVISOR_TEST
        require(getpid() == 1 && geteuid() == 0, "supervisor must be root PID 1 in dedicated container");
#else
        require(prctl(PR_SET_CHILD_SUBREAPER, 1) == 0, "subreaper failed");
#endif
        umask(0077);
        auto limit = Limits::read(cgroup);
        Service service{state, sock, work, cgroup, limit, jobs(manifest, job_root), State{}};
        service.serve(test_stdio);
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "managed-supervisor: " << e.what() << '\n'; return 1;
    }
}
