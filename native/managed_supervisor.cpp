// Linux Server Edition execution authority. Runs as PID 1 in a dedicated
// cgroup/PID namespace; restarting that namespace is our process-tree fence.
#include <algorithm>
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
    bool active() const { return phase == "pending" || phase == "running"; }
    static State load(const fs::path& path) {
        if (!fs::exists(path)) return {};
        std::ifstream file(path); std::string header, spec, extra;
        require(bool(std::getline(file, header)) && bool(std::getline(file, spec)) &&
                !std::getline(file, extra) && spec.size() <= 8192, "invalid durable state");
        auto f = split(header, '\t');
        require(f.size() == 6 && f[0] == "v1", "invalid durable state header");
        State s; s.phase = f[1]; s.job = f[2]; s.generation = f[3];
        auto attempts = number(f[4]);
        require(attempts <= 10, "invalid attempt count");
        s.attempts = int(attempts);
        auto exit = f[5] == "-1" ? -1 : number(f[5]);
        require(exit <= 255, "invalid exit code");
        s.last_exit = int(exit); s.spec = spec;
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
        write_all(fd.fd, "v1\t" + phase + "\t" + job + "\t" + generation + "\t" +
                  std::to_string(attempts) + "\t" + std::to_string(last_exit) + "\n" + spec + "\n");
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

    void persist(State next) { next.save(state_dir); state = std::move(next); }
    void recover() {
        if (!state.active()) return;
        auto it = allowed.find(state.job);
        State next = state;
        if (it == allowed.end() || it->second.spec != state.spec || state.attempts >= it->second.max_attempts) {
            next.phase = "failed";
        } else {
            next.phase = "pending";
            ready = steady_clock::now() + seconds(std::min(5, state.attempts));
        }
        persist(next);
    }
    std::string status() const {
        std::ostringstream out;
        out << "{\"ok\":true,\"phase\":" << json(state.phase)
            << ",\"job\":" << json(state.job) << ",\"generation\":" << json(state.generation)
            << ",\"attempts\":" << state.attempts << ",\"last_exit\":" << state.last_exit
            << ",\"pid\":" << (child > 0 ? child : 0)
            << ",\"cpu_quota_us\":" << limits.quota << ",\"cpu_period_us\":" << limits.period
            << ",\"memory_limit_bytes\":" << limits.memory << ",\"pids_limit\":" << limits.pids
            << ",\"swap_limit_bytes\":" << limits.swap;
        try { auto current = number(read_line(cgroup / "memory.current")); out << ",\"memory_current_bytes\":" << current; }
        catch (const std::exception&) {} // monitoring is optional, quota verification is not
        out << "}\n";
        return out.str();
    }
    static std::string error(const char* code) { return std::string("{\"ok\":false,\"error\":\"") + code + "\"}\n"; }
    std::string command(const std::string& request) {
        auto f = split(request, ' ');
        if (f.size() == 1 && f[0] == "status") return status();
        if (f.size() == 4 && f[0] == "start" && identifier(f[1]) && identifier(f[2]) && (f[3] == "-" || identifier(f[3]))) {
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
            State next = state; next.phase = "stopped";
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
    [[noreturn]] void execute(const Job& job, pid_t parent) const {
        // All retained descriptors are CLOEXEC; do not pass API or database credentials.
        if (setsid() < 0) worker_error("setsid");
#ifndef SUPERVISOR_TEST
        if (setgroups(0, nullptr) < 0 || setgid(worker_uid) < 0 || setuid(worker_uid) < 0 ||
            getuid() != worker_uid || geteuid() != worker_uid) worker_error("drop privileges");
#endif
        // /work belongs to the unprivileged worker. PID1 intentionally lacks
        // CAP_DAC_OVERRIDE, so chdir only AFTER switching to that identity.
        if (chdir(work_dir.c_str()) < 0) worker_error("chdir work");
        if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0 ||
            prctl(PR_SET_PDEATHSIG, SIGKILL) < 0 || getppid() != parent) worker_error("parent fence");
        struct rlimit core{0, 0}; if (setrlimit(RLIMIT_CORE, &core) < 0) worker_error("core limit");
        signal(SIGTERM, SIG_DFL); signal(SIGINT, SIG_DFL); signal(SIGPIPE, SIG_DFL);
        umask(0077);
        // No control socket, state lock or listening socket survives exec.
        std::vector<char*> argv;
        for (auto& arg : job.argv) argv.push_back(const_cast<char*>(arg.c_str()));
        argv.push_back(nullptr);
        char path[] = "PATH=/usr/bin:/bin", home[] = "HOME=/work", lang[] = "LANG=C.UTF-8";
        char* clean_env[] = {path, home, lang, nullptr};
        execve(argv[0], argv.data(), clean_env);
        worker_error("execve", 127);
    }
    void launch() {
        if (state.phase != "pending" || steady_clock::now() < ready || recycle || shutdown_requested) return;
        auto it = allowed.find(state.job);
        require(it != allowed.end() && it->second.spec == state.spec &&
                state.attempts < it->second.max_attempts, "invalid launch intent");
        State next = state; next.phase = "running"; ++next.attempts; next.last_exit = -1;
        persist(next); // durable before fork, including failed fork or killed PID 1
        const pid_t parent = getpid();
        child = fork();
        if (child == 0) execute(it->second, parent);
        if (child < 0) { next = state; next.last_exit = 125; next.phase = "pending"; persist(next); recycle = true; }
    }
    void reap() {
        int code = 0; pid_t pid;
        while ((pid = waitpid(-1, &code, WNOHANG)) > 0) {
            if (pid != child) continue; // reap adopted orphan descendants
            child = -1;
            State next = state;
            next.last_exit = WIFEXITED(code) ? WEXITSTATUS(code) : 128 + WTERMSIG(code);
            if (state.active()) {
                if (next.last_exit == 0) next.phase = "completed";
                else next.phase = next.attempts >= allowed.at(next.job).max_attempts ? "failed" : "pending";
                persist(next);
            }
            // No second launch in this PID namespace, even if a child used setsid.
            recycle = true;
        }
    }
    void serve(bool stdio = false) {
        Fd lock(open((state_dir / "lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600));
        require(flock(lock.fd, LOCK_EX | LOCK_NB) == 0, "another supervisor owns this state");
        state = State::load(state_dir / "state"); recover();
#ifdef SUPERVISOR_TEST
        if (stdio) {
            while (!shutdown_requested && !recycle) {
                reap(); if (recycle) break;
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
                try { request = receive(client.fd, 512); }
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
