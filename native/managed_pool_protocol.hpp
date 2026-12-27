// Versioned protocol shared by the pool authority and isolated C++ executors.
// No arbitrary argv, environment, file paths, or host PIDs cross this boundary.
#pragma once
#include <algorithm>
#include <chrono>
#include <cctype>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

namespace managed_pool {
inline bool id(const std::string& s) {
    return s != "-" && !s.empty() && s.size() <= 96 &&
        s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == std::string::npos;
}
inline std::vector<std::string> split(const std::string& s, char ch) {
    std::vector<std::string> out;
    for (size_t begin = 0;;) {
        auto end = s.find(ch, begin);
        out.push_back(s.substr(begin, end - begin));
        if (end == std::string::npos) return out;
        begin = end + 1;
    }
}
inline std::string join(const std::vector<std::string>& values, char ch) {
    std::string out;
    for (const auto& v : values) { if (!out.empty()) out += ch; out += v; }
    return out;
}
inline long long integer(const std::string& s, long long low, long long high) {
    if (s.empty() || s.size() > 18 || s.find_first_not_of("0123456789") != std::string::npos)
        throw std::invalid_argument("invalid integer");
    auto n = std::stoll(s);
    if (n < low || n > high) throw std::invalid_argument("integer outside bounds");
    return n;
}
inline bool health_path(const std::string& s) {
    return s.size() >= 1 && s.size() <= 128 && s.front() == '/' &&
        (s.size() == 1 || s[1] != '/') &&
        s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/_.-~") == std::string::npos;
}
inline long long now_seconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
inline bool hex_digest(const std::string& s, size_t length) {
    return s.size()==length && s.find_first_not_of("0123456789abcdef")==std::string::npos;
}
inline bool relative_path(const std::string& s, bool branch=false) {
    if (s.empty() || s.size()>128 || s.front()=='/' || s.back()=='/' ||
        s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/_.-")!=std::string::npos) return false;
    if (!branch && s==".") return true;
    if (s.find("..")!=std::string::npos || s.find("//")!=std::string::npos) return false;
    for (const auto& part:split(s,'/'))
        if (part.empty() || part.front()=='.' || part.front()=='-' || part.back()=='.' ||
            (part.size()>=5 && part.substr(part.size()-5)==".lock")) return false;
    return !branch || s!="HEAD";
}
struct Spec {
    std::string generation, project, sprint, assignment, process, job, health;
    long long cpu_percent, memory, pids, wall, attempts, port, startup, backoff;
    std::string artifact, head, branch, cwd;
    // Protocol: generation project sprint assignment process job CPU% RAM(bytes)
    // PIDs wall_seconds max_attempts port health_path startup_seconds backoff_seconds
    static Spec parse(const std::vector<std::string>& f, size_t from = 0) {
        if (f.size() != from + 15 && f.size() != from + 19) throw std::invalid_argument("invalid managed specification size");
        for (size_t i = from; i < from + 6; ++i)
            if (!id(f[i])) throw std::invalid_argument("invalid managed identity");
        Spec s{f[from], f[from+1], f[from+2], f[from+3], f[from+4], f[from+5], f[from+12],
               integer(f[from+6],1,6400), integer(f[from+7],16777216,1099511627776LL),
               integer(f[from+8],4,65536), integer(f[from+9],1,86400),
               integer(f[from+10],1,10), integer(f[from+11],1024,65535),
               integer(f[from+13],1,300), integer(f[from+14],0,3600), {}, {}, {}, {}};
        if (f.size()==from+19) {
            s.artifact=f[from+15]; s.head=f[from+16]; s.branch=f[from+17]; s.cwd=f[from+18];
            if (!hex_digest(s.artifact,64) || (!hex_digest(s.head,40) && !hex_digest(s.head,64)) ||
                !relative_path(s.branch,true) || !relative_path(s.cwd)) throw std::invalid_argument("invalid Git workspace");
        }
        if (!health_path(s.health)) throw std::invalid_argument("invalid health URL path");
        return s;
    }
    std::string wire() const {
        auto base=join({generation,project,sprint,assignment,process,job,std::to_string(cpu_percent),
                     std::to_string(memory),std::to_string(pids),std::to_string(wall),
                     std::to_string(attempts),std::to_string(port),health,
                     std::to_string(startup),std::to_string(backoff)}, ' ');
        if (!artifact.empty()) base+=' '+join({artifact,head,branch,cwd},' ');
        return base;
    }
    bool fits(long long quota, long long period, long long ram, long long tasks) const {
        // Cross multiply without integer overflow (quota and period verified by executor).
        return period > 0 && quota > 0 &&
            static_cast<long double>(quota) * 100 <= static_cast<long double>(period) * cpu_percent &&
            ram > 0 && ram <= memory && tasks > 0 && tasks <= pids;
    }
};
} // namespace managed_pool
