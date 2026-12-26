// Streaming JSON range index for nginx-qa legacy registries.
// Input is a single UTF-8 JSON document on stdin. Output is a bounded-width,
// tab-separated index of selected byte ranges, never the payload itself.
// The source file remains authoritative. No filesystem/network writes.
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#endif

namespace {
using U = std::uint64_t;
struct Span { U start, size; };
enum class Mode { Root, Projects, Project, Assignment, Audit, Checkpoint,
                  Sprint, Generic };

class Scanner {
    unsigned char buf[64 * 1024];
    std::size_t next = 0, end = 0;
    U pos = 0, project = 0, item = 0;
    bool history;
    unsigned depth = 0;

    [[noreturn]] void fail() const { throw std::runtime_error("invalid JSON or index structure"); }
    int peek() {
        if (next == end) {
            end = std::fread(buf, 1, sizeof(buf), stdin);
            next = 0;
            if (!end) { if (std::ferror(stdin)) fail(); return EOF; }
        }
        return buf[next];
    }
    int take() { int c = peek(); if (c != EOF) { ++next; ++pos; } return c; }
    void ws() { while (peek() == ' ' || peek() == '\t' || peek() == '\r' || peek() == '\n') take(); }
    void expect(int c) { if (take() != c) fail(); }
    static bool digit(int c) { return c >= '0' && c <= '9'; }
    static int hex(int c) {
        if (digit(c)) return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    }
    void utf8(int c) {
        int n, lo = 0x80, hi = 0xbf;
        if (c >= 0xc2 && c <= 0xdf) n = 1;
        else if (c >= 0xe0 && c <= 0xef) {
            n = 2; if (c == 0xe0) lo = 0xa0; if (c == 0xed) hi = 0x9f;
        } else if (c >= 0xf0 && c <= 0xf4) {
            n = 3; if (c == 0xf0) lo = 0x90; if (c == 0xf4) hi = 0x8f;
        } else fail();
        int tail = take();
        if (tail < lo || tail > hi) fail();
        for (int i = 1; i < n; ++i) {
            tail = take(); if (tail < 0x80 || tail > 0xbf) fail();
        }
    }
    // Only fixed ASCII field names matter to the scanner. All arbitrary names
    // are decoded by Python from the original byte span. Capture at most 64
    // characters, even when skipping a multi-gigabyte JSON string.
    std::string str(bool key = false) {
        expect('"'); std::string out; bool comparable = key;
        while (true) {
            int c = take();
            if (c == '"') return comparable ? out : std::string();
            if (c < 0x20) fail();
            if (c == '\\') {
                c = take();
                if (c == 'u') {
                    c = 0;
                    for (int i = 0; i < 4; ++i) {
                        int h = hex(take()); if (h < 0) fail(); c = c * 16 + h;
                    }
                    if (c >= 128) comparable = false;
                } else {
                    switch (c) {
                    case '"': case '\\': case '/': break;
                    case 'b': c = '\b'; break; case 'f': c = '\f'; break;
                    case 'n': c = '\n'; break; case 'r': c = '\r'; break;
                    case 't': c = '\t'; break; default: fail();
                    }
                }
            } else if (c >= 128) { utf8(c); comparable = false; }
            if (comparable) {
                if (out.size() == 64) comparable = false;
                else out.push_back(static_cast<char>(c));
            }
        }
    }
    void number() {
        if (peek() == '-') take();
        if (peek() == '0') take();
        else {
            if (peek() < '1' || peek() > '9') fail();
            do { take(); } while (digit(peek()));
        }
        if (peek() == '.') {
            take(); if (!digit(peek())) fail();
            do { take(); } while (digit(peek()));
        }
        if (peek() == 'e' || peek() == 'E') {
            take(); if (peek() == '+' || peek() == '-') take();
            if (!digit(peek())) fail();
            do { take(); } while (digit(peek()));
        }
    }
    void literal(const char* word) { while (*word) expect(*word++); }
    void emit(const char* kind, U a, U b, Span s) {
        std::cout << kind << '\t' << a << '\t' << b << '\t' << s.start << '\t' << s.size << '\n';
    }
    void field(const char* kind, U a, U b, const std::string& name, Span s) {
        std::cout << kind << '\t' << a << '\t' << b << '\t' << name << '\t' << s.start << '\t' << s.size << '\n';
    }
    struct Depth {
        unsigned& d;
        explicit Depth(unsigned& v): d(v) { if (++d > 256) throw std::runtime_error("JSON nesting exceeds 256"); }
        ~Depth() { --d; }
    };
    Span value(Mode mode = Mode::Generic) {
        ws(); U start = pos; Depth guard(depth);
        if (mode != Mode::Generic && peek() != '{') fail();
        switch (peek()) {
        case '{': object(mode); break;
        case '[': array(Mode::Generic); break;
        case '"': str(); break;
        case 't': literal("true"); break;
        case 'f': literal("false"); break;
        case 'n': literal("null"); break;
        default: number();
        }
        return {start, pos - start};
    }
    void array(Mode entries) {
        expect('['); ws();
        if (peek() == ']') { take(); return; }
        U index = 0;
        while (true) {
            item = index++;
            if (entries != Mode::Generic) emit(entries == Mode::Sprint ? "S" : "K", project, item, {0, 0});
            U selected = item;
            Span s = value(entries);
            if (entries != Mode::Generic) emit(entries == Mode::Sprint ? "L" : "C", project, selected, s);
            ws(); if (peek() == ']') { take(); return; }
            expect(','); ws();
        }
    }
    void object(Mode mode) {
        expect('{'); ws();
        // Duplicates of indexed structural keys are ambiguous and rejected.
        // Payload object keys are not collected, keeping memory bounded.
        unsigned seen = 0;
        auto once = [&](unsigned bit) { if (seen & bit) fail(); seen |= bit; };
        U project_counter = 0;
        if (peek() != '}') while (true) {
            U key_start = pos;
            std::string key = str(mode != Mode::Generic && mode != Mode::Projects);
            Span key_span{key_start, pos - key_start};
            ws(); expect(':'); ws();
            if (mode == Mode::Root && key == "projects") {
                once(1); value(Mode::Projects);
            } else if (mode == Mode::Projects) {
                project = project_counter++;
                emit("P", project, 0, key_span);
                Span s = value(Mode::Project);
                emit("R", project, 0, s);
            } else if (mode == Mode::Project && !history && (key == "project_phone" || key == "project_name")) {
                once(key == "project_phone" ? 1 : 2);
                field("F", project, 0, key, value());
            } else if (mode == Mode::Project && !history && key == "agent_assignment") {
                once(4);
                // Legacy registries can have a null or non-object assignment.
                if (peek() == '{') value(Mode::Assignment); else value();
            } else if (mode == Mode::Project && history && key == "current_sprint_id") {
                once(1); field("F", project, 0, key, value());
            } else if (mode == Mode::Project && history && key == "sprints") {
                once(2); Depth guard(depth); array(Mode::Sprint);
            } else if (mode == Mode::Assignment && key == "execution_audit") {
                once(1); if (peek() == '{') value(Mode::Audit); else value();
            } else if (mode == Mode::Audit && key == "checkpoints") {
                once(1); Depth guard(depth); array(Mode::Checkpoint);
            } else if (mode == Mode::Sprint && (key == "id" || key == "title" || key == "status")) {
                once(key == "id" ? 1 : key == "title" ? 2 : 4);
                U index = item; Span s = value(); field("T", project, index, key, s);
                item = index;
            } else if (mode == Mode::Checkpoint && (key == "checkpoint_id" || key == "execution_revision")) {
                once(key == "checkpoint_id" ? 1 : 2);
                U index = item; Span s = value(); field("V", project, index, key, s);
                item = index;
            } else {
                // Skipping nested generic arrays must not change outer IDs.
                U saved = item; value(); item = saved;
            }
            ws(); if (peek() == '}') break;
            expect(','); ws();
        }
        expect('}');
        if (mode == Mode::Root && history && !(seen & 1)) fail();
    }
public:
    explicit Scanner(bool is_history): history(is_history) {}
    void run() {
        ws(); value(Mode::Root); ws(); if (peek() != EOF) fail();
        std::cout << "END\t" << pos << '\n' << std::flush;
        if (!std::cout) throw std::runtime_error("index output failed");
    }
};
}

int main(int argc, char** argv) {
    if (argc != 2 || (std::string(argv[1]) != "config" && std::string(argv[1]) != "history")) return 2;
#ifdef _WIN32
    if (_setmode(_fileno(stdin), _O_BINARY) == -1) return 2;
#endif
    try { Scanner(std::string(argv[1]) == "history").run(); return 0; }
    catch (const std::exception&) { std::cerr << "registry index failed\n"; return 1; }
}
