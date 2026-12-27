/* Linux CI-only fixture. Never shipped in the supervisor image or allowlist. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

static void hold(void) { for (;;) pause(); }
static void cpu(void) {
    volatile unsigned long x = 1;
    for (;;) x = x * 1664525UL + 1013904223UL;
}
static void ram(void) {
    const size_t n = 90UL * 1024 * 1024;
    volatile unsigned char *p = malloc(n);
    if (!p) _exit(70);
    for (size_t i = 0; i < n; i += 4096) p[i] = 1;
    hold();
}
static int check_isolation(void) {
    if (getuid() != 10002 || getgid() != 10002 || getenv("NGINX_QA_SUPERVISOR_TOKEN") ||
        getenv("NGINX_QA_DB_PASSWORD") || access("/state/state", R_OK) == 0) return 1;
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return 2;
    struct sockaddr_un addr = { .sun_family = AF_UNIX, .sun_path = "/control/supervisor.sock" };
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0) return 3;
    close(fd);
    return 0;
}
int main(int argc, char **argv) {
    if (argc != 2) return 64;
    int rc = check_isolation();
    if (rc) { fprintf(stderr, "isolation check %d failed\n", rc); return 100 + rc; }
    if (!strcmp(argv[1], "complete")) return 0;
    if (!strcmp(argv[1], "fail")) return 7;
    if (!strcmp(argv[1], "hold")) {
        pid_t p = fork();
        if (p < 0) return 71;
        if (p == 0) {
            if (setsid() < 0) _exit(72); // deliberately escape the parent's process group
            hold();
        }
        FILE *f = fopen("/work/launches", "a");
        if (!f) return 73;
        fprintf(f, "%ld %ld\n", (long)getpid(), (long)p);
        if (fclose(f) != 0) return 74;
        hold();
    }
    if (!strcmp(argv[1], "cpu") || !strcmp(argv[1], "ram")) {
        int is_cpu = !strcmp(argv[1], "cpu");
        for (int i = 0; i < 4; ++i) {
            pid_t p = fork();
            if (p < 0) return 75;
            if (p == 0) { if (is_cpu) cpu(); else ram(); }
        }
        // Keep the parent alive even when a RAM child is selected by the OOM killer.
        while (wait(NULL) > 0 || errno == EINTR) {}
        hold();
    }
    return 65;
}
