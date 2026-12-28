/* CI-only process tree; not present in the production image. */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

static void hold(void) { for (;;) pause(); }
static void cpu(void) {
    volatile unsigned long x=1; for (;;) x=x*1664525UL+1013904223UL;
}
static void ram(void) {
    const size_t n=90UL*1024*1024;
    volatile unsigned char *p=malloc(n);
    if(!p) _exit(70);
    for(size_t i=0;i<n;i+=4096)p[i]=1;
    hold();
}
static int isolation(void) {
    if(getuid()<11000 || getuid()>59999 || getgid()!=getuid() ||
       getenv("NGINX_QA_DB_PASSWORD") || getenv("NGINX_QA_SUPERVISOR_TOKEN") ||
       access("/state/state",R_OK)==0 || access("/pool-state",R_OK)==0) return 1;
    int fd=socket(AF_UNIX,SOCK_STREAM,0);
    if(fd<0)return 2;
    struct sockaddr_un a={.sun_family=AF_UNIX,.sun_path="/control/supervisor.sock"};
    if(connect(fd,(struct sockaddr*)&a,sizeof a)==0)return 3;
    close(fd);
    return 0;
}
int main(int argc,char** argv) {
    if(argc!=2)return 64;
    signal(SIGPIPE,SIG_IGN);
    int check=isolation();if(check){fprintf(stderr,"pool isolation %d\n",check);return 100+check;}
    const char* port=getenv("NGINX_QA_MANAGED_PORT"),*gen=getenv("NGINX_QA_MANAGED_LAUNCH_NONCE");
    if(!port||!gen||!getenv("NGINX_QA_MANAGED_PROJECT_ID")||!getenv("NGINX_QA_MANAGED_ASSIGNMENT_ID"))return 65;
    int verifier=!strcmp(argv[1],"merge-verifier");
    int complete=!strcmp(argv[1],"v3-complete");
    if(!strcmp(argv[1],"v3")||complete) {
        const char *workspace=getenv("NGINX_QA_MANAGED_WORKSPACE");
        char cwd[4096];
        if(!workspace||!getcwd(cwd,sizeof cwd)||strcmp(cwd,workspace)||
           access("service.py",R_OK)!=0||access(".git/HEAD",R_OK)!=0||
           access("/managed-results",R_OK|X_OK)==0||access("/managed-artifacts",R_OK|X_OK)==0||access("/managed-v3",R_OK|X_OK)==0||
           getenv("LEGACY_SECRET")||getenv("NGINX_QA_MANAGED_PID"))return 78;
        FILE *head=fopen(".git/HEAD","r");
        char branch[256];
        if(!head||!fgets(branch,sizeof branch,head)||fclose(head)||
           strcmp(branch,"ref: refs/heads/agent/managed-build\n"))return 79;
    }
    if(complete && system("printf 'completed native output\n' > result.txt && git add result.txt && git -c user.name=CI -c user.email=ci@example.invalid commit -m result >/dev/null")!=0) return 80;
    /* Both isolated synthetic Python projects use the same independent
       semantic checks: the API fixture (9105) and the phone worker (9106). */
    const char *project=getenv("NGINX_QA_MANAGED_PROJECT_ID");
    int ai_verifier=verifier && project &&
        (!strcmp(project,"9105") || !strcmp(project,"9106"));
    if(ai_verifier && system("python3 -IB -c 'exec(open(\"calculation.py\").read()); assert calculate(2)==6 and calculate(0)==2 and calculate(-2)==-2' && git diff --exit-code")!=0)return 83;
    if(verifier && !ai_verifier && system("python3 -c 'import json; assert json.load(open(\"settings.json\")) == {\"left\": 1, \"right\": 2}' && git show HEAD^:settings.json | grep -q '^<<<<<<< ' && git diff --exit-code")!=0)return 82;
    int launches=0;
    FILE* old=fopen("checkpoint","r");
    if(old){if(fscanf(old,"%d",&launches)!=1)return 66;fclose(old);}
    FILE* f=fopen("checkpoint","w");if(!f)return 67;
    fprintf(f,"%d\n",launches+1);if(fflush(f)||fsync(fileno(f))||fclose(f))return 68;
    if(!strcmp(argv[1],"fail-once")&&!launches)return 7;
    // The earlier attempt is on the same slot but has a different UID.
    if(!strcmp(argv[1],"isolate")&&access("/poolwork/pool-a-1/checkpoint",R_OK)==0)return 69;
    int sock=socket(AF_INET,SOCK_STREAM,0);if(sock<0)return 71;
    int reuse=1;
    if(setsockopt(sock,SOL_SOCKET,SO_REUSEADDR,&reuse,sizeof reuse))return 72;
    struct sockaddr_in addr={.sin_family=AF_INET,.sin_port=htons((unsigned short)atoi(port)),.sin_addr={htonl(INADDR_LOOPBACK)}};
    if(bind(sock,(struct sockaddr*)&addr,sizeof addr)||listen(sock,16))return 73;
    if(!strcmp(argv[1],"cpu")||!strcmp(argv[1],"ram")){
        int is_cpu=!strcmp(argv[1],"cpu");
        for(int i=0;i<4;i++){pid_t pid=fork();if(pid<0)return 74;if(pid==0){close(sock);if(is_cpu)cpu();else ram();}}
    }
    if(!strcmp(argv[1],"escape")){pid_t pid=fork();if(pid<0)return 75;if(!pid){close(sock);if(setsid()<0)_exit(76);hold();}}
    const char* healthy="HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n";
    const char* bad="HTTP/1.0 503 Unavailable\r\nContent-Length: 0\r\n\r\n";
    int served=0;
    for(;;) {
        int client=accept(sock,NULL,NULL);
        if(client<0){if(errno==EINTR)continue;return 77;}
        char buf[256];ssize_t received=read(client,buf,sizeof buf);
        if(received>0){const char* response=!strcmp(argv[1],"unhealthy")?bad:healthy;
            if(write(client,response,strlen(response))<0 && errno!=EPIPE){close(client);continue;}}
        close(client);while(waitpid(-1,NULL,WNOHANG)>0){}
        if((complete||verifier)&&++served>=4) {close(sock);return 0;}
    }
}
