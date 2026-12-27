// Exercise the actual C++ Git staging implementation without a Docker daemon.
#define SUPERVISOR_TEST
#define main supervisor_daemon_main
#include "../native/managed_supervisor.cpp"
#undef main

int main(int argc, char** argv) {
    if (argc!=8) return 64;
    try {
        auto work=fs::canonical(argv[1]);
        std::string generation=argv[2];
        auto policy=managed_pool::Spec::parse(managed_pool::split(
           generation+" project sprint assignment process job 50 268435456 32 120 3 18080 /health 30 1 "+
           argv[3]+" "+argv[4]+" "+argv[5]+" "+argv[6], ' '));
        Service service{work,work/"sock",work,work,Limits{}, {}, State{}};
        service.state.generation=generation;
        service.state.managed_spec=policy.wire();
        fs::create_directory(work/generation);
        Fd artifact(service.open_artifact(policy));
        std::vector<std::string> vars{"PATH=/usr/bin:/bin","LANG=C.UTF-8","GIT_CONFIG_NOSYSTEM=1",
            "GIT_CONFIG_GLOBAL=/dev/null","GIT_TERMINAL_PROMPT=0","GIT_TEMPLATE_DIR=/nonexistent",
            "HOME="+(work/generation).string()};
        std::vector<char*> envp; for(auto& v:vars)envp.push_back(v.data()); envp.push_back(nullptr);
        service.stage_git(policy,artifact.fd,envp);
        require(fs::current_path()==fs::canonical(work/generation/"repo"/policy.cwd),"bad cwd");
        require(fs::exists(argv[7]),"tracked file missing");
        if (std::getenv("NGINX_QA_MANAGED_RESULT_ROOT")) {
            service.state.phase="completed";
            service.export_completed_workspace();
        }
        return 0;
    } catch(const std::exception& e) {
        std::cerr<<e.what()<<'\n';return 1;
    }
}
