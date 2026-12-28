"""ASGI entry point for the Server Edition (shared PostgreSQL authority)."""
from docker_bootstrap import state_root
from server_admin import bind_application, checked_store

root = state_root()
application = bind_application(root)
checked_store(root)
app = application.app

from nginx_qa.native_supervisor_http import router as native_supervisor_router
app.include_router(native_supervisor_router)
from nginx_qa.native_managed_pool_http import router as native_pool_router
app.include_router(native_pool_router)

# Prometheus scrapes the internal replica IPs directly. The reverse proxy
# explicitly blocks this route. With one worker per replica RSS is per process;
# multiple workers in a replica cannot be aggregated by this endpoint.
@app.get("/internal/metrics", include_in_schema=False)
def process_metrics():
    import os
    import resource
    from pathlib import Path
    from fastapi.responses import PlainTextResponse

    rss = int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return PlainTextResponse(
        "# TYPE process_resident_memory_bytes gauge\n"
        f"process_resident_memory_bytes {rss}\n"
        "# TYPE process_cpu_seconds_total counter\n"
        f"process_cpu_seconds_total {usage.ru_utime + usage.ru_stime}\n",
        media_type="text/plain; version=0.0.4",
    )


import os
if os.environ.get("NGINX_QA_V3_AGENT_SOCKET"):
    from nginx_qa.managed_v3_agent_http import AgentProxy
    application.managed_v3_scope_socket=os.environ["NGINX_QA_V3_AGENT_SOCKET"]
    app.add_middleware(AgentProxy,path=application.managed_v3_scope_socket,operator=application.scope_api_operator,scope_bridge=True)
