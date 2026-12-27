"""ASGI entry point for Docker Compose workers."""
from docker_bootstrap import bind_application, state_root

application = bind_application(state_root())
if application._runtime_sqlite() is None:
    raise RuntimeError("Docker authority has not been initialized")
app = application.app
