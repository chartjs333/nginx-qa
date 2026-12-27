# Bookworm supplies the zlib 1.2.13 codec required by PAS1.
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    NGINX_QA_DOCKER_STATE_ROOT=/data

RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates openssh-client \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 nginxqa \
    && useradd --uid 10001 --gid 10001 --create-home nginxqa \
    && install -d -m 0700 -o nginxqa -g nginxqa /data
WORKDIR /app
COPY requirements.txt ./
RUN pip install -r requirements.txt
COPY main.py docker_app.py docker_bootstrap.py group_templates.json ./
COPY nginx_qa/ ./nginx_qa/
COPY schemas/ ./schemas/
COPY prompts/ ./prompts/
COPY tools/migrate_registry_sqlite.py ./tools/

USER 10001:10001
EXPOSE 8025
CMD ["python", "-m", "docker_bootstrap"]
