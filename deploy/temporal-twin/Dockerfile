# Build from repository root. Pin/scan the base digest in the release environment.
FROM python:3.12-slim
WORKDIR /app
COPY nginx_qa/__init__.py nginx_qa/temporal_twin.py nginx_qa/temporal_twin_operator.py ./nginx_qa/
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER 10001:10001
ENTRYPOINT ["python"]
CMD ["-m","nginx_qa.temporal_twin_operator"]
