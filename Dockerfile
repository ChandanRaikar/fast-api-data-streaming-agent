FROM python:3.12-slim AS build
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /build
COPY pyproject.toml .
COPY stream_agent ./stream_agent
RUN python -m venv /opt/venv && /opt/venv/bin/pip install --no-cache-dir .

FROM python:3.12-slim AS runtime
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PATH="/opt/venv/bin:$PATH"
RUN groupadd --gid 10001 agent && useradd --uid 10001 --gid 10001 --no-create-home agent
COPY --from=build /opt/venv /opt/venv
USER 10001:10001
WORKDIR /tmp
EXPOSE 8000 9100
CMD ["uvicorn", "stream_agent.api:app", "--host", "0.0.0.0", "--port", "8000", "--limit-concurrency", "256", "--timeout-keep-alive", "5"]
