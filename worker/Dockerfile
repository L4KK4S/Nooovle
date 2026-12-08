# syntax=docker/dockerfile:1
# TODO(worker): transformer ce Dockerfile en build multi-stage :
#   - stage `builder` : venv /opt/venv + requirements.txt (pip --no-cache-dir) ;
#   - stage final `python:3.12.16-slim-trixie` : uniquement /opt/venv et worker.py ;
#   - utilisateur non-root d'UID fixe 10001 ;
#   - HEALTHCHECK : le serveur de métriques répond sur http://127.0.0.1:9100/metrics.
#   Doc : https://docs.docker.com/build/building/multi-stage/


FROM python:3.12.16-slim-trixie AS builder
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
WORKDIR /build
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

FROM python:3.12.16-slim-trixie
ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
RUN groupadd --gid 10001 app && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin app
COPY --from=builder /opt/venv /opt/venv
WORKDIR /app
COPY --chown=10001:10001 worker.py .
USER 10001
EXPOSE 9100
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9100/metrics', timeout=2)"]
CMD ["python", "worker.py"]
