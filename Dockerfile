FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

WORKDIR /app

# Pick up every OS security fix published since the base image was built, and current
# packaging tools (their own CVEs ship in the base image otherwise).
RUN apt-get update \
    && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir --upgrade pip setuptools wheel

COPY requirements.txt .
# pip is not needed at runtime, and even the newest pip vendors copies of urllib3 and
# msgpack with known HIGH CVEs, so it is removed once the dependencies are installed.
RUN pip install --no-cache-dir -r requirements.txt \
    && python -m pip uninstall -y pip

COPY app /app/app
# Served at GET /contracts/events/v1.
COPY contracts /app/contracts

# Run as a non-root user (CIS-DI-0001 / opengrep missing-user).
# Pre-create the writable mount points and hand them to the unprivileged user so the
# app can create the SQLite DLQ and data files without root.
RUN useradd --create-home --uid 10001 appuser \
    && mkdir -p /events /app/data \
    && chown -R appuser:appuser /events /app/data /app
USER appuser

EXPOSE 8085

ENV EVENTS_DIR=/events \
    DLQ_PATH=/events/dead-letter-queue.sqlite

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8085/health').read()" || exit 1

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8085", "--workers", "1"]
