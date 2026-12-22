FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ENV UV_PROJECT_ENVIRONMENT=/opt/p3-venv \
    PATH=/opt/p3-venv/bin:$PATH \
    OMP_NUM_THREADS=2 \
    OPENBLAS_NUM_THREADS=1 \
    MPLCONFIGDIR=/tmp/p3-matplotlib

WORKDIR /app
RUN python -m pip install --no-cache-dir uv==0.13.10
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --extra training --no-dev --no-install-project
COPY p3 ./p3
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
USER 65534:65534
ENTRYPOINT ["python", "-m", "p3.serving"]
