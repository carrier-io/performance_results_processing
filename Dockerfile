FROM r-base:4.3.1
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    git libcurl4-openssl-dev libssl-dev libxml2-dev build-essential libpq-dev \
    gcc-13 g++-13 \
    python3-setuptools \
    && rm -rf /var/lib/apt/lists/*

# Python 3.13 is installed with uv (standalone build), not apt: the r-base image tracks
# Debian testing, where python3.13* packages were removed (apt exit code 100).
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python
RUN uv python install 3.13

# Pin R package compilation to GCC 13 to avoid GCC 15 / binutils .base64 assembler
# incompatibility on ARM64 (Debian trixie ships gcc-15 in build-essential as of 2026-08)
RUN mkdir -p /root/.R && printf 'CC = gcc-13\nCXX = g++-13\nCXX11 = g++-13\nCXX14 = g++-13\nCXX17 = g++-13\n' > /root/.R/Makevars

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV VIRTUAL_ENV=/app/venv
RUN uv venv --seed --python 3.13 $VIRTUAL_ENV
ENV PATH="$VIRTUAL_ENV/bin:$PATH"
RUN python -m pip install --upgrade pip

RUN pip install "setuptools<82"
# installing r libraries
COPY requirements.r .
RUN Rscript requirements.r

## installing python libraries
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY results_processor.R .
COPY reporter.py .
COPY data_manager.py .
COPY results_collector.py .
COPY models.py .
COPY utils.py .

COPY start.sh .


ENTRYPOINT ["/app/start.sh"]