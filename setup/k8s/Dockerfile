# Single-container Apache Spark 4.0 in local[*] mode.
#
# This is NOT spark-on-k8s cluster mode. Spark runs entirely inside one
# container as a single JVM using all allocated cores. Kubernetes (or plain
# Docker) just hosts that one container and exposes JupyterLab and the Spark
# UI. This keeps the "k8s way" a genuine laptop-scale setup.
#
# The Delta Lake JARs are pre-fetched at build time so the image works
# offline: no Maven download happens at runtime.

FROM python:3.12-slim

# --- System packages: JDK 17 (Spark 4 requires Java 17+) --------------------
# procps is handy for `ps`/debugging inside the container.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        procps \
    && rm -rf /var/lib/apt/lists/*

# Resolve JAVA_HOME from the installed java binary so this works on both
# arm64 and amd64 base images without hardcoding an arch-specific path.
RUN JH="$(dirname "$(dirname "$(readlink -f "$(which java)")")")" \
    && ln -s "$JH" /usr/lib/jvm/java-17 \
    && echo "JAVA_HOME=$JH"
ENV JAVA_HOME=/usr/lib/jvm/java-17
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# --- Python dependencies via uv ---------------------------------------------
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

ENV PYSPARK_VERSION=4.0.1 \
    DELTA_VERSION=4.0.0

RUN uv pip install --system --no-cache \
        "pyspark==${PYSPARK_VERSION}" \
        "delta-spark==${DELTA_VERSION}" \
        "jupyterlab>=4.2"

# --- Pre-fetch Delta Lake JARs at build time --------------------------------
# Resolve and cache the Delta JARs into Spark's Ivy cache during the build so
# that the first Delta query at runtime needs no network access. The build
# host must have outbound access to Maven Central for this layer.
ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
COPY prefetch_delta.py /tmp/prefetch_delta.py
RUN python /tmp/prefetch_delta.py && rm /tmp/prefetch_delta.py

# --- App setup --------------------------------------------------------------
WORKDIR /workspace
COPY smoke_test.py /workspace/smoke_test.py

# JupyterLab (8888) and the Spark UI (4040).
EXPOSE 8888 4040

# Start JupyterLab with no token so port-forwarding "just works" for a local,
# single-user laptop environment. Do not expose this beyond localhost.
CMD ["jupyter", "lab", \
     "--ip=0.0.0.0", \
     "--port=8888", \
     "--no-browser", \
     "--allow-root", \
     "--ServerApp.token=", \
     "--ServerApp.password=", \
     "--ServerApp.root_dir=/workspace"]
