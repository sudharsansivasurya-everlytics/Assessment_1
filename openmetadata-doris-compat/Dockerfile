ARG BASE_IMAGE=docker.getcollate.io/openmetadata/ingestion:2.0.0
FROM ${BASE_IMAGE}

# The image package is installed read-only for the runtime account, so patch it
# as root and then restore the base image's runtime user.
ARG RUNTIME_USER=airflow
USER root

COPY patch_doris_connection.py /tmp/patch_doris_connection.py
RUN python -m pip install --no-cache-dir --no-deps "pydoris-custom==1.1.0" \
    && python /tmp/patch_doris_connection.py \
    && rm /tmp/patch_doris_connection.py

USER ${RUNTIME_USER}
