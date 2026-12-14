ARG AIRFLOW_VERSION=2.9.2
ARG PYTHON_VERSION=3.11

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ENV AIRFLOW_HOME=/opt/airflow
ENV ELT_VENV=/opt/elt_venv

USER root
RUN mkdir -p "${ELT_VENV}" && chown -R airflow:0 "${ELT_VENV}"
USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN python -m venv "${ELT_VENV}" \
    && "${ELT_VENV}/bin/pip" install --no-cache-dir --upgrade pip \
    && "${ELT_VENV}/bin/pip" install --no-cache-dir -r /tmp/requirements.txt
