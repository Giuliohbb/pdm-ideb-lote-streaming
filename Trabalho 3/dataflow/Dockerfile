# Imagem única do Flex Template: serve de lançador (launcher) e de contêiner dos workers.
# Com as dependências já instaladas na imagem, os workers sobem sem baixar nada (partida mais rápida
# e sem depender do PyPI durante a demonstração).
FROM python:3.12-slim

# entrypoint dos workers do Beam (mesma versão do apache-beam em requirements.txt)
COPY --from=apache/beam_python3.12_sdk:2.77.0 /opt/apache/beam /opt/apache/beam
# lançador do Flex Template
COPY --from=gcr.io/dataflow-templates-base/python312-template-launcher-base:latest /opt/google/dataflow/python_template_launcher /opt/google/dataflow/python_template_launcher

ARG WORKDIR=/template
WORKDIR ${WORKDIR}
COPY requirements.txt setup.py main.py ./
COPY ideb_dataflow ./ideb_dataflow
# O launcher executa o build do setup.py em runtime; o ambiente isolado do pip
# não mantém essas ferramentas instaladas no Python 3.12.
RUN pip install --no-cache-dir build setuptools wheel \
    && pip install --no-cache-dir -r requirements.txt \
    && pip install --no-cache-dir . \
    && python -m build --no-isolation --sdist --outdir /tmp/ideb-sdist . \
    && rm -rf /tmp/ideb-sdist

ENV FLEX_TEMPLATE_PYTHON_PY_FILE="${WORKDIR}/main.py" \
    FLEX_TEMPLATE_PYTHON_SETUP_FILE="${WORKDIR}/setup.py" \
    PIP_NO_DEPS=True

ENTRYPOINT ["/opt/apache/beam/boot"]
