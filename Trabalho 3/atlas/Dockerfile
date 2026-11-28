# Uma imagem para as duas peças do Atlas:
#   serviço  atlas-ideb      (Cloud Run Service): comando padrão abaixo
#   job      atlas-preparar  (Cloud Run Job):     --command python --args -m,preparar.preparar_atlas
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY app ./app
COPY preparar ./preparar
COPY dados_referencia ./dados_referencia
COPY web ./web
RUN useradd --uid 10001 atlas && chown -R atlas /app
USER atlas
CMD exec uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8080} --workers 1 --proxy-headers
