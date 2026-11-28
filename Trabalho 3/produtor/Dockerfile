# Produtor de eventos como Cloud Run Job (produtor-ideb), disparado pelo workflow 01 do n8n.
# Os argumentos vêm do n8n (overrides): --projeto, --topico, --dados gs://..., --escolas, --pular-escolas, --taxa.
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY produtor.py .
ENTRYPOINT ["python"]
CMD ["produtor.py", "--help"]
