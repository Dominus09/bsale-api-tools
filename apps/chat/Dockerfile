FROM node:24-alpine AS web
ENV NEXT_TELEMETRY_DISABLED=1
WORKDIR /web
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY next.config.mjs ./
COPY app ./app
RUN npm run build

FROM python:3.12-slim
WORKDIR /srv
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --uid 10001 --no-create-home chat \
    && install -d -o chat -g chat -m 700 /data
COPY auth.py service.py gowa.py luna.py db.py main.py ./
COPY --from=web /web/out ./out
USER chat
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health',timeout=3).close()"]
CMD ["uvicorn","main:create_app","--factory","--host","0.0.0.0","--port","8000","--workers","1","--no-access-log"]
