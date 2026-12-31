FROM node:24-alpine AS web
ENV NEXT_TELEMETRY_DISABLED=1
WORKDIR /web
COPY package.json package-lock.json ./
# Keep completed packages across builds. A reset mid-stream can still abort
# npm ci after its HTTP retries, so allow one more install from the same lock.
RUN --mount=type=cache,id=quillotana-chat-npm,target=/root/.npm,sharing=locked \
    install_web_deps() { \
      npm ci --no-audit --no-fund --prefer-offline --maxsockets=4 \
        --fetch-retries=4 --fetch-retry-factor=2 \
        --fetch-retry-mintimeout=2000 --fetch-retry-maxtimeout=15000; \
    }; \
    install_web_deps || { echo 'Reintentando instalación web con la caché de npm…'; sleep 5; install_web_deps; }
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
COPY auth.py service.py gowa.py luna.py catalog.py checkout.py identity.py erp.py intent.py pricing.py db.py main.py ./
COPY conversation.py order_text.py closing.py purchase_history.py product_options.py ./
COPY mixed_orders.py sales.py typo_match.py ./
COPY route_order.py quote_pages.py cart_edits.py restock.py customer_care.py ./
COPY advisor.py offer_choices.py ./
COPY --from=web /web/out ./out
USER chat
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health',timeout=3).close()"]
CMD ["uvicorn","main:create_app","--factory","--host","0.0.0.0","--port","8000","--workers","1","--no-access-log"]
