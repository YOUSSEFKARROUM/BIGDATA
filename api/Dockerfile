# Une seule image : la page construite par Node, servie par l'API Python.
FROM node:22-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-fund --no-audit
COPY web/ ./
RUN npm run build

FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY api/requirements.txt .
RUN pip install -r requirements.txt
COPY api/darkfleet_api ./darkfleet_api
COPY --from=web /web/dist ./static
RUN useradd --create-home --uid 1000 app
USER app
CMD ["uvicorn", "darkfleet_api.main:from_env", "--factory", "--host", "0.0.0.0", "--port", "8000"]
