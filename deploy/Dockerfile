# Stage 1: Build TypeScript Admin Control Plane assets
FROM node:22-alpine AS console-builder

WORKDIR /build/console
COPY console/package.json console/tsconfig.json ./
RUN npm install --no-audit --no-fund
COPY console/src ./src
RUN npm run build

# Stage 2: Minimal Python 3.12 runtime image
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml README.md* LICENSE* ./
COPY src ./src
RUN pip install --no-cache-dir --no-build-isolation --editable . \
    || pip install --no-cache-dir .

COPY console/index.html console/styles.css ./console/
COPY --from=console-builder /build/console/dist ./console/dist
COPY config/aegis.example.toml /etc/aegis/aegis.toml

RUN groupadd --system --gid 10001 aegis \
    && useradd --system --uid 10001 --gid aegis --home-dir /app --shell /usr/sbin/nologin aegis \
    && mkdir -p /app/data /etc/aegis \
    && chown -R aegis:aegis /app /etc/aegis

USER aegis

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=3)" || exit 1

ENTRYPOINT ["aegis-gate"]
CMD ["serve", "-c", "/etc/aegis/aegis.toml"]
