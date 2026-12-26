FROM node:24-bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates tar git \
  && curl -fsSL "https://temporal.download/cli/archive/latest?platform=linux&arch=amd64" -o /tmp/temporal.tar.gz \
  && tar -xzf /tmp/temporal.tar.gz -C /usr/local/bin temporal \
  && chmod +x /usr/local/bin/temporal \
  && rm -rf /tmp/temporal.tar.gz /var/lib/apt/lists/*

WORKDIR /app

COPY package.json package-lock.json* tsconfig.json ./
RUN npm ci --no-audit --no-fund

COPY src ./src
COPY public ./public
COPY docker-entrypoint.sh ./docker-entrypoint.sh

RUN npm run build \
  && sed -i 's/\r$//' /app/docker-entrypoint.sh \
  && chmod +x /app/docker-entrypoint.sh

ENV PORT=8080
ENV TEMPORAL_ADDRESS=127.0.0.1:7233
ENV TEMPORAL_UI_INTERNAL_PORT=8233
ENV TEMPORAL_UI_URL=/temporal-ui
ENV SEED_DEMO_EPICS=true
ENV SDD_STEP_DELAY_MS=500

EXPOSE 8080

CMD ["/app/docker-entrypoint.sh"]
