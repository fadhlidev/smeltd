# syntax=docker/dockerfile:1.7
# Multi-stage: bun installs + builds, node runs the standalone server as non-root.

FROM docker.io/oven/bun:1 AS deps
WORKDIR /app
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile

FROM docker.io/oven/bun:1 AS builder
WORKDIR /app
ENV NEXT_TELEMETRY_DISABLED=1
COPY --from=deps /app/node_modules ./node_modules
COPY . .
# public/ is optional in Next.js and may not exist; the runtime stage copies it.
RUN mkdir -p public && bun run build

FROM docker.io/library/node:24-slim AS runtime
WORKDIR /app
ENV NODE_ENV=production \
    NEXT_TELEMETRY_DISABLED=1 \
    PORT=3000 \
    HOSTNAME=0.0.0.0 \
    SMELTD_API_URL=http://backend:8080
RUN groupadd --system --gid 10001 studio \
    && useradd --system --uid 10001 --gid studio studio
COPY --from=builder --chown=studio:studio /app/public ./public
COPY --from=builder --chown=studio:studio /app/.next/standalone ./
COPY --from=builder --chown=studio:studio /app/.next/static ./.next/static
USER studio
EXPOSE 3000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD node -e "fetch('http://127.0.0.1:'+process.env.PORT+'/healthz').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"
CMD ["node", "server.js"]
