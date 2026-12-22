# syntax=docker/dockerfile:1
# Multi-stage build for message queue service

# Stage 1: Build TypeScript server
FROM node:20-alpine AS builder

WORKDIR /app

# Copy package files
COPY package*.json ./
COPY tsconfig.json ./

# --ignore-scripts skips native builds (lz4 via distributed-core) that this
# service does not use, so no compiler is needed.
RUN npm ci --ignore-scripts

# Copy source code and the build entry `npm run build` invokes
COPY src ./src
COPY scripts/build.mjs ./scripts/build.mjs

# Build TypeScript
RUN npm run build

# Stage 2: Build admin UI
FROM node:20-alpine AS admin-builder

WORKDIR /app/admin

# Copy admin package files
COPY src/admin/package*.json ./

# Install admin dependencies
RUN npm ci

# Copy admin source
COPY src/admin ./

# Build admin UI (Vite production build)
RUN npm run build

# Stage 3: Production runtime
FROM node:20-alpine

WORKDIR /app

# Production dependencies only
COPY package*.json ./
RUN npm ci --omit=dev --ignore-scripts && npm cache clean --force

# Copy built application from builder, plus the read-only history inventory
# CLI operators run before any subscription migration decision, and the
# legacy -> ddb-v2 transfer tool.
COPY --from=builder /app/dist ./dist
COPY scripts/inventory-subscription-history.mjs ./scripts/inventory-subscription-history.mjs
COPY scripts/migrate-legacy-delivery.mjs ./scripts/migrate-legacy-delivery.mjs

# Copy built admin UI from admin-builder
COPY --from=admin-builder /app/admin/dist ./dist/admin

# Create non-root user
RUN addgroup -g 1001 -S nodejs && adduser -S nodejs -u 1001
USER nodejs

# Expose ports: HTTP API, cluster gossip/raft, admin UI
EXPOSE 3000 9090 5179

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD node -e "require('http').get('http://localhost:3000/health', (res) => { process.exit(res.statusCode === 200 ? 0 : 1); })"

# Production image: unset NODE_ENV counts as production for security decisions,
# but state it. Bind all interfaces inside the container (code default is 127.0.0.1).
ENV NODE_ENV=production
ENV HOST=0.0.0.0

# Start server
CMD ["node", "dist/server/index.js"]
