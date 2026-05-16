# Multi-stage build for message queue service

# Stage 1: Build TypeScript server
FROM node:20-alpine AS builder

WORKDIR /app

# git is needed because some deps (e.g. distributed-core) are github: URLs;
# rewrite SSH→HTTPS so npm can clone without SSH keys inside the container.
RUN apk add --no-cache git \
 && git config --global --add url."https://github.com/".insteadOf git@github.com: \
 && git config --global --add url."https://github.com/".insteadOf ssh://git@github.com/ \
 && git config --global --add url."https://github.com/".insteadOf git+ssh://git@github.com/

# Copy package files
COPY package*.json ./
COPY tsconfig.json ./

# Install dependencies
RUN npm ci

# Copy source code
COPY src ./src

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

RUN apk add --no-cache git \
 && git config --global --add url."https://github.com/".insteadOf git@github.com: \
 && git config --global --add url."https://github.com/".insteadOf ssh://git@github.com/ \
 && git config --global --add url."https://github.com/".insteadOf git+ssh://git@github.com/

# Install production dependencies only
COPY package*.json ./
RUN npm ci --only=production && npm cache clean --force

# Copy built application from builder
COPY --from=builder /app/dist ./dist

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

# Start server
CMD ["node", "dist/server/index.js"]
