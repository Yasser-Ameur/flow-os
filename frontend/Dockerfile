# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# FlowForge frontend image
# Builds the static bundle and serves it with nginx.
# ---------------------------------------------------------------------------

FROM node:22-alpine AS builder

WORKDIR /app

COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

COPY frontend/ ./
RUN npm run build

FROM nginx:alpine

COPY --from=builder /app/dist /usr/share/nginx/html
