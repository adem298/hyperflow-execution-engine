FROM node:22-alpine AS builder

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY tsconfig.json ./
COPY src/ ./src/
COPY config/ ./config/

RUN npm run build

FROM node:22-alpine AS runner

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY --from=builder /app/dist ./dist
COPY --from=builder /app/config ./config

RUN addgroup -g 1001 -S hyperflow && \
    adduser -S hyperflow -u 1001

USER hyperflow

EXPOSE 9090

CMD ["node", "dist/index.js"]