FROM node:20-alpine AS base

WORKDIR /app

ENV NODE_ENV=production

COPY package.json yarn.lock ./

RUN corepack enable \
  && corepack prepare yarn@1.22.22 --activate \
  && yarn install --production --frozen-lockfile

COPY scripts ./scripts
COPY contracts ./contracts

CMD ["node", "scripts/replication-updater.js"]
