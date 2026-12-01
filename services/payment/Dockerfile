# Build from the repository root: docker build -f services/payment/Dockerfile .
FROM node:24-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
COPY services/shared/package.json ./services/shared/package.json
COPY services/auth/package.json ./services/auth/package.json
COPY services/payment/package.json ./services/payment/package.json
COPY services/ledger/package.json ./services/ledger/package.json
RUN --mount=type=cache,target=/root/.npm npm ci

FROM deps AS build
COPY tsconfig.json ./
COPY services/shared ./services/shared
COPY services/auth ./services/auth
COPY services/payment ./services/payment
COPY services/ledger ./services/ledger
RUN npm run build

FROM build AS dev
ENV NODE_ENV=development
EXPOSE 4002
CMD ["npm", "run", "start:dev", "--workspace=@nodepay/payment"]

FROM build AS production-deps
RUN npm prune --omit=dev

FROM node:24-alpine AS prod
WORKDIR /app
ENV NODE_ENV=production
COPY --from=production-deps --chown=node:node /app/node_modules ./node_modules
# Preserve workspace-local dependencies as well as hoisted dependencies.
COPY --from=production-deps --chown=node:node /app/services ./services
COPY --from=production-deps /app/package.json ./
USER node
EXPOSE 4002
CMD ["node", "services/payment/dist/main.js"]

FROM dev AS default
