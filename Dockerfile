# One Dockerfile, one build arg per service. glibc, not Alpine: the Confluent
# client wraps librdkafka and a musl mismatch surfaces as a confusing runtime
# error rather than a build failure (ADR-0010).
FROM node:22-bookworm-slim AS base
ENV PNPM_HOME=/pnpm PATH=/pnpm:$PATH
RUN corepack enable
WORKDIR /app

FROM base AS build
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml tsconfig.base.json ./
COPY packages ./packages
COPY services ./services
RUN pnpm install --frozen-lockfile
RUN pnpm -r build

FROM base AS runtime
ARG SERVICE
ENV NODE_ENV=production
COPY --from=build /app /app
WORKDIR /app/services/${SERVICE}
# Non-root: the image has no reason to run privileged.
USER node
CMD ["node", "dist/main.js"]
