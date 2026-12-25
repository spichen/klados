FROM node:22-alpine

ARG APP_NAME=api
ARG APP_VERSION=baseline

WORKDIR /workspace
COPY nx.json package.json ./
COPY libs/ ./libs/
COPY apps/ ./apps/

ENV APP_NAME=${APP_NAME}
ENV APP_VERSION=${APP_VERSION}
ENV PORT=8080

EXPOSE 8080
CMD ["sh", "-c", "node apps/${APP_NAME}/src/main.js"]
