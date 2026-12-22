FROM node:24-alpine AS build

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY . .

ARG VITE_API_BASE_URL=""
ARG VITE_MAX_REQUESTS_PER_MONITOR=20
ENV VITE_API_BASE_URL=${VITE_API_BASE_URL}
ENV VITE_MAX_REQUESTS_PER_MONITOR=${VITE_MAX_REQUESTS_PER_MONITOR}

RUN npm run build

FROM nginx:stable-alpine

COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html

EXPOSE 80

HEALTHCHECK --interval=15s --timeout=5s --retries=3 CMD wget -qO- http://127.0.0.1/healthz >/dev/null || exit 1
