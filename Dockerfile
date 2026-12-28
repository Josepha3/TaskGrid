FROM node:22.20.0-alpine AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/index.html web/tsconfig.json web/vite.config.ts web/playwright.config.ts ./
COPY web/src ./src
RUN npx vite build

FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/worker

FROM alpine:3.22.1
COPY --from=build /out/api /out/worker /usr/local/bin/
COPY --from=web /web/dist /usr/share/taskgrid/web
USER 65532:65532
ENV HTTP_ADDR=0.0.0.0:8080 DASHBOARD_DIR=/usr/share/taskgrid/web
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/api"]
