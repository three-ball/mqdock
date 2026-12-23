FROM node:24-slim AS web
WORKDIR /src
COPY web/package.json web/package-lock.json web/
RUN cd web && npm ci
COPY design design
COPY web web
RUN cd web && npm run build

FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
# The whole repository, .git included: the version printed by mqdock comes from it.
COPY . .
COPY --from=web /src/web/dist web/dist
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /mqdock ./cmd/mqdock

# No shell or package manager, runs as a non-root user, has the system CA certificates.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /mqdock /usr/local/bin/mqdock
WORKDIR /work
ENTRYPOINT ["mqdock"]
