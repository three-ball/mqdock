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
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /mqdock ./cmd/mqdock && mkdir /data

# No shell or package manager, runs as a non-root user, has the system CA certificates.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /mqdock /usr/local/bin/mqdock
# A new volume mounted here takes this owner, so the non-root user can write its database.
COPY --from=build --chown=nonroot:nonroot /data /data
# Loopback inside a container cannot be reached from the host. Publish the port on 127.0.0.1.
ENV MQDOCK_LISTEN_ADDR=0.0.0.0:8080 MQDOCK_DATA_DIR=/data
EXPOSE 8080
# For "serve"; the other commands end before this matters.
HEALTHCHECK --interval=10s --timeout=5s CMD ["mqdock", "healthcheck"]
WORKDIR /work
ENTRYPOINT ["mqdock"]
