FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
# The whole repository, .git included: the version printed by mqdock comes from it.
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /mqdock ./cmd/mqdock

# No shell or package manager, runs as a non-root user, has the system CA certificates.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /mqdock /usr/local/bin/mqdock
WORKDIR /work
ENTRYPOINT ["mqdock"]
