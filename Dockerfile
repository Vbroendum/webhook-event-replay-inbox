FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/webhook-inbox .
RUN mkdir /out/data

# No shell or package manager; runs as uid 65532.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/webhook-inbox /webhook-inbox
# A new named volume takes over this ownership, so the database is writable.
COPY --from=build --chown=nonroot:nonroot /out/data /data

# Listen on all container interfaces. What the host exposes is decided by
# the published ports: keep 8081 on 127.0.0.1, it has no login.
ENV INGEST_ADDR=:8080 ADMIN_ADDR=:8081 DB_PATH=/data/inbox.db
VOLUME /data
EXPOSE 8080 8081
ENTRYPOINT ["/webhook-inbox"]
