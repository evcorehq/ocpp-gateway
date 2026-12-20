# OPTIONAL: only for a repository with a command under ./cmd/ocpp-gateway.
# Delete this file in a library repository.
#
# The build stage compiles a static binary; the final image holds only that
# binary and the CA certificates.
ARG GO_VERSION=1.26

FROM golang:${GO_VERSION} AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" \
    -o /out/ocpp-gateway ./cmd/ocpp-gateway

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ocpp-gateway /ocpp-gateway
USER nonroot:nonroot
ENTRYPOINT ["/ocpp-gateway"]
