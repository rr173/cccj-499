# Builds the payment-plan service (paymentpland).
#
# Build from the repository root:
#   docker build -f paymentplan/deploy/Dockerfile.app -t paymentplan-app .
FROM golang:1.24-bookworm AS build
WORKDIR /src
# The paymentplan module replaces github.com/hibiken/asynq with the
# in-repo copy, so both modules' files are needed for the build.
COPY go.mod go.sum ./
COPY paymentplan/go.mod paymentplan/go.sum ./paymentplan/
RUN cd paymentplan && go mod download
COPY . .
RUN cd paymentplan && CGO_ENABLED=0 go build -trimpath -o /out/paymentpland ./cmd/paymentpland

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/paymentpland /paymentpland
# Baked-in default config; the directory is writable so the service can
# persist migration phase changes (mount /etc/paymentplan to override).
COPY --chown=nonroot:nonroot paymentplan/deploy/config/paymentplan.json /etc/paymentplan/paymentplan.json
EXPOSE 8080
ENTRYPOINT ["/paymentpland", "-config", "/etc/paymentplan/paymentplan.json"]
