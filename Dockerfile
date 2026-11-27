FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/keda-social-scaler ./cmd/keda-social-scaler

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/keda-social-scaler /keda-social-scaler
USER 65532:65532
EXPOSE 9090 8080
ENTRYPOINT ["/keda-social-scaler"]
