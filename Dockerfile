ARG APP=api
FROM golang:1.26.8-alpine AS build
ARG APP
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/fluxpipe ./cmd/${APP}

FROM alpine:3.22
RUN apk --no-cache add ca-certificates
COPY --from=build /out/fluxpipe /usr/local/bin/fluxpipe
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/fluxpipe"]
