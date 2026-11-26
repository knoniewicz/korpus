FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY . .
RUN CGO_ENABLED=0 go build -o /korpus .

FROM scratch
COPY --from=build /korpus /korpus
ENV KORPUS_DB=/data/korpus.db KORPUS_HTTP=0.0.0.0:8897
VOLUME /data
ENTRYPOINT ["/korpus"]
