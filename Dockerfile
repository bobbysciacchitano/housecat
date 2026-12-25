# It builds on whatever this computer is, for whatever the image is for.
FROM --platform=$BUILDPLATFORM golang:1.27.5 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X github.com/bobbysciacchitano/housecat/internal/version.Version=$VERSION" -o /out/housecat ./cmd/housecat
RUN mkdir /out/data

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/housecat /housecat
COPY --from=build --chown=nonroot:nonroot /out/data /data
# Every address, as a container's port is only reached from outside it.
ENV HOST=0.0.0.0 DATA_DIR=/data
VOLUME /data
EXPOSE 9000
HEALTHCHECK --interval=30s --start-period=15s --start-interval=1s CMD ["/housecat", "health"]
ENTRYPOINT ["/housecat"]
CMD ["serve"]
