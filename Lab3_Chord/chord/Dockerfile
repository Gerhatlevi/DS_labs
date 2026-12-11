FROM golang:1.27.3-alpine AS builder

# setup a main app working directory
WORKDIR /app

# copy over the main files into the current dir
COPY go.mod *.go ./

# build the binary
RUN go build -o chord .

# only copy over the files we need to reduce image size
FROM alpine:latest

WORKDIR /app
COPY --from=builder /app/chord .

# create a few test files for storing
RUN echo "test" > test && echo "hello world" > hello_test
