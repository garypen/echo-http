# Rust High Performance Echo Server 

A high performance echo server that echoes back an HTTP response with the content received over the TCP connection. 


## Usage
To install dependencies
```
$ cargo install --path .
```

To check dependencies
```
$ cargo check
```

To build project
```
$ cargo build
```

To start the server run:
```
$ cargo run 
```

Simple CURL request
```
$ curl http://localhost:3000/
```

Post CURL request for echo 
```
$ curl --location --request POST 'localhost:3000/echo' \
  --header 'Content-Type: application/json' \
  --data-raw '{
  	"name": "Gary Pennington",
  	"email": "garypen@gmail.com"
  }'
```

## Endpoints

| Method | Path | Behaviour |
|---|---|---|
| GET/POST | `/` | Usage hints |
| GET/POST | `/echo` | Echo the request body back |
| POST | `/echo/uppercase` | Echo the body upper-cased, streamed as it arrives |
| POST | `/echo/reversed` | Echo the body reversed (bodies above 64 KiB are rejected) |
| GET | `/sse` | Server-Sent Events, `{"seq":N}` per event |
| POST | `/v1/chat/completions` | OpenAI chat completions: buffered JSON when the body says `"stream": false`, else a `chat.completion.chunk` SSE stream |
| GET | `/ws` | WebSocket: echoes client messages and pushes a server event |

## Streaming endpoints

`/sse`, `/v1/chat/completions` and the server-push side of `/ws` share these
per-request query parameters:

| Parameter | Default | Meaning |
|---|---|---|
| `ttft_ms` | `0` | Delay before the first event (models prefill / time-to-first-token) |
| `interval_ms` | `1000` | Gap between events; `chunk_interval_ms` is accepted as an alias. Floored at 1ms |
| `chunks` | unbounded | Number of events to emit; `/v1/chat/completions` then ends with `data: [DONE]` |

The same knobs are also read from request headers - `x-ttft-ms`,
`x-interval-ms`, `x-chunks` - which suit a translating gateway that rewrites
the request path and so drops the query string. A header wins over the query
string when both are present.

Two fault knobs exercise a gateway's timeout and stall handling:
`x-header-delay-ms` holds the response headers back (a model that takes
minutes to its first byte), and `x-stall-after` + `x-stall-ms` freeze a
stream mid-flight after that many events, then resume it.

The defaults reproduce the original `/sse` and `/ws` behaviour exactly, so
existing callers are unaffected. `/v1/chat/completions` reads `model` and
`stream` from the JSON request body, so a gateway that routes on the body can
be exercised. `"stream": false` answers one buffered `chat.completion` JSON
object, whose text is the `tok<seq>` chunks concatenated; anything else
streams.

```
# Three SSE events: first after 500ms, then every 100ms
$ curl -N 'localhost:1234/sse?ttft_ms=500&interval_ms=100&chunks=3'

# OpenAI-shaped stream, model taken from the body
$ curl -N localhost:1234/v1/chat/completions \
  -d '{"model":"gpt-4o"}'

# Buffered completion instead of a stream
$ curl localhost:1234/v1/chat/completions \
  -d '{"model":"gpt-4o","stream":false}'

# Two pushed WebSocket events (200ms, then every 100ms); echo keeps working
$ websocat 'ws://localhost:1234/ws?ttft_ms=200&interval_ms=100&chunks=2'
```

