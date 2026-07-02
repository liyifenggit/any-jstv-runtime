# JSTV Node Runtime

This is the Node/Fastify runtime boundary for JSTV/CatVod bundles that cannot
run reliably inside JavaScriptCore.

The app-side Swift client talks to this service through:

```text
http://127.0.0.1:19989/spider/{spiderKey}/3/{action}
```

## Development Run

Run from this directory:

```sh
npm install
npm start
```

Useful environment variables:

```sh
JSTV_RUNTIME_PORT=19989
JSTV_RUNTIME_HOST=127.0.0.1
JSTV_RUNTIME_READY_DELAY_MS=7000
JSTV_HOST_APP_PORT=0
```

## Smoke Test

```sh
curl http://127.0.0.1:19989/health
```

For the `9280.kstore.vip` bundle:

```sh
curl -X POST http://127.0.0.1:19989/spider/bdjuhe/3/home \
  -H 'Content-Type: application/json' \
  --data '{
    "filter": true,
    "__runtime": {
      "name": "💓综合|4K💓",
      "entryURL": "https://9280.kstore.vip/cat/index.js",
      "spiderKey": "bdjuhe",
      "extValue": "",
      "rawExt": {
        "_isJSTVBundle": "true",
        "_spiderKey": "bdjuhe"
      }
    }
  }'
```

Expected result includes categories such as `电影`, `电视剧`, and `动漫`.

## Design Notes

- The JSTV bundle may create its own HTTP server through `catServerFactory`.
- This runtime captures that internal server on a safe random local port.
- Public playback/proxy URLs are rewritten back to the stable outer runtime
  port, so the app only needs to know one base URL.
- The Swift client currently tries this Node runtime first for JSTV bundle
  sources, then falls back to the legacy JavaScriptCore bridge if the local
  runtime is unavailable.
