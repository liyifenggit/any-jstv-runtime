import http from 'node:http';
import https from 'node:https';
import vm from 'node:vm';
import { createRequire } from 'node:module';
import { createHash } from 'node:crypto';
import { Worker } from 'node:worker_threads';
import fs from 'node:fs';
import path from 'node:path';
import {
  ReadableStream,
  WritableStream,
  TransformStream,
  ByteLengthQueuingStrategy,
  CountQueuingStrategy
} from 'node:stream/web';
import { setTimeout as sleep } from 'node:timers/promises';

const require = createRequire(import.meta.url);
const MAIN_IMMEDIATE_DELAY_MS = Number(process.env.JSTV_SANDBOX_IMMEDIATE_DELAY_MS || 16);
const polyfillSetImmediate = (cb, ...args) => setTimeout(cb, MAIN_IMMEDIATE_DELAY_MS, ...args);
const polyfillClearImmediate = (id) => clearTimeout(id);

if (typeof globalThis.setImmediate === 'undefined') {
  globalThis.setImmediate = polyfillSetImmediate;
}
if (typeof global.setImmediate === 'undefined') {
  global.setImmediate = polyfillSetImmediate;
}
if (typeof globalThis.clearImmediate === 'undefined') {
  globalThis.clearImmediate = polyfillClearImmediate;
}
if (typeof global.clearImmediate === 'undefined') {
  global.clearImmediate = polyfillClearImmediate;
}

// 🩹 Defensive overrides for http.ServerResponse to prevent uncaught exceptions when connections are aborted
const originalWriteHead = http.ServerResponse.prototype.writeHead;
http.ServerResponse.prototype.writeHead = function(statusCode, statusMessage, headers) {
  if (this.headersSent) {
    console.warn('[JSTVRuntime-Defense] Prevented writeHead after headers sent');
    return this;
  }
  try {
    return originalWriteHead.apply(this, arguments);
  } catch (err) {
    console.error('[JSTVRuntime-Defense] writeHead failed:', err.message);
    return this;
  }
};

const originalSetHeader = http.ServerResponse.prototype.setHeader;
http.ServerResponse.prototype.setHeader = function(name, value) {
  if (this.headersSent) {
    return this;
  }
  try {
    return originalSetHeader.apply(this, arguments);
  } catch (err) {
    console.error('[JSTVRuntime-Defense] setHeader failed:', err.message);
    return this;
  }
};

const originalWrite = http.ServerResponse.prototype.write;
http.ServerResponse.prototype.write = function(chunk, encoding, callback) {
  if (this.destroyed || this.writableEnded) {
    return true;
  }
  try {
    return originalWrite.apply(this, arguments);
  } catch (err) {
    console.error('[JSTVRuntime-Defense] write failed:', err.message);
    return true;
  }
};

const originalEnd = http.ServerResponse.prototype.end;
http.ServerResponse.prototype.end = function(chunk, encoding, callback) {
  if (this.writableEnded) {
    return this;
  }
  try {
    return originalEnd.apply(this, arguments);
  } catch (err) {
    console.error('[JSTVRuntime-Defense] end failed:', err.message);
    return this;
  }
};

const safeSetImmediate = global.setImmediate || polyfillSetImmediate;
const safeClearImmediate = global.clearImmediate || polyfillClearImmediate;
const PORT = Number(process.env.PORT || process.env.JSTV_RUNTIME_PORT || 19989);
const HOST = process.env.PORT ? '0.0.0.0' : (process.env.JSTV_RUNTIME_HOST || '127.0.0.1');
// start() has completed and routes are registered by this point. A long fixed
// delay only races the iOS client's request timeout and leaves failed bundles
// running after the caller has already given up.
const READY_DELAY_MS = Number(process.env.JSTV_RUNTIME_READY_DELAY_MS || 250);
// Per-request timeout to prevent infinite hangs when Node is busy
const SPIDER_REQUEST_TIMEOUT_MS = Number(process.env.JSTV_SPIDER_TIMEOUT_MS || 30000);
const CUSTOM_SERVER_LIST_TIMEOUT_MS = Number(process.env.JSTV_CUSTOM_SERVER_LIST_TIMEOUT_MS || 8000);
// vm timeouts are the only protection that can interrupt a synchronous loop
// before Node gets a chance to service its ordinary timer-based watchdogs.
const BUNDLE_SYNC_EXECUTION_TIMEOUT_MS = Number(process.env.JSTV_BUNDLE_SYNC_EXECUTION_TIMEOUT_MS || 20000);
// Some website bundles fetch their own configuration before calling listen().
// Wait for that one-time initialization instead of racing the first spider
// request with a synthetic 404.
const CUSTOM_SERVER_READY_TIMEOUT_MS = Number(process.env.JSTV_CUSTOM_SERVER_READY_TIMEOUT_MS || 6000);
// Bundles occasionally implement recursive setImmediate polling. Letting that
// hit Node's native immediate queue can pin a core in uv__run_check forever.
const SANDBOX_IMMEDIATE_DELAY_MS = Number(process.env.JSTV_SANDBOX_IMMEDIATE_DELAY_MS || 16);
const HTTP_DIAGNOSTIC_SLOW_MS = Number(process.env.JSTV_HTTP_DIAGNOSTIC_SLOW_MS || 8000);
const HTTP_DIAGNOSTIC_BODY_LIMIT = 2048;
const MAX_CACHED_ENTRY_SCRIPTS = Number(process.env.JSTV_MAX_CACHED_ENTRY_SCRIPTS || 3);
// JSTV bundles can be several megabytes. Once a verified copy exists, startup
// must not wait on a network "freshness" request before it can serve a page.
// Refresh it at most a few times per day, after the cached copy is already in
// use. This keeps offline/retry behaviour deterministic and avoids reloading
// the same bundle when a worker is recreated.
const ENTRY_CACHE_REFRESH_INTERVAL_MS = Number(
  process.env.JSTV_ENTRY_CACHE_REFRESH_INTERVAL_MS || 6 * 60 * 60 * 1000
);
const MIN_SANDBOX_TIMEOUT_MS = Number(process.env.JSTV_MIN_SANDBOX_TIMEOUT_MS || 8);
const MIN_SANDBOX_INTERVAL_MS = Number(process.env.JSTV_MIN_SANDBOX_INTERVAL_MS || 16);
// The app-facing server stays responsive while each untrusted bundle runs in
// its own Node worker. A stuck bundle can then be terminated reliably.
const IS_BUNDLE_WORKER = process.env.JSTV_RUNTIME_BUNDLE_WORKER === '1';
const BUNDLE_WORKER_START_TIMEOUT_MS = Number(process.env.JSTV_BUNDLE_WORKER_START_TIMEOUT_MS || 5000);
const BUNDLE_WORKER_PORT_BASE = Number(process.env.JSTV_BUNDLE_WORKER_PORT_BASE || 22000);

const { default: Fastify } = await import('fastify');
const app = Fastify({ logger: false, bodyLimit: 32 * 1024 * 1024 });
const runtimes = new Map();
const bundleWorkers = new Map();
let nextBundleWorkerPort = BUNDLE_WORKER_PORT_BASE + (process.pid % 500);
// Tracks in-progress runtime initializations to prevent concurrent double-init for same key
const pendingRuntimes = new Map();
// bundle start() 超时时间：如果初始化网络请求卡住，超时后主动放弃并报错
const BUNDLE_START_TIMEOUT_MS = Number(process.env.JSTV_BUNDLE_START_TIMEOUT_MS || 15000);

// ── 域名自动重定向重写映射 ──────────────────────────────────────────────────
const DOMAIN_REDIRECTS = {
  'www.bdjuhe.com': 'www.juhebd.com',
  'bdjuhe.com': 'www.juhebd.com'
};

function redirectURL(urlStr) {
  if (!urlStr || typeof urlStr !== 'string') return urlStr;
  try {
    const url = new URL(urlStr);
    const target = DOMAIN_REDIRECTS[url.hostname];
    if (target) {
      console.log(`[JSTVRuntime] Redirecting request from ${url.hostname} to ${target}`);
      url.hostname = target;
      return url.toString();
    }
  } catch (e) {
    // Ignore invalid URLs
  }
  return urlStr;
}

function redirectURLObject(urlObj) {
  if (urlObj instanceof URL) {
    const target = DOMAIN_REDIRECTS[urlObj.hostname];
    if (target) {
      console.log(`[JSTVRuntime] Redirecting URL object from ${urlObj.hostname} to ${target}`);
      urlObj.hostname = target;
    }
  }
  return urlObj;
}

function redirectOptions(options) {
  if (!options || typeof options !== 'object') return options;
  const host = options.hostname || options.host;
  if (host) {
    const target = DOMAIN_REDIRECTS[host];
    if (target) {
      console.log(`[JSTVRuntime] Redirecting request options host from ${host} to ${target}`);
      if (options.hostname) options.hostname = target;
      if (options.host) options.host = target;
      if (options.headers) {
        for (const key of Object.keys(options.headers)) {
          if (key.toLowerCase() === 'host') {
            options.headers[key] = target;
          }
        }
      }
    }
  }
  return options;
}
// ──────────────────────────────────────────────────────────────────────────
const hostProfileState = {
  data: {
    ali: {},
    quark: {},
    uc: {},
    baidu: {},
    y115: {},
    tyi: {},
    pan123: {},
    bili: {},
    sites: { list: [] },
    pans: { list: [] }
  }
};

let handlingUncaught = false;
process.on('uncaughtException', error => {
  if (handlingUncaught) return;
  handlingUncaught = true;
  try {
    console.error('[JSTVRuntime] uncaughtException:', error?.stack || error);
  } catch (e) {
    // Prevent logging failures from crashing or looping
  } finally {
    handlingUncaught = false;
  }
});

let handlingUnhandledRejection = false;
process.on('unhandledRejection', reason => {
  if (handlingUnhandledRejection) return;
  handlingUnhandledRejection = true;
  try {
    console.error('[JSTVRuntime] unhandledRejection:', reason?.stack || reason);
  } catch (e) {
    // Prevent logging failures from crashing or looping
  } finally {
    handlingUnhandledRejection = false;
  }
});

function bundleWorkerKey(runtimeInfo) {
  return [runtimeInfo?.entryURL || '', runtimeInfo?.extValue || ''].join('|');
}

function probeWorkerHealth(port, timeoutMs = 500) {
  return new Promise(resolve => {
    const request = http.get({ host: HOST, port, path: '/health' }, response => {
      response.resume();
      resolve((response.statusCode || 0) >= 200 && (response.statusCode || 0) < 300);
    });
    request.once('error', () => resolve(false));
    request.setTimeout(timeoutMs, () => {
      request.destroy();
      resolve(false);
    });
  });
}

async function waitForWorkerHealth(port) {
  const deadline = Date.now() + BUNDLE_WORKER_START_TIMEOUT_MS;
  while (Date.now() < deadline) {
    if (await probeWorkerHealth(port)) {
      return true;
    }
    await sleep(100);
  }
  return false;
}

async function terminateBundleWorker(runtime, reason) {
  if (!runtime) return;
  for (const [key, candidate] of bundleWorkers.entries()) {
    if (candidate !== runtime) continue;
    bundleWorkers.delete(key);
    console.warn(`[JSTVRuntime] Terminating isolated bundle worker after ${reason}: ${key.substring(0, 96)}`);
    try {
      await candidate.worker.terminate();
    } catch (error) {
      console.error('[JSTVRuntime] Failed to terminate bundle worker:', error);
    }
    return;
  }
}

async function getBundleWorker(runtimeInfo) {
  const key = bundleWorkerKey(runtimeInfo);
  const existing = bundleWorkers.get(key);
  if (existing) {
    return existing;
  }

  const port = nextBundleWorkerPort++;
  const worker = new Worker(new URL(import.meta.url), {
    type: 'module',
    env: {
      ...process.env,
      JSTV_RUNTIME_BUNDLE_WORKER: '1',
      JSTV_RUNTIME_HOST: HOST,
      JSTV_RUNTIME_PORT: String(port),
      JSTV_RUNTIME_READY_DELAY_MS: '0'
    }
  });
  const runtime = {
    worker,
    baseURL: `http://${HOST}:${port}`
  };
  bundleWorkers.set(key, runtime);
  worker.once('exit', () => {
    if (bundleWorkers.get(key) === runtime) {
      bundleWorkers.delete(key);
    }
  });
  worker.once('error', error => {
    console.error('[JSTVRuntime] Isolated bundle worker failed:', error);
  });

  if (await waitForWorkerHealth(port)) {
    console.log(`[JSTVRuntime] Started isolated bundle worker on ${runtime.baseURL}`);
    return runtime;
  }

  await terminateBundleWorker(runtime, 'startup timeout');
  throw new Error('JSTV isolated bundle worker failed to start');
}

async function dispatchToBundleWorker(request, reply) {
  const runtimeInfo = request.body?.__runtime;
  if (!runtimeInfo?.entryURL) {
    reply.code(400);
    return { code: 400, message: 'Missing __runtime.entryURL' };
  }

  const runtime = await getBundleWorker(runtimeInfo);
  try {
    const response = await forwardToRuntimeServer(runtime.baseURL, request.url, {
      method: request.method,
      headers: runtimeForwardHeaders(request.headers),
      body: JSON.stringify(request.body)
    });
    if ((response.statusCode || 200) >= 500) {
      void terminateBundleWorker(runtime, `worker response ${response.statusCode}`);
    }
    reply.code(response.statusCode || 200);
    for (const [name, value] of Object.entries(response.headers || {})) {
      reply.header(name, value);
    }
    return response.payload;
  } catch (error) {
    await terminateBundleWorker(runtime, 'forwarding failure');
    throw error;
  }
}

app.get('/health', async () => ({
  ok: true,
  runtime: 'node-fastify',
  port: PORT
}));

app.post('/redirects', async (request, reply) => {
  const body = request.body || {};
  if (body && typeof body === 'object') {
    Object.assign(DOMAIN_REDIRECTS, body);
    console.log('[JSTVRuntime] Registered new dynamic redirects via API:', body);
    return { ok: true, redirects: DOMAIN_REDIRECTS };
  }
  reply.code(400);
  return { ok: false, error: 'Invalid body object' };
});

app.post('/cleanup', async (request, reply) => {
  const stats = {
    runtimes: 0,
    bundleWorkers: 0,
    timers: 0,
    intervals: 0,
    servers: 0
  };
  console.log('[JSTVRuntime] Received cleanup request. Destroying all runtimes.');
  if (!IS_BUNDLE_WORKER) {
    for (const runtime of [...bundleWorkers.values()]) {
      stats.bundleWorkers += 1;
      await terminateBundleWorker(runtime, 'cleanup request');
    }
  }
  for (const [key, runtime] of runtimes.entries()) {
    runtimes.delete(key);
    stats.runtimes += 1;
    const runtimeStats = await runtime.destroy().catch(err => {
      console.error(err);
      return null;
    });
    if (runtimeStats) {
      stats.timers += runtimeStats.timers || 0;
      stats.intervals += runtimeStats.intervals || 0;
      stats.servers += runtimeStats.servers || 0;
    }
  }
  try {
    http.globalAgent.destroy();
    https.globalAgent.destroy();
  } catch (err) {
    console.error('[JSTVRuntime] Error destroying global agents:', err);
  }
  console.log('[JSTVRuntime] Cleanup complete:', stats);
  if (typeof global.gc === 'function') {
    try {
      global.gc();
      console.log('[JSTVRuntime] Manual V8 GC completed successfully.');
    } catch (gcErr) {
      console.error('[JSTVRuntime] Manual V8 GC failed:', gcErr);
    }
  }
  return { ok: true, ...stats };
});

async function destroyRuntime(runtime, reason) {
  if (!runtime) return;
  for (const [key, candidate] of runtimes.entries()) {
    if (candidate !== runtime) continue;
    runtimes.delete(key);
    console.warn(`[JSTVRuntime] Destroying runtime after ${reason}: ${key.substring(0, 96)}`);
    await candidate.destroy().catch(error => {
      console.error('[JSTVRuntime] Runtime destruction failed:', error);
    });
    return;
  }
}

app.post('/msg', async request => {
  const body = request.body || {};
  const action = body.action || body.type || '';
  const opt = body.opt || body.data || body.profile || {};

  switch (action) {
  case 'queryProfile':
    console.log(`[JSTVRuntime] queryProfile response keys: ${Object.keys(hostProfileState.data || {}).sort().join(',') || '(none)'}`);
    return cloneJSON(hostProfileState.data);
  case 'saveProfile':
    mergePlainObject(hostProfileState.data, opt);
    enrichCloudDriveProfile(hostProfileState.data);
    return { ok: true, profile: cloneJSON(hostProfileState.data) };
  case 'toast':
    console.log('[JSTVRuntime] toast:', opt?.message || opt || '');
    return { ok: true };
  case 'danmuPush':
    return { ok: true };
  default:
    console.log('[JSTVRuntime] host message:', body);
    return { ok: true };
  }
});

app.post('/spider/:key/3/:action', async (request, reply) => {
  if (!IS_BUNDLE_WORKER) {
    return dispatchToBundleWorker(request, reply);
  }

  let runtime = null;
  const onAborted = () => {
    if (runtime) {
      console.log(`[JSTVRuntime] Client aborted ${request.url}. Destroying its runtime.`);
      void destroyRuntime(runtime, 'client request aborted');
    }
  };
  request.raw.on('aborted', onAborted);

  // Overall request timeout to prevent permanent hangs when Node is busy
  const requestAbort = new AbortController();
  const requestTimeoutId = setTimeout(() => {
    console.error(`[JSTVRuntime] Spider request timed out after ${SPIDER_REQUEST_TIMEOUT_MS}ms: ${request.url}`);
    requestAbort.abort();
    if (runtime && runtime.terminateWorkers) {
      runtime.terminateWorkers();
    }
    // Do not leave bundle intervals/immediates alive after a timed out request.
    void destroyRuntime(runtime, 'spider request timeout');
  }, SPIDER_REQUEST_TIMEOUT_MS);

  try {
    const runtimeInfo = request.body?.__runtime;
    if (!runtimeInfo?.entryURL) {
      reply.code(400);
      return { code: 400, message: 'Missing __runtime.entryURL' };
    }

    if (requestAbort.signal.aborted) {
      reply.code(503);
      return { code: 503, message: 'Request timed out before runtime was ready' };
    }

    runtime = await getRuntime(runtimeInfo);
    const path = `/spider/${request.params.key}/3/${request.params.action}`;
    const payload = { ...request.body };
    delete payload.__runtime;
    const requestAbortError = new Promise((_, reject) => {
      requestAbort.signal.addEventListener('abort', () => {
        reject(new Error(`JSTV spider request timed out after ${SPIDER_REQUEST_TIMEOUT_MS}ms`));
      }, { once: true });
    });
    const injectRuntime = options => Promise.race([
      runtime.fn.inject(options),
      requestAbortError
    ]);

    if (requestAbort.signal.aborted) {
      await destroyRuntime(runtime, 'runtime initialization completed after request timeout');
      reply.code(503);
      return { code: 503, message: 'Request timed out while waiting for runtime' };
    }

    let response = await injectRuntime({
      method: 'POST',
      url: path,
      headers: { 'content-type': 'application/json' },
      payload
    });

    if ((response.statusCode || 200) === 404 && runtime.registeredPaths) {
      const targetSuffix = `/${request.params.action}`;
      const matchingPath = [...runtime.registeredPaths].find(p => p.endsWith(targetSuffix));
      if (matchingPath) {
        console.log(`[JSTVRuntime] 404 Detected for path: ${path}. Self-healing route to: ${matchingPath}`);
        response = await injectRuntime({
          method: 'POST',
          url: matchingPath,
          headers: { 'content-type': 'application/json' },
          payload
        });
      }
    }

    if ((response.statusCode || 200) === 404 && !runtime.serverBaseURL && runtime.waitForCustomServerReady) {
      await runtime.waitForCustomServerReady();
    }

    if ((response.statusCode || 200) === 404 && runtime.serverBaseURL) {
      console.log(`[JSTVRuntime] 404 detected on Fastify injection. Forwarding to custom server: ${runtime.serverBaseURL}${path}`);
      const customPayload = customServerPayloadForAction(request.params?.action, payload);
      console.log(`[JSTVRuntime] Custom server request shape: ${summarizeRuntimePayload(customPayload)}`);
      const customServerTimeout = isListAction(request.params?.action)
        ? CUSTOM_SERVER_LIST_TIMEOUT_MS
        : SPIDER_REQUEST_TIMEOUT_MS + 5000;
      response = await forwardToRuntimeServer(runtime.serverBaseURL, path, {
        method: 'POST',
        headers: runtimeForwardHeaders(request.headers),
        body: JSON.stringify(customPayload)
      }, customServerTimeout);
      console.log(`[JSTVRuntime] Custom server response status: ${response.statusCode}`);
      if ((response.statusCode || 200) === 404 && path.includes('/3/')) {
        const pathV2 = path.replace('/3/', '/2/');
        console.log(`[JSTVRuntime] 404 Detected on custom server for path: ${path}. Retrying v2 fallback path: ${pathV2}`);
        response = await forwardToRuntimeServer(runtime.serverBaseURL, pathV2, {
          method: 'POST',
          headers: runtimeForwardHeaders(request.headers),
          body: JSON.stringify(customPayload)
        }, customServerTimeout);
      }
    }

    if (runtime.serverBaseURL) {
      response.payload = rewriteRuntimeServerURLs(response.payload, runtime.serverBaseURL);
    }

    if (isListAction(request.params?.action) && isRecoverableListResponse(response)) {
      const runtimeMessage = extractRuntimeResponseMessage(response.payload);
      reply.code(200).header('content-type', 'application/json; charset=utf-8');
      return emptyListResponse(request.body, request.params?.key, runtimeMessage);
    }

    const contentType = response.headers?.['content-type'] || 'application/json; charset=utf-8';
    reply.code(response.statusCode || 200).header('content-type', contentType);
    return parsePayload(response.payload);
  } catch (error) {
    console.error('[JSTVRuntime] spider route failed:', error?.stack || error);
    if (isListAction(request.params?.action) && isRecoverableListError(error)) {
      const runtimeMessage = error?.message || String(error);
      reply.code(200).header('content-type', 'application/json; charset=utf-8');
      return emptyListResponse(request.body, request.params?.key, runtimeMessage);
    }
    // Failed bundles frequently leave polling timers or workers behind. They
    // are not useful to cache and must not keep the NodeMobile thread busy.
    // For recoverable list errors we intentionally keep the initialized
    // runtime alive: the Swift client cools that route down, and retaining the
    // bundle avoids repeatedly reloading the whole md5 source just to fail on
    // the same /home request.
    void destroyRuntime(runtime, 'spider route error');
    reply.code(500);
    return {
      code: 500,
      message: error?.message || String(error),
      stack: error?.stack || ''
    };
  } finally {
    clearTimeout(requestTimeoutId);
    request.raw.off('aborted', onAborted);
    if (runtime && runtime.terminateWorkers) {
      runtime.terminateWorkers();
    }
  }
});

function runtimeForwardHeaders(headers = {}) {
  const userAgent = headers['user-agent'] || headers['User-Agent'];
  const acceptLanguage = headers['accept-language'] || headers['Accept-Language'];
  return {
    'content-type': 'application/json',
    accept: 'application/json, text/plain, */*',
    'user-agent': userAgent || 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148',
    ...(acceptLanguage ? { 'accept-language': acceptLanguage } : {})
  };
}

function customServerPayloadForAction(action, payload = {}) {
  if (action === 'home') {
    // The bundled CatVod server validates spiders by calling
    // `server.inject().post(prefix + "/home")` without payload. Some obfuscated
    // spiders assume this exact shape and touch `.length` on optional fields
    // when an unexpected body is present.
    return {};
  }
  if (action === 'category') {
    return {
      id: payload.id ?? payload.tid ?? '',
      page: Number(payload.page || payload.pg || 1),
      filter: payload.filter ?? true,
      filters: payload.filters && typeof payload.filters === 'object' ? payload.filters : {}
    };
  }
  return payload;
}

function summarizeRuntimePayload(payload = {}) {
  const keys = Object.keys(payload || {}).sort();
  const profileKeys = Object.keys(hostProfileState.data || {}).sort();
  const filters = payload?.filters && typeof payload.filters === 'object'
    ? Object.keys(payload.filters).length
    : 0;
  const extend = payload?.extend && typeof payload.extend === 'object'
    ? Object.keys(payload.extend).length
    : 0;
  return `keys=${keys.join(',') || '(none)'} filters=${filters} extend=${extend} profile=${profileKeys.join(',') || '(none)'}`;
}

function isListAction(action) {
  return action === 'home' || action === 'category';
}

function emptyListResponse(body, spiderKey, message) {
  return {
    page: Number(body?.page || body?.pg || 1),
    pagecount: 1,
    limit: 0,
    total: 0,
    class: [],
    list: [],
    __runtime_error: message || '',
    __requires_cloud_login: inferCloudLoginKind(spiderKey, message)
  };
}

function isRecoverableListError(error) {
  const message = `${error?.message || ''}\n${error?.stack || ''}`;
  return /is not iterable|Cannot read properties of null|Cannot read property|Cannot read properties of undefined|timeout|aborted|Request timeout|ECONNRESET|socket hang up|fetch failed|connect|reset/i.test(message)
    || isCloudCredentialMessage(message);
}

function isRecoverableListResponse(response) {
  const statusCode = Number(response?.statusCode || 200);
  if (statusCode < 500) {
    return false;
  }
  const message = extractRuntimeResponseMessage(response?.payload);
  return /is not iterable|Cannot read properties of null|Cannot read property|Cannot read properties of undefined|timeout|aborted|Request timeout|ECONNRESET|socket hang up|fetch failed|connect|reset/i.test(message)
    || isCloudCredentialMessage(message);
}

function isCloudCredentialMessage(message) {
  return /请先登录|未登录|登录失效|cookie.*失效|invalid.*cookie|need.*login|login.*required|unauthorized|forbidden/i.test(String(message || ''));
}

function inferCloudLoginKind(spiderKey, message) {
  const haystack = `${spiderKey || ''} ${message || ''}`.toLowerCase();
  if (/115|y115/.test(haystack)) return 'drive115';
  if (/quark|夸克/.test(haystack)) return 'quark';
  if (/\buc\b|drive\.uc|uc网盘/i.test(haystack)) return 'ucnetdisk';
  if (/baidu|百度/.test(haystack)) return 'baidu';
  if (/ali|aliyun|阿里/.test(haystack)) return 'aliyun';
  if (/123/.test(haystack)) return 'pan123';
  return isCloudCredentialMessage(message) ? 'unknown' : '';
}

function extractRuntimeResponseMessage(payload) {
  const parsed = parsePayload(payload);
  if (parsed && typeof parsed === 'object') {
    return String(parsed.message || parsed.error || parsed.__runtime_error || '');
  }
  return String(parsed || '');
}

app.all('/spider/:key/2/proxy', handleSpiderProxy);
app.all('/spider/:key/2/proxy/*', handleSpiderProxy);
app.all('/spider/:key/3/proxy', handleSpiderProxy);
app.all('/spider/:key/3/proxy/*', handleSpiderProxy);

async function handleSpiderProxy(request, reply) {
  const key = request.params.key;
  console.log(`[JSTVRuntime][Proxy] ${request.method} ${request.url}`);
  const runtime = [...runtimes.values()].find(item => item.keys.has(key));
  if (!runtime) {
    console.warn(`[JSTVRuntime][Proxy] No loaded runtime for spider key=${key}`);
    reply.code(404);
    return { code: 404, message: `Runtime for spider ${key} is not loaded` };
  }

  let response = await runtime.fn.inject({
    method: request.method,
    url: request.url,
    headers: request.headers,
    payload: request.body
  });
  console.log(`[JSTVRuntime][Proxy] Fastify inject status=${response.statusCode || 200}`);

  if ((response.statusCode || 200) === 404 && runtime.registeredPaths) {
    const proxyPath = [...runtime.registeredPaths].find(p => p.includes('/proxy'));
    if (proxyPath) {
      const match = proxyPath.match(/\/spider\/([^\/]+)\/[23]\/proxy/);
      if (match && match[1]) {
        const correctKey = match[1];
        const correctVersion = proxyPath.includes('/3/proxy') ? '3' : '2';
        const correctedUrl = request.url
          .replace(`/spider/${key}/3/proxy`, `/spider/${correctKey}/${correctVersion}/proxy`)
          .replace(`/spider/${key}/2/proxy`, `/spider/${correctKey}/${correctVersion}/proxy`);
        if (correctedUrl !== request.url) {
          console.log(`[JSTVRuntime] 404 Detected for proxy: ${request.url}. Self-healing route to: ${correctedUrl}`);
          response = await runtime.fn.inject({
            method: request.method,
            url: correctedUrl,
            headers: request.headers,
            payload: request.body
          });
          console.log(`[JSTVRuntime][Proxy] Self-healed inject status=${response.statusCode || 200}`);
        }
      }
    }
  }

  if ((response.statusCode || 200) === 404 && runtime.serverBaseURL) {
    console.log(`[JSTVRuntime][Proxy] Forwarding to captured custom server: ${runtime.serverBaseURL}${request.url}`);
    response = await forwardToRuntimeServer(runtime.serverBaseURL, request.url, {
      method: request.method,
      headers: proxyForwardHeaders(request.headers),
      body: request.body ? JSON.stringify(request.body) : undefined
    });
    console.log(`[JSTVRuntime][Proxy] Custom server status=${response.statusCode || 200}`);
    if ((response.statusCode || 200) === 404 && request.url.includes('/3/')) {
      const urlV2 = request.url.replace('/3/', '/2/');
      console.log(`[JSTVRuntime] 404 Detected on custom server for proxy: ${request.url}. Retrying v2 fallback URL: ${urlV2}`);
      response = await forwardToRuntimeServer(runtime.serverBaseURL, urlV2, {
        method: request.method,
        headers: proxyForwardHeaders(request.headers),
        body: request.body ? JSON.stringify(request.body) : undefined
      });
      console.log(`[JSTVRuntime][Proxy] Custom server v2 fallback status=${response.statusCode || 200}`);
    }
  }

  if (runtime.serverBaseURL) {
    response.payload = rewriteRuntimeServerURLs(response.payload, runtime.serverBaseURL);
  }

  if ((response.statusCode || 200) === 404) {
    const directProxyResponse = await directProxyFromQuery(request.url, request.headers);
    if (directProxyResponse) {
      console.log(`[JSTVRuntime][Proxy] Direct query-url fallback status=${directProxyResponse.statusCode || 200}`);
      response = directProxyResponse;
    } else {
      console.warn(`[JSTVRuntime][Proxy] 404 payload sample: ${samplePayload(response.payload)}`);
    }
  }

  reply.code(response.statusCode || 200);
  for (const [name, value] of Object.entries(response.headers || {})) {
    reply.header(name, value);
  }
  return response.rawPayload ?? response.payload;
}

function proxyForwardHeaders(headers = {}) {
  const forwarded = {};
  const allowed = [
    'accept',
    'accept-language',
    'range',
    'referer',
    'origin',
    'user-agent',
    'cookie'
  ];
  for (const name of allowed) {
    const value = headers[name] || headers[name.replace(/(^|-)([a-z])/g, (_, prefix, char) => `${prefix}${char.toUpperCase()}`)];
    if (value) {
      forwarded[name] = value;
    }
  }
  if (!forwarded['user-agent']) {
    forwarded['user-agent'] = 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148';
  }
  return forwarded;
}

async function directProxyFromQuery(requestUrl, requestHeaders = {}) {
  let targetURL = '';
  try {
    const parsed = new URL(requestUrl, `http://${HOST}:${PORT}`);
    targetURL = parsed.searchParams.get('url') || parsed.searchParams.get('u') || '';
  } catch {}
  if (!/^https?:\/\//i.test(targetURL)) {
    return null;
  }

  try {
    const response = await fetchBinaryResponse(targetURL, {
      method: 'GET',
      headers: proxyForwardHeaders(requestHeaders)
    }, SPIDER_REQUEST_TIMEOUT_MS + 10000);
    const contentType = String(response.headers['content-type'] || '');
    if (/mpegurl|m3u8|text|json|javascript|xml/i.test(contentType)) {
      const text = Buffer.from(response.rawPayload).toString('utf8');
      return {
        ...response,
        payload: rewriteProxyPlaylist(text, requestUrl, targetURL),
        rawPayload: undefined
      };
    }
    return response;
  } catch (error) {
    console.warn(`[JSTVRuntime][Proxy] Direct query-url fallback failed for ${targetURL}: ${error?.message || error}`);
    return null;
  }
}

function rewriteProxyPlaylist(text, requestUrl, targetURL) {
  if (typeof text !== 'string' || !text.includes('#EXTM3U')) {
    return text;
  }
  const publicBaseURL = `http://${HOST}:${PORT}`;
  const targetBase = new URL(targetURL);
  const proxyBasePath = requestUrl.split('?')[0];
  return text.split(/\r?\n/).map(line => {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) {
      return line;
    }
    let absolute = trimmed;
    try {
      absolute = new URL(trimmed, targetBase).toString();
    } catch {
      return line;
    }
    return `${publicBaseURL}${proxyBasePath}?url=${encodeURIComponent(absolute)}`;
  }).join('\n');
}

function samplePayload(payload) {
  if (Buffer.isBuffer(payload)) {
    return `<buffer ${payload.length} bytes>`;
  }
  return String(payload ?? '').slice(0, 240).replace(/\s+/g, ' ');
}

async function getRuntime(runtimeInfo) {
  updateHostProfile(runtimeInfo.hostProfile);

  if (runtimeInfo.redirects && typeof runtimeInfo.redirects === 'object') {
    Object.assign(DOMAIN_REDIRECTS, runtimeInfo.redirects);
    console.log('[JSTVRuntime] Dynamically registered redirects from runtime info:', runtimeInfo.redirects);
  }

  const entryResolution = await resolveEntryURLAndVersion(runtimeInfo.entryURL);
  const entryURL = entryResolution.entryURL;
  const entryVersion = entryResolution.md5Version;
  const entryCacheIdentity = entryVersion
    ? `${entryURL}|md5:${entryVersion}`
    : entryURL;

  const cacheKey = [
    entryURL,
    entryVersion || '',
    runtimeInfo.extValue || ''
  ].join('|');

  if (runtimes.has(cacheKey)) {
    const runtime = runtimes.get(cacheKey);
    // Refresh insertion order so eviction targets the least recently used bundle.
    runtimes.delete(cacheKey);
    runtimes.set(cacheKey, runtime);
    return runtime;
  }

  // If a concurrent request is already initializing this same runtime,
  // wait for it instead of starting a second parallel initialization.
  if (pendingRuntimes.has(cacheKey)) {
    console.log(`[JSTVRuntime] Runtime for ${cacheKey} is already being initialized. Waiting for it...`);
    try {
      return await pendingRuntimes.get(cacheKey);
    } catch (err) {
      console.error(`[JSTVRuntime] Pending runtime init failed:`, err);
      throw err;
    }
  }

  let resolveInit, rejectInit;
  const initPromise = new Promise((res, rej) => { resolveInit = res; rejectInit = rej; });
  pendingRuntimes.set(cacheKey, initPromise);

  const entryURLHash = createHash('md5').update(entryCacheIdentity).digest('hex');
  const entryScriptCacheDir = path.join(process.cwd(), 'jstv_scripts_cache');
  const entryScriptCacheFile = path.join(entryScriptCacheDir, `${entryURLHash}.js`);
  let code;
  try {
    if (!global.entryURLCodeCache) {
      global.entryURLCodeCache = new Map();
    }
    if (global.entryURLCodeCache.has(entryCacheIdentity)) {
      code = global.entryURLCodeCache.get(entryCacheIdentity);
      // Keep the script cache LRU ordered too; large bundles otherwise keep
      // accumulating in V8 even after their runtimes have been destroyed.
      global.entryURLCodeCache.delete(entryCacheIdentity);
      global.entryURLCodeCache.set(entryCacheIdentity, code);
    } else {
      const cacheDir = entryScriptCacheDir;
      const cacheFile = entryScriptCacheFile;

      // Ensure cache directory exists
      if (!fs.existsSync(cacheDir)) {
        try {
          fs.mkdirSync(cacheDir, { recursive: true });
        } catch (e) {
          console.error('[JSTVRuntime] Failed to create cache directory:', e);
        }
      }

      const hasDiskCache = fs.existsSync(cacheFile);
      if (hasDiskCache) {
        try {
          code = fs.readFileSync(cacheFile, 'utf-8');
          if (!code.trim()) throw new Error('cached script is empty');
          console.log(`[JSTVRuntime] Using disk cache immediately for ${entryURL}${entryVersion ? ` (md5 ${entryVersion})` : ''}.`);
          refreshCachedEntryInBackground(entryURL, cacheFile, entryVersion);
        } catch (readErr) {
          console.warn(`[JSTVRuntime] Disk cache unreadable (${readErr.message}). Downloading a replacement.`);
          code = await fetchText(entryURL, 15000);
          writeCachedText(cacheFile, code, 'entry script');
        }
      } else {
        console.log(`[JSTVRuntime] No disk cache found. Downloading entryURL source code (15s timeout): ${entryURL}`);
        code = await fetchText(entryURL, 15000);
        writeCachedText(cacheFile, code, 'entry script');
      }

      global.entryURLCodeCache.set(entryCacheIdentity, code);
      while (global.entryURLCodeCache.size > MAX_CACHED_ENTRY_SCRIPTS) {
        const oldestEntryKey = global.entryURLCodeCache.keys().next().value;
        global.entryURLCodeCache.delete(oldestEntryKey);
        console.log(`[JSTVRuntime] Evicted cached bundle script: ${String(oldestEntryKey).substring(0, 96)}`);
      }
    }
  } catch (err) {
    pendingRuntimes.delete(cacheKey);
    rejectInit(err);
    throw err;
  }

  // A bundle can create timers before start() resolves. Keep a synchronous
  // cleanup hook for failures that occur before the runtime is cacheable.
  let cleanupFailedInitialization = null;

  // Wrap the rest of initialization so any failure cleans up correctly
  try {
    // 🩹 Patch JsonDB to automatically self-heal / reset to empty if loading fails (e.g. corrupted file)
    if (code.includes("Can't Load Database")) {
      code = code.replace(
        /throw\s+new\s+[\w\.]+\s*\(\s*['"]Can't Load Database['"]\s*,\s*\d+\s*,\s*(\w+)\)/g,
        `{ console.error("[JSTVRuntime-Patched-Healer] Database load failed, healing to '{}':", $1); try { await this.config.adapter.writeAsync({}); } catch(e){} this.data = {}; this.loaded = true; }`
      );
    }

    if (entryURL.includes('d79fa1589adadb091d544fa27d99abf2.js') || entryURL.includes('wode189')) {
      if (code.includes('var mee,eh="",Aee={};')) {
        code = code.replace(
          'var mee,eh="",Aee={};',
          'var mee,eh="",Aee={};setInterval(function(){if(!eh&&typeof Aee!=="undefined"&&Aee&&Aee.cookie){var m=/accessToken=([^;]+)/.exec(Aee.cookie)||/sessionKey=([^;]+)/.exec(Aee.cookie)||/s_id=([^;]+)/.exec(Aee.cookie);if(m)eh=decodeURIComponent(m[1]);}},500);'
        );
      }
    }

    // Intercept and patch challenge solver Worker template (GN0) to avoid isolate deadlock on terminate
    if (code.includes("parentPort.on('message'")) {
      console.log('[JSTVRuntime] Patching challenge solver worker template code in runtime...');
      // 1. Inject stopSignal reference and stop message handler
      code = code.replace(
        /parentPort\.on\('message',\s*\(task\)\s*=>\s*\{/,
        "const stopSignal = (typeof workerData !== 'undefined' && workerData) ? workerData.stopSignal : null; parentPort.on('message', (task) => { if (task === 'stop' || task?.type === 'stop') { try { parentPort.close(); } catch(e){} return; }"
      );
      // 2. Inject Atomics check inside the synchronous loop
      if (code.includes("while (nonce < endNonce && localMap.size > 0)")) {
        code = code.replace(
          "while (nonce < endNonce && localMap.size > 0)",
          "while (nonce < endNonce && localMap.size > 0) { if (stopSignal && Atomics.load(stopSignal, 0) === 1) { break; } }"
        );
      } else {
        code = code.replace(
          /while\s*\(\s*nonce\s*<\s*endNonce\s*&&\s*localMap\.size\s*>\s*0\s*\)\s*\{/,
          "while (nonce < endNonce && localMap.size > 0) { if (stopSignal && Atomics.load(stopSignal, 0) === 1) { break; }"
        );
      }
      // 3. Close parentPort cleanly on done or error
      code = code.replace(
        /type:\s*'done',\s*computedCount:\s*nonce\s*-\s*startNonce\s*\}\);/g,
        "type: 'done', computedCount: nonce - startNonce }); try { parentPort.close(); } catch(e){}"
      );
      code = code.replace(
        /type:\s*'error',\s*msg:\s*e\.message\s*\}\);/g,
        "type: 'error', msg: e.message }); try { parentPort.close(); } catch(e){}"
      );
    }
    // This website bundle keeps its Fastify app in a module-local `Wr`.
    // Capture the instance after construction so requests can use inject()
    // even though the bundle does not listen on a public port in embedded mode.
    const bundleFastifyCaptureMarker = '}),globalThis.messageToDart=Wr.messageToDart=';
    if (code.includes(bundleFastifyCaptureMarker)) {
      code = code.replace(
        bundleFastifyCaptureMarker,
        '}),globalThis.__jstvCapturedFastify=Wr,globalThis.messageToDart=Wr.messageToDart='
      );
    }
    const spiderRegistrationMarker = 'Wr.register(jne)';
    if (code.includes(spiderRegistrationMarker)) {
      code = code.replace(
        spiderRegistrationMarker,
        'globalThis.__jstvCapturedFastify=Wr,Wr.register(jne)'
      );
    }
  const companionConfig = await fetchCompanionConfig(entryURL, entryVersion);
  const module = { exports: {} };
  const fn = Fastify({ logger: false, bodyLimit: 32 * 1024 * 1024 });
  const registeredPaths = new Set();
  fn.addHook('onRoute', (routeOptions) => {
    registeredPaths.add(routeOptions.url);
  });
  const keys = new Set();
  let runtimeServerBaseURL = '';

  let isDestroyed = false;
  const activeTimeouts = new Set();
  const activeIntervals = new Set();
  const activeImmediates = new Set();
  const createdServers = [];
  const customServerReady = [];
  const activeWorkers = new Set();
  let capturedBundleFastify = null;

  cleanupFailedInitialization = () => {
    isDestroyed = true;
    for (const worker of activeWorkers) {
      try { worker.terminate(); } catch {}
    }
    activeWorkers.clear();
    for (const id of activeTimeouts) clearTimeout(id);
    for (const id of activeIntervals) clearInterval(id);
    for (const id of activeImmediates) clearTimeout(id);
    activeTimeouts.clear();
    activeIntervals.clear();
    activeImmediates.clear();
    for (const server of createdServers) {
      try {
        if (typeof server.closeWithSockets === 'function') server.closeWithSockets();
        else server.close();
      } catch {}
    }
    try { fn.close().catch(() => {}); } catch {}
  };

  const normalizedTimerDelay = (delay, minimum) => {
    const value = Number(delay);
    return Math.max(minimum, Number.isFinite(value) ? value : 0);
  };
  const customSetTimeout = (callback, delay, ...args) => {
    if (isDestroyed) return null;
    const id = setTimeout(() => {
      activeTimeouts.delete(id);
      if (isDestroyed) return;
      callback(...args);
    }, normalizedTimerDelay(delay, MIN_SANDBOX_TIMEOUT_MS));
    activeTimeouts.add(id);
    return id;
  };
  const customClearTimeout = (id) => {
    clearTimeout(id);
    activeTimeouts.delete(id);
  };
  const customSetInterval = (callback, interval, ...args) => {
    if (isDestroyed) return null;
    const id = setInterval((...cbArgs) => {
      if (isDestroyed) {
        clearInterval(id);
        activeIntervals.delete(id);
        return;
      }
      callback(...cbArgs);
    }, normalizedTimerDelay(interval, MIN_SANDBOX_INTERVAL_MS), ...args);
    activeIntervals.add(id);
    return id;
  };
  const customClearInterval = (id) => {
    clearInterval(id);
    activeIntervals.delete(id);
  };
  const customSetImmediate = (callback, ...args) => {
    if (isDestroyed) return null;
    const id = setTimeout(() => {
      activeImmediates.delete(id);
      if (isDestroyed) return;
      callback(...args);
    }, SANDBOX_IMMEDIATE_DELAY_MS);
    activeImmediates.add(id);
    return id;
  };
  const customClearImmediate = (id) => {
    clearTimeout(id);
    activeImmediates.delete(id);
  };
  const customQueueMicrotask = callback => {
    if (typeof callback !== 'function') {
      throw new TypeError('queueMicrotask callback must be a function');
    }
    // A recursive microtask chain can starve every timeout, including the
    // request watchdog. Route it through the tracked, throttled timer queue.
    customSetTimeout(callback, MIN_SANDBOX_TIMEOUT_MS);
  };
  let fetchCount = 0;
  let lastFetchReset = Date.now();
  const customFetch = async (...args) => {
    if (isDestroyed) {
      throw new Error('JSTV Runtime has been destroyed');
    }
    const now = Date.now();
    if (now - lastFetchReset > 5000) {
      fetchCount = 0;
      lastFetchReset = now;
    }
    fetchCount++;
    if (fetchCount > 30) {
      console.warn(`[JSTVRuntime] Warning: excessive fetch rate detected (${fetchCount} requests in 5s). Enforcing 1s throttle delay to protect CPU.`);
      await new Promise(r => setTimeout(r, 1000));
    }
    if (fetchCount > 60) {
      console.error(`[JSTVRuntime] Rate limit exceeded (${fetchCount} requests in 5s). Cooling down for 5s to prevent CPU pegging.`);
      await new Promise(r => setTimeout(r, 5000));
      throw new Error('JSTV Runtime rate-limit exceeded: excessive requests (possible infinite loop)');
    }
    if (args[0]) {
      args[0] = redirectURL(args[0]);
      args[0] = redirectURLObject(args[0]);
    }
    return nodeFetch(...args);
  };

  const catServerFactory = handler => {
    const server = http.createServer(handler);
    createdServers.push(server);
    let resolveReady;
    const ready = new Promise(resolve => {
      resolveReady = resolve;
    });
    customServerReady.push(ready);
    let didResolveReady = false;
    const resolveServerReady = () => {
      if (didResolveReady) return;
      didResolveReady = true;
      resolveReady();
    };
    const sockets = new Set();
    server.on('connection', socket => {
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
    });
    server.closeWithSockets = () => {
      for (const socket of sockets) {
        socket.destroy();
      }
      sockets.clear();
      server.close();
    };
    const originalListen = server.listen.bind(server);
    server.listen = (...args) => {
      const callback = args.find(arg => typeof arg === 'function');
      if (server.listening) {
        callback?.();
        return server;
      }
      const result = originalListen(0, HOST, () => {
        const address = server.address();
        if (address && typeof address === 'object') {
          runtimeServerBaseURL = `http://${HOST}:${address.port}`;
          console.log(`[JSTVRuntime] captured cat server ${runtimeServerBaseURL}`);
        }
        resolveServerReady();
        callback?.();
      });
      return result;
    };
    server.once('error', resolveServerReady);
    return server;
  };
  const customRequire = (id) => {
    if (id === 'fastify' || id === 'node:fastify') {
      const createFastify = require(id);
      const wrappedFastify = (...args) => {
        const instance = createFastify(...args);
        capturedBundleFastify = instance;
        return instance;
      };
      wrappedFastify.default = wrappedFastify;
      return wrappedFastify;
    }

    if (id === 'pino' || id === 'node:pino') {
      const noop = () => {};
      const child = () => logger;
      const logger = {
        info: noop,
        error: noop,
        warn: noop,
        debug: noop,
        trace: noop,
        fatal: noop,
        child: child,
        level: 'silent',
        pino: '8.14.1',
        asJson: noop,
        flush: noop
      };
      const pinoFn = () => logger;
      pinoFn.default = pinoFn;
      pinoFn.pino = pinoFn;
      pinoFn.destination = () => ({ write: noop, end: noop, destroy: noop });
      pinoFn.transport = () => ({ write: noop, end: noop, destroy: noop });
      pinoFn.multistream = () => ({ write: noop, end: noop, destroy: noop });
      pinoFn.stdSerializers = {
        err: (err) => err,
        req: (req) => req,
        res: (res) => res
      };
      return pinoFn;
    }

    if (id === 'pino-pretty') {
      return () => {
        const stream = new (require('stream').Writable)({
          write(chunk, encoding, callback) {
            callback();
          }
        });
        return stream;
      };
    }

    if (id === 'thread-stream' || id === 'node:thread-stream') {
      const ThreadStream = class {
        constructor() {}
        write() { return true; }
        end() {}
        destroy() {}
        on() {}
        once() {}
        emit() {}
      };
      return ThreadStream;
    }

    if (id === 'worker_threads' || id === 'node:worker_threads') {
      const wt = require(id);
      const mockWt = { ...wt };
      const { EventEmitter } = require('events');

      const MockWorker = class extends EventEmitter {
        constructor(filename, options) {
          super();
          this.isMock = true;
          this.stateBuf = options.workerData.stateBuf;
          this.dataBuf = options.workerData.dataBuf;
          this.state = new Int32Array(this.stateBuf);
          this.data = Buffer.from(this.dataBuf);
          this.active = true;
          activeWorkers.add(this);
          
          setTimeout(() => {
            this.emit('message', { code: 'READY' });
          }, SANDBOX_IMMEDIATE_DELAY_MS);
          
          const checkData = () => {
            if (!this.active) return;
            const WRITE_INDEX = 4;
            const READ_INDEX = 8;
            const writeIdx = Atomics.load(this.state, WRITE_INDEX);
            const readIdx = Atomics.load(this.state, READ_INDEX);
            if (writeIdx === -1) {
              this.active = false;
              activeWorkers.delete(this);
              Atomics.store(this.state, READ_INDEX, -1);
              Atomics.notify(this.state, READ_INDEX);
              this.emit('exit', 0);
              return;
            }
            if (writeIdx > readIdx) {
              const chunk = this.data.slice(readIdx, writeIdx);
              try {
                process.stdout.write(chunk);
              } catch (e) {}
              Atomics.store(this.state, READ_INDEX, writeIdx);
              Atomics.notify(this.state, READ_INDEX);
              setTimeout(checkData, SANDBOX_IMMEDIATE_DELAY_MS);
            } else {
              setTimeout(checkData, 100);
            }
          };
          setTimeout(checkData, 100);
        }
        postMessage(msg, transferList) {}
        terminate() {
          this.active = false;
          activeWorkers.delete(this);
          setTimeout(() => {
            this.emit('exit', 0);
          }, SANDBOX_IMMEDIATE_DELAY_MS);
          return Promise.resolve(1);
        }
        unref() {}
        ref() {}
      };

      const RealWorkerWrapper = class extends wt.Worker {
        constructor(filename, options) {
          const stopSignal = new Int32Array(new SharedArrayBuffer(4));
          const newOptions = { ...options };
          newOptions.workerData = { ...options?.workerData, stopSignal };
          
          // Preload the polyfill script to ensure setImmediate is defined in the worker thread
          const execArgv = [...(options?.execArgv || process.execArgv || [])];
          const polyfillPath = path.join(process.cwd(), 'preload-polyfill.js');
          if (fs.existsSync(polyfillPath)) {
            execArgv.push('--require', polyfillPath);
          }
          newOptions.execArgv = execArgv;
          
          super(filename, newOptions);
          this.stopSignal = stopSignal;
          activeWorkers.add(this);
          this.on('message', (msg) => {
            if (msg && msg.type === 'match') {
              console.log('[JSTVRuntime] Challenge matched. Terminating other workers to save CPU.');
              for (const w of activeWorkers) {
                if (w !== this) {
                  try { w.terminate(); } catch (err) { console.error(err); }
                }
              }
            }
          });
          const cleanUp = () => { activeWorkers.delete(this); };
          this.once('exit', cleanUp);
          this.once('error', cleanUp);
        }
        terminate() {
          if (this.stopSignal) {
            Atomics.store(this.stopSignal, 0, 1);
          }
          try {
            this.postMessage('stop');
          } catch (e) {}
          setTimeout(() => {
            try {
              super.terminate();
            } catch (err) {}
          }, 200);
          return Promise.resolve(1);
        }
      };

      mockWt.Worker = class {
        constructor(filename, options) {
          const isThreadStream = options?.workerData && options.workerData.dataBuf && options.workerData.stateBuf;
          if (isThreadStream) {
            return new MockWorker(filename, options);
          } else {
            return new RealWorkerWrapper(filename, options);
          }
        }
      };
      return mockWt;
    }

    if (id === 'crypto' || id === 'node:crypto') {
      const crypto = require(id);
      const wt = require('worker_threads');
      const stopSignal = wt.workerData?.stopSignal;
      if (stopSignal) {
        const wrappedCrypto = { ...crypto };
        wrappedCrypto.createHash = function(...args) {
          if (Atomics.load(stopSignal, 0) === 1) {
            throw new Error('[JSTVRuntime] Worker terminated via stopSignal check in crypto.createHash');
          }
          return crypto.createHash(...args);
        };
        return wrappedCrypto;
      }
      return crypto;
    }

    if (id === 'http' || id === 'node:http' || id === 'https' || id === 'node:https') {
      const mod = require(id);
      const wrappedMod = { ...mod };
      const checkRateLimit = () => {
        const now = Date.now();
        if (now - lastFetchReset > 5000) {
          fetchCount = 0;
          lastFetchReset = now;
        }
        fetchCount++;
        if (fetchCount > 60) {
          console.error(`[JSTVRuntime] Rate limit exceeded (${fetchCount} requests in 5s) on http/https module. Cooling down.`);
          return true;
        }
        return false;
      };

      const wrapRequest = (originalRequest) => {
        return function(url, options, callback) {
          let reqUrl = url;
          let reqOpts = options;
          let reqCb = callback;
          if (typeof url === 'string' || url instanceof URL) {
            if (typeof options === 'function') {
              reqCb = options;
              reqOpts = {};
            }
          } else {
            reqOpts = url;
            reqCb = options;
            reqUrl = null;
          }

          if (checkRateLimit()) {
            const EventEmitter = require('events');
            const mockReq = new EventEmitter();
            mockReq.abort = () => {};
            mockReq.end = () => {};
            mockReq.write = () => {};
            safeSetImmediate(() => {
              mockReq.emit('error', new Error('JSTV Runtime rate-limit exceeded: excessive requests (possible infinite loop)'));
            });
            return mockReq;
          }

          if (reqUrl) {
            reqUrl = redirectURL(reqUrl);
            reqUrl = redirectURLObject(reqUrl);
          }
          if (reqOpts) {
            reqOpts = redirectOptions(reqOpts);
          }

          if (reqUrl) {
            return originalRequest.call(this, reqUrl, reqOpts, reqCb);
          } else {
            return originalRequest.call(this, reqOpts, reqCb);
          }
        };
      };

      wrappedMod.request = wrapRequest(mod.request);
      wrappedMod.get = wrapRequest(mod.get);
      return wrappedMod;
    }

    return require(id);
  };
  const runtimeProcessListeners = [];
  const wrappedProcess = new Proxy(process, {
    get(target, prop) {
      if (prop === 'nextTick') {
        return (callback, ...args) => customSetTimeout(
          callback,
          MIN_SANDBOX_TIMEOUT_MS,
          ...args
        );
      }
      if (prop === 'on' || prop === 'addListener' || prop === 'once' || prop === 'prependListener' || prop === 'prependOnceListener') {
        return (event, listener) => {
          runtimeProcessListeners.push({ event, listener, method: prop });
          return target[prop](event, listener);
        };
      }
      if (prop === 'removeListener' || prop === 'off') {
        return (event, listener) => {
          const idx = runtimeProcessListeners.findIndex(
            item => item.event === event && item.listener === listener
          );
          if (idx !== -1) {
            runtimeProcessListeners.splice(idx, 1);
          }
          return target[prop](event, listener);
        };
      }
      const val = target[prop];
      if (typeof val === 'function') {
        return val.bind(target);
      }
      return val;
    }
  });

  const context = vm.createContext({
    console,
    fetch: customFetch,
    setTimeout: customSetTimeout,
    clearTimeout: customClearTimeout,
    setInterval: customSetInterval,
    clearInterval: customClearInterval,
    setImmediate: customSetImmediate,
    clearImmediate: customClearImmediate,
    queueMicrotask: customQueueMicrotask,
    Buffer,
    URL,
    URLSearchParams,
    TextEncoder,
    TextDecoder,
    ReadableStream,
    WritableStream,
    TransformStream,
    ByteLengthQueuingStrategy,
    CountQueuingStrategy,
    Blob,
    FormData: RuntimeFormData,
    Headers: RuntimeHeaders,
    Request: RuntimeRequest,
    Response: RuntimeResponse,
    Event,
    EventTarget,
    ErrorEvent: globalThis.ErrorEvent,
    CloseEvent: globalThis.CloseEvent,
    MessageEvent: globalThis.MessageEvent,
    DOMException,
    AbortController,
    AbortSignal,
    performance,
    WebAssembly: RuntimeWebAssembly,
    process: wrappedProcess,
    global: undefined,
    globalThis: undefined,
    require: customRequire,
    module,
    exports: module.exports,
    __filename: entryURL,
    __dirname: entryURL.substring(0, entryURL.lastIndexOf('/')),
    catDartServerPort: () => Number(process.env.JSTV_HOST_APP_PORT || PORT),
    catServerFactory
  });
  context.global = context;
  context.globalThis = context;
 
  createCachedVMScript(code, entryURL, entryScriptCacheFile).runInContext(context, {
    timeout: BUNDLE_SYNC_EXECUTION_TIMEOUT_MS
  });
  if (companionConfig) {
    loadCompanionConfig(context, companionConfig);
  }

  const outerExports = module.exports?.default || module.exports;
  const websiteExports = outerExports?.start
    ? undefined
    : exposeWebsiteBundle(context, entryURL, entryScriptCacheFile);
  capturedBundleFastify = context.__jstvCapturedFastify || capturedBundleFastify;
  const innerExports = websiteExports?.default || websiteExports;
  const exported = outerExports?.start ? outerExports : innerExports;
  if (!exported?.start) {
    throw new Error(`JSTV bundle did not export start(): ${entryURL}`);
  }

  const startConfig = context.__jstv_config || {
    ali: {},
    quark: {},
    uc: {},
    danmu: {},
    sites: { list: [] },
    pans: { list: [] }
  };
  startConfig.fn = fn;
  startConfig.ext = runtimeInfo.extValue || '';
  startConfig.config = runtimeInfo.rawExt || {};
  startConfig.catServerFactory = catServerFactory;
  mergePlainObject(startConfig.config, hostProfileState.data);
  mergePlainObject(startConfig, hostProfileState.data);
  // ── 超时保护 ─────────────────────────────────────────────────────────────
  // 对 start() 设置 30 秒超时，超时则报错，防止永久卡死。
  let startTimeoutId;
  try {
    context.__annaRuntimeExports = exported;
    context.__annaRuntimeStartConfig = startConfig;
    const startResult = new vm.Script(
      '__annaRuntimeExports.start(__annaRuntimeStartConfig)',
      { filename: `${entryURL}#start` }
    ).runInContext(context, {
      timeout: BUNDLE_SYNC_EXECUTION_TIMEOUT_MS
    });
    await Promise.race([
      Promise.resolve(startResult),
      new Promise((_, reject) => {
        startTimeoutId = setTimeout(() => {
          reject(new Error(
            `[JSTVRuntime] bundle start() timed out after ${BUNDLE_START_TIMEOUT_MS}ms` +
            ` for ${runtimeInfo.spiderKey}. Possible network hang during init.`
          ));
        }, BUNDLE_START_TIMEOUT_MS);
      })
    ]);
    capturedBundleFastify = context.__jstvCapturedFastify || capturedBundleFastify;
  } finally {
    clearTimeout(startTimeoutId);
    delete context.__annaRuntimeExports;
    delete context.__annaRuntimeStartConfig;
  }
  // ──────────────────────────────────────────────────────────────────────────

  const waitForCustomServerReady = async () => {
    if (runtimeServerBaseURL || customServerReady.length === 0) {
      return;
    }
    await Promise.race([
      Promise.all(customServerReady),
      sleep(CUSTOM_SERVER_READY_TIMEOUT_MS)
    ]);
  };

  const requestApp = capturedBundleFastify || fn;
  if (capturedBundleFastify) {
    try {
      await capturedBundleFastify.ready();
      console.log('[JSTVRuntime] Using captured bundle Fastify routes.');
    } catch (error) {
      console.warn('[JSTVRuntime] Captured bundle Fastify readiness failed:', error?.message || error);
    }
  } else {
    // Only wait for the port-based path when the bundle did not expose its
    // Fastify instance. Captured bundles can accept inject() immediately.
    await waitForCustomServerReady();
    if (!runtimeServerBaseURL && createdServers.length > 0) {
      console.log('[JSTVRuntime] Starting initialized bundle server fallback.');
      for (const server of createdServers) {
        if (!server.listening) {
          server.listen(0, HOST);
        }
      }
      await waitForCustomServerReady();
    }
  }

  console.log(`[JSTVRuntime] Registered routes for ${runtimeInfo.spiderKey}:`);
  console.log(requestApp.printRoutes());

  keys.add(runtimeInfo.spiderKey);
  if (READY_DELAY_MS > 0) {
    await sleep(READY_DELAY_MS);
  }

  const destroy = async () => {
    isDestroyed = true;
    const stats = {
      timers: activeTimeouts.size,
      intervals: activeIntervals.size,
      immediates: activeImmediates.size,
      servers: createdServers.length,
      workers: activeWorkers.size
    };
    console.log(`[JSTVRuntime] Destroying runtime for ${entryURL}`);

    // 1. Terminate all worker threads immediately to free CPU
    for (const w of activeWorkers) {
      try {
        w.terminate();
      } catch (err) {
        console.error(`[JSTVRuntime] Error terminating worker on destroy:`, err);
      }
    }
    activeWorkers.clear();

    // 2. Clear all timers and intervals immediately
    for (const id of activeTimeouts) {
      clearTimeout(id);
    }
    for (const id of activeIntervals) {
      clearInterval(id);
    }
    for (const id of activeImmediates) {
      clearTimeout(id);
    }
    activeTimeouts.clear();
    activeIntervals.clear();
    activeImmediates.clear();

    // 5. Clean up any process listeners added by this runtime
    for (const item of runtimeProcessListeners) {
      try {
        process.removeListener(item.event, item.listener);
      } catch (err) {
        console.error(`[JSTVRuntime] Error removing process listener:`, err);
      }
    }
    runtimeProcessListeners.length = 0;

    // 3. Close captured custom HTTP servers
    for (const server of createdServers) {
      try {
        if (typeof server.closeWithSockets === 'function') {
          server.closeWithSockets();
        } else {
          server.close();
        }
      } catch (err) {
        console.error(`[JSTVRuntime] Error closing captured server:`, err);
      }
    }

    // Helper to run a promise with a timeout limit
    const withTimeout = (promise, ms, name) => {
      let timeoutId;
      const timeoutPromise = new Promise((_, reject) => {
        timeoutId = setTimeout(() => {
          reject(new Error(`${name} timed out after ${ms}ms`));
        }, ms);
      });
      return Promise.race([
        promise.then(res => {
          clearTimeout(timeoutId);
          return res;
        }),
        timeoutPromise
      ]);
    };

    // 4. Safely stop the bundle and Fastify instance in the background or with a timeout
    try {
      if (exported && typeof exported.stop === 'function') {
        await withTimeout(Promise.resolve(exported.stop()), 1000, 'exported.stop')
          .catch(err => console.warn(`[JSTVRuntime] Warning during exported.stop:`, err.message));
      }
    } catch (err) {
      console.error(`[JSTVRuntime] Error calling stop() on bundle:`, err);
    }

    try {
      await withTimeout(fn.close(), 1000, 'fn.close')
        .catch(err => console.warn(`[JSTVRuntime] Warning during fn.close:`, err.message));
    } catch (err) {
      console.error(`[JSTVRuntime] Error closing Fastify instance:`, err);
    }

    return stats;
  };

  const terminateWorkers = () => {
    if (activeWorkers.size > 0) {
      console.log(`[JSTVRuntime] Terminating ${activeWorkers.size} active workers after request completion.`);
      for (const w of activeWorkers) {
        try { w.terminate(); } catch (err) { console.error(err); }
      }
      activeWorkers.clear();
    }
  };

  const runtime = {
    fn: requestApp,
    module,
    keys,
    get serverBaseURL() { return runtimeServerBaseURL; },
    registeredPaths,
    waitForCustomServerReady,
    terminateWorkers,
    destroy
  };

  // A bundle can retain its own intervals, listeners and workers.  Keeping a
  // large cache makes an otherwise idle app continue to consume CPU, so retain
  // only the current source plus one recent source for quick back-navigation.
  const MAX_CACHED_RUNTIMES = 2;
  runtimes.set(cacheKey, runtime);

  if (runtimes.size > MAX_CACHED_RUNTIMES) {
    // 驱逐最旧的（Map 保证插入顺序，第一个 key 是最旧的）
    const oldestKey = runtimes.keys().next().value;
    if (oldestKey && oldestKey !== cacheKey) {
      const evicted = runtimes.get(oldestKey);
      runtimes.delete(oldestKey);
      console.log(`[JSTVRuntime] LRU evicting oldest runtime (cache size exceeded ${MAX_CACHED_RUNTIMES}): ${oldestKey.substring(0, 60)}`);
      evicted?.destroy().catch(err => console.error('[JSTVRuntime] Error destroying evicted runtime:', err));
    }
  }

  pendingRuntimes.delete(cacheKey);
  resolveInit(runtime);
  return runtime;

  } catch (initErr) {
    cleanupFailedInitialization?.();
    pendingRuntimes.delete(cacheKey);
    rejectInit(initErr);
    throw initErr;
  }
}

async function forwardToRuntimeServer(baseURL, path, init, timeoutMs = SPIDER_REQUEST_TIMEOUT_MS + 5000) {
  const controller = new AbortController();
  const id = setTimeout(() => {
    try { controller.abort(); } catch {}
  }, timeoutMs);
  try {
    const response = await nodeFetch(new URL(path, baseURL), {
      ...init,
      signal: controller.signal
    });
    const payload = await response.text();
    return {
      statusCode: response.status,
      headers: Object.fromEntries(response.headers.entries()),
      payload
    };
  } finally {
    clearTimeout(id);
  }
}

async function fetchBinaryResponse(url, init = {}, timeoutMs = SPIDER_REQUEST_TIMEOUT_MS + 5000) {
  const controller = new AbortController();
  const id = setTimeout(() => {
    try { controller.abort(); } catch {}
  }, timeoutMs);
  try {
    const response = await nodeFetch(url, {
      ...init,
      signal: controller.signal
    });
    const rawPayload = Buffer.from(await response.arrayBuffer());
    return {
      statusCode: response.status,
      headers: Object.fromEntries(response.headers.entries()),
      rawPayload
    };
  } finally {
    clearTimeout(id);
  }
}

async function resolveEntryURLAndVersion(rawEntryURL) {
  let entryURL = String(rawEntryURL || '').trim();
  let md5Version = '';
  let md5URL = '';

  if (entryURL.includes('index.js.md5')) {
    md5URL = entryURL;
    entryURL = entryURL.replace(/index\.js\.md5(?:$|\?)/, 'index.js');
  } else if (entryURL.includes('index.js')) {
    md5URL = entryURL.replace(/index\.js(?:$|\?)/, 'index.js.md5');
  }

  if (!md5URL) {
    return { entryURL, md5Version };
  }

  try {
    const md5Text = await fetchText(md5URL, 3000);
    const match = String(md5Text || '').match(/[a-fA-F0-9]{32}/);
    if (match) {
      md5Version = match[0].toLowerCase();
      writeLastResolvedMD5Version(entryURL, md5Version);
      console.log(`[JSTVRuntime] Resolved md5 entry version: ${md5Version} for ${entryURL}`);
    } else {
      console.warn(`[JSTVRuntime] MD5 entry did not contain a valid 32-char hash: ${md5URL}`);
      md5Version = readLastResolvedMD5Version(entryURL);
    }
  } catch (error) {
    console.warn(`[JSTVRuntime] Failed to resolve md5 entry version for ${md5URL}: ${error?.message || error}`);
    md5Version = readLastResolvedMD5Version(entryURL);
  }
  return { entryURL, md5Version };
}

function md5VersionCacheFile(entryURL) {
  const cacheDir = path.join(process.cwd(), 'jstv_scripts_cache');
  try {
    fs.mkdirSync(cacheDir, { recursive: true });
  } catch {}
  const key = createHash('md5').update(String(entryURL || '')).digest('hex');
  return path.join(cacheDir, `${key}.md5-version`);
}

function writeLastResolvedMD5Version(entryURL, md5Version) {
  if (!/^[a-f0-9]{32}$/i.test(String(md5Version || ''))) {
    return;
  }
  try {
    fs.writeFileSync(md5VersionCacheFile(entryURL), String(md5Version).toLowerCase(), 'utf-8');
  } catch (error) {
    console.warn(`[JSTVRuntime] Failed to persist md5 version cache: ${error?.message || error}`);
  }
}

function readLastResolvedMD5Version(entryURL) {
  try {
    const cached = fs.readFileSync(md5VersionCacheFile(entryURL), 'utf-8').trim().toLowerCase();
    if (/^[a-f0-9]{32}$/.test(cached)) {
      console.log(`[JSTVRuntime] Reusing cached md5 entry version: ${cached} for ${entryURL}`);
      return cached;
    }
  } catch {}
  return '';
}

async function fetchCompanionConfig(entryURL, entryVersion = '') {
  const cacheIdentity = entryVersion ? `${entryURL}|md5:${entryVersion}` : entryURL;
  const urlHash = createHash('md5').update(cacheIdentity).digest('hex');
  const cacheDir = path.join(process.cwd(), 'jstv_scripts_cache');
  const cacheFile = path.join(cacheDir, `${urlHash}.config.js`);

  // Ensure cache directory exists
  if (!fs.existsSync(cacheDir)) {
    try {
      fs.mkdirSync(cacheDir, { recursive: true });
    } catch (e) {}
  }

  const hasDiskCache = fs.existsSync(cacheFile);
  if (hasDiskCache) {
    try {
      const code = fs.readFileSync(cacheFile, 'utf-8');
      console.log(`[JSTVRuntime] Using companion config cache immediately for ${entryURL}${entryVersion ? ` (md5 ${entryVersion})` : ''}.`);
      refreshCompanionConfigInBackground(entryURL, cacheFile, entryVersion);
      return code;
    } catch (e) {
      return '';
    }
  } else {
    // No disk cache: try to download with a reasonable timeout (3s per candidate)
    const candidates = companionConfigCandidates(entryURL);
    for (const url of candidates) {
      try {
        const code = await fetchText(url, 3000);
        try {
          fs.writeFileSync(cacheFile, code, 'utf-8');
        } catch (e) {}
        return code;
      } catch (err) {
        // Try next candidate
      }
    }
  }
  return '';
}

function writeCachedText(cacheFile, code, description) {
  try {
    if (typeof code !== 'string' || !code.trim()) {
      throw new Error('downloaded content is empty');
    }
    fs.writeFileSync(cacheFile, code, 'utf-8');
  } catch (error) {
    console.error(`[JSTVRuntime] Failed to persist ${description}:`, error.message);
  }
}

function cacheNeedsRefresh(cacheFile) {
  try {
    return Date.now() - fs.statSync(cacheFile).mtimeMs >= ENTRY_CACHE_REFRESH_INTERVAL_MS;
  } catch {
    return true;
  }
}

function refreshCachedEntryInBackground(entryURL, cacheFile, entryVersion = '') {
  if (entryVersion) {
    // A .md5 entry is content-addressed by the published hash. Refreshing the
    // same cache file in the background can accidentally overwrite the
    // version-pinned file if the remote index.js changes between requests.
    return;
  }
  if (!cacheNeedsRefresh(cacheFile)) return;
  void fetchText(entryURL, 15000)
    .then(code => {
      writeCachedText(cacheFile, code, 'refreshed entry script');
      console.log(`[JSTVRuntime] Refreshed cached entry script: ${entryURL}`);
    })
    .catch(error => console.warn(`[JSTVRuntime] Background entry refresh failed: ${error.message}`));
}

function refreshCompanionConfigInBackground(entryURL, cacheFile, entryVersion = '') {
  if (entryVersion) {
    return;
  }
  if (!cacheNeedsRefresh(cacheFile)) return;
  const candidates = companionConfigCandidates(entryURL);
  void (async () => {
    for (const url of candidates) {
      try {
        const code = await fetchText(url, 5000);
        writeCachedText(cacheFile, code, 'refreshed companion config');
        console.log(`[JSTVRuntime] Refreshed cached companion config: ${url}`);
        return;
      } catch {
        // Continue to the next configured mirror.
      }
    }
  })();
}

function companionConfigCandidates(entryURL) {
  let isTransformed = false;
  let normalized = entryURL;
  if (normalized.includes('index.js.md5')) {
    normalized = normalized.replace(/index\.js\.md5(?:$|\?)/, 'index.config.js');
    isTransformed = true;
  } else if (normalized.includes('index.js')) {
    normalized = normalized.replace(/index\.js(?:$|\?)/, 'index.config.js');
    isTransformed = true;
  }

  if (!isTransformed && (entryURL.endsWith('.js') || entryURL.includes('.js?'))) {
    console.log(`[JSTVRuntime] Skipping JSTV companion config fetch because URL is untransformed and ends with .js: ${entryURL}`);
    return [];
  }

  const urls = [normalized];

  if (normalized.includes('raw.githubusercontent.com')) {
    const parts = normalized.split('/');
    const githubIndex = parts.indexOf('raw.githubusercontent.com');
    if (githubIndex >= 0 && parts.length > githubIndex + 4) {
      const owner = parts[githubIndex + 1];
      const repo = parts[githubIndex + 2];
      const branch = parts[githubIndex + 4] === 'heads' ? parts[githubIndex + 5] : parts[githubIndex + 3];
      const pathStart = parts[githubIndex + 4] === 'heads' ? githubIndex + 6 : githubIndex + 4;
      const filePath = parts.slice(pathStart).join('/');
      if (owner && repo && branch && filePath) {
        urls.push(`https://cdn.jsdelivr.net/gh/${owner}/${repo}@${branch}/${filePath}`);
      }
    }
    urls.push(normalized.replace('raw.githubusercontent.com', 'raw.kkgithub.com'));
  }

  return [...new Set(urls)];
}

function createCachedVMScript(code, filename, cacheBasePath) {
  const sourceHash = createHash('sha256').update(code).digest('hex');
  const bytecodePath = `${cacheBasePath}.${sourceHash}.v8`;
  let cachedData;
  try {
    cachedData = fs.readFileSync(bytecodePath);
  } catch {
    cachedData = undefined;
  }

  const script = new vm.Script(code, {
    filename,
    ...(cachedData ? { cachedData } : {})
  });

  if (cachedData && script.cachedDataRejected) {
    console.warn(`[JSTVRuntime] Rejected stale V8 bytecode cache: ${filename}`);
  }
  if (!cachedData || script.cachedDataRejected) {
    try {
      const compiledData = script.createCachedData();
      if (compiledData?.length) {
        fs.writeFileSync(bytecodePath, compiledData);
        console.log(`[JSTVRuntime] Persisted V8 bytecode cache: ${filename}`);
      }
    } catch (error) {
      console.warn(`[JSTVRuntime] Unable to persist V8 bytecode cache: ${error.message}`);
    }
  } else {
    console.log(`[JSTVRuntime] Reused V8 bytecode cache: ${filename}`);
  }
  return script;
}

function exposeWebsiteBundle(context, filename, cacheBasePath) {
  let bundledCode = typeof context.websiteBundle === 'function'
    ? context.websiteBundle()
    : context.websiteBundle;
  if (typeof bundledCode !== 'string' || bundledCode.length === 0) {
    return;
  }

  const bundleFastifyCaptureMarker = '}),globalThis.messageToDart=Wr.messageToDart=';
  if (bundledCode.includes(bundleFastifyCaptureMarker)) {
    bundledCode = bundledCode.replace(
      bundleFastifyCaptureMarker,
      '}),globalThis.__jstvCapturedFastify=Wr,globalThis.messageToDart=Wr.messageToDart='
    );
  }

  const module = { exports: {} };
  const previousModule = context.module;
  const previousExports = context.exports;
  context.module = module;
  context.exports = module.exports;
  createCachedVMScript(
    bundledCode,
    `${filename}#websiteBundle`,
    `${cacheBasePath}.websiteBundle`
  ).runInContext(context, { timeout: BUNDLE_SYNC_EXECUTION_TIMEOUT_MS });
  context.module = previousModule;
  context.exports = previousExports;
  return module.exports?.default || module.exports;
}

function loadCompanionConfig(context, code) {
  const module = { exports: {} };
  const previousModule = context.module;
  const previousExports = context.exports;
  context.module = module;
  context.exports = module.exports;
  new vm.Script(code, { filename: 'index.config.js' }).runInContext(context);
  context.__jstv_config = module.exports?.default || module.exports || {};
  context.module = previousModule;
  context.exports = previousExports;
}

function updateHostProfile(profile) {
  if (!profile || typeof profile !== 'object' || Array.isArray(profile)) {
    return;
  }
  mergePlainObject(hostProfileState.data, profile);
  enrichCloudDriveProfile(hostProfileState.data);
}

function enrichCloudDriveProfile(profile) {
  aliasProfileSection(profile, 'y115', ['115', 'pan115', 'drive115']);
  aliasProfileSection(profile, 'quark', ['panquark']);
  aliasProfileSection(profile, 'uc', ['ucpan']);
  aliasProfileSection(profile, 'baidu', ['panbaidu']);
  aliasProfileSection(profile, 'ali', ['aliyun', 'alipan']);
  aliasProfileSection(profile, 'tyi', ['tianyi']);
  aliasProfileSection(profile, 'pan123', ['123', 'pan123pan']);

  for (const section of Object.values(profile || {})) {
    seedHashedSecrets(section);
  }
}

function aliasProfileSection(profile, canonicalKey, aliases) {
  const canonical = profile?.[canonicalKey];
  if (!canonical || typeof canonical !== 'object' || Array.isArray(canonical)) {
    return;
  }
  for (const alias of aliases) {
    if (!profile[alias] || typeof profile[alias] !== 'object' || Array.isArray(profile[alias])) {
      profile[alias] = {};
    }
    mergePlainObject(profile[alias], canonical);
  }
}

function seedHashedSecrets(section) {
  if (!section || typeof section !== 'object' || Array.isArray(section)) {
    return;
  }
  const secretKeys = [
    'cookie',
    'token',
    'token280',
    'accessToken',
    'access_token',
    'refreshToken',
    'refresh_token',
    'refreshtoken',
    'ut'
  ];
  for (const key of secretKeys) {
    const value = typeof section[key] === 'string' ? section[key].trim() : '';
    if (!value) {
      continue;
    }
    const hash = createHash('md5').update(value).digest('hex');
    if (!section[hash]) {
      section[hash] = value;
    }
  }
}

function installHTTPDiagnostics() {
  patchTransportForDiagnostics(http, 'http:');
  patchTransportForDiagnostics(https, 'https:');
}

function patchTransportForDiagnostics(transport, protocol) {
  const originalRequest = transport.request;
  if (originalRequest.__annaJSTVDiagnosticsPatched) {
    return;
  }

  const patchedRequest = function patchedRequest(...args) {
    const startedAt = Date.now();
    const target = describeRequestTarget(args, protocol);
    const shouldInspect = shouldInspectRuntimeRequest(target.url);
    if (shouldInspect) {
      console.log(`[JSTVRuntime][HTTP] ${target.method} ${target.redactedURL} cookie=${target.cookieSummary}`);
    }

    const callbackIndex = args.findIndex(arg => typeof arg === 'function');
    const originalCallback = callbackIndex >= 0 ? args[callbackIndex] : undefined;
    if (shouldInspect && originalCallback) {
      args[callbackIndex] = response => {
        captureDiagnosticResponse(target, response, startedAt);
        originalCallback(response);
      };
    }

    const request = originalRequest.apply(this, args);
    if (!originalCallback) {
      request.once('response', response => captureDiagnosticResponse(target, response, startedAt));
    }
    request.once('error', error => {
      if (shouldInspect || isRuntimeNetworkDiagnosticError(error)) {
        console.log(`[JSTVRuntime][HTTP] error after ${Date.now() - startedAt}ms ${target.method} ${target.redactedURL}: ${error?.message || error}`);
      }
    });
    if (typeof request.setTimeout === 'function' && !request.setTimeout.__annaJSTVDiagnosticsPatched) {
      const originalSetTimeout = request.setTimeout.bind(request);
      request.setTimeout = function patchedSetTimeout(timeout, callback) {
        const wrappedCallback = typeof callback === 'function'
          ? function diagnosticTimeoutCallback(...callbackArgs) {
              console.log(`[JSTVRuntime][HTTP] timeout after ${Date.now() - startedAt}ms ${target.method} ${target.redactedURL}`);
              return callback.apply(this, callbackArgs);
            }
          : callback;
        return originalSetTimeout(timeout, wrappedCallback);
      };
      request.setTimeout.__annaJSTVDiagnosticsPatched = true;
    }
    return request;
  };
  patchedRequest.__annaJSTVDiagnosticsPatched = true;
  transport.request = patchedRequest;
}

function describeRequestTarget(args, fallbackProtocol) {
  let url = '';
  let method = 'GET';
  let headers = {};

  for (const arg of args) {
    if (!arg || typeof arg === 'function') {
      continue;
    }
    if (typeof arg === 'string') {
      url = arg;
      continue;
    }
    if (arg instanceof URL) {
      url = arg.toString();
      continue;
    }
    if (typeof arg === 'object') {
      headers = { ...headers, ...(arg.headers || {}) };
      if (arg.method) {
        method = String(arg.method).toUpperCase();
      }
      if (!url && (arg.hostname || arg.host || arg.path)) {
        const host = arg.hostname || arg.host || 'localhost';
        const port = arg.port ? `:${arg.port}` : '';
        const path = arg.path || '/';
        url = `${fallbackProtocol}//${host}${port}${path}`;
      }
    }
  }

  return {
    url,
    method,
    redactedURL: redactRuntimeURL(url),
    cookieSummary: summarizeCookieHeader(headers)
  };
}

function captureDiagnosticResponse(target, response, startedAt = Date.now()) {
  const chunks = [];
  let capturedBytes = 0;
  response.on('data', chunk => {
    if (capturedBytes >= HTTP_DIAGNOSTIC_BODY_LIMIT) {
      return;
    }
    const buffer = Buffer.from(chunk);
    const remaining = HTTP_DIAGNOSTIC_BODY_LIMIT - capturedBytes;
    const sample = buffer.length > remaining ? buffer.subarray(0, remaining) : buffer;
    chunks.push(sample);
    capturedBytes += sample.length;
  });
  response.on('end', () => {
    const elapsed = Date.now() - startedAt;
    const statusCode = response.statusCode || 0;
    if (!shouldInspectRuntimeRequest(target.url) && elapsed < HTTP_DIAGNOSTIC_SLOW_MS && statusCode < 500) {
      return;
    }
    const body = Buffer.concat(chunks).toString('utf8');
    console.log(`[JSTVRuntime][HTTP] ${statusCode} after ${elapsed}ms ${target.method} ${target.redactedURL} ${summarizeResponseBody(body)}`);
  });
}

function shouldInspectRuntimeRequest(url) {
  return /(?:^|\/\/|\.)(115\.com|anxia\.com|115cdn\.com)\b/i.test(url || '');
}

function isRuntimeNetworkDiagnosticError(error) {
  const message = String(error?.message || error || '');
  return /timeout|timed out|ECONNRESET|socket hang up|fetch failed|ENOTFOUND|EAI_AGAIN|ECONNREFUSED|ETIMEDOUT|aborted|reset/i.test(message);
}

function summarizeCookieHeader(headers) {
  const cookie = headerValue(headers, 'cookie');
  if (!cookie) {
    return 'none';
  }
  const names = String(cookie)
    .split(';')
    .map(part => part.trim().split('=')[0])
    .filter(Boolean)
    .slice(0, 16);
  return `yes len=${String(cookie).length} names=${names.join('|')}`;
}

function headerValue(headers, name) {
  const lowerName = name.toLowerCase();
  const key = Object.keys(headers || {}).find(item => item.toLowerCase() === lowerName);
  return key ? headers[key] : '';
}

function redactRuntimeURL(url) {
  if (!url) {
    return '';
  }
  try {
    const parsed = new URL(url);
    for (const key of ['cookie', 'token', 'access_token', 'refresh_token', 'password', 'passwd', 'pwd']) {
      if (parsed.searchParams.has(key)) {
        parsed.searchParams.set(key, '<redacted>');
      }
    }
    return parsed.toString();
  } catch {
    return String(url).replace(/([?&](?:cookie|token|access_token|refresh_token|password|passwd|pwd)=)[^&]+/gi, '$1<redacted>');
  }
}

function summarizeResponseBody(body) {
  if (!body) {
    return 'body=(empty)';
  }
  try {
    const json = JSON.parse(body);
    if (Array.isArray(json)) {
      return `json=array len=${json.length}`;
    }
    if (json && typeof json === 'object') {
      const keys = Object.keys(json).slice(0, 12).join(',');
      const code = json.code ?? json.errno ?? json.state ?? json.status ?? json.statusCode ?? '';
      const message = json.message ?? json.msg ?? json.error ?? '';
      const data = json.data;
      const dataShape = Array.isArray(data)
        ? `data=array len=${data.length}`
        : data && typeof data === 'object'
          ? `data=object keys=${Object.keys(data).slice(0, 8).join(',')}`
          : `data=${typeof data}`;
      return `json=object keys=${keys} code=${code} message=${String(message).slice(0, 80)} ${dataShape}`;
    }
  } catch {
    // Fall through to text summary.
  }
  return `text="${body.replace(/\s+/g, ' ').slice(0, 160)}"`;
}

function mergePlainObject(target, source) {
  if (!target || !source || typeof source !== 'object' || Array.isArray(source)) {
    return target;
  }

  for (const [key, value] of Object.entries(source)) {
    if (value == null) {
      continue;
    }
    if (Array.isArray(value)) {
      target[key] = cloneJSON(value);
    } else if (typeof value === 'object') {
      if (!target[key] || typeof target[key] !== 'object' || Array.isArray(target[key])) {
        target[key] = {};
      }
      mergePlainObject(target[key], value);
    } else {
      target[key] = value;
    }
  }
  return target;
}

function cloneJSON(value) {
  return JSON.parse(JSON.stringify(value ?? {}));
}

async function fetchText(url, timeoutMs = 15000) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), timeoutMs); // 允许自定义超时
  try {
    const response = await nodeFetch(url, {
      signal: controller.signal,
      headers: {
        'user-agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 15_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/15.1 Mobile/15E148 Safari/604.1',
        accept: 'application/javascript,text/javascript,*/*'
      }
    });
    clearTimeout(timeoutId);
    if (!response.ok) {
      throw new Error(`Fetch failed ${response.status} for ${url}`);
    }
    return response.text();
  } catch (err) {
    clearTimeout(timeoutId);
    throw err;
  }
}

class RuntimeHeaders {
  constructor(init = {}) {
    this.map = new Map();
    if (init instanceof RuntimeHeaders) {
      for (const [key, value] of init.entries()) this.set(key, value);
    } else if (Array.isArray(init)) {
      for (const [key, value] of init) this.set(key, value);
    } else if (init && typeof init === 'object') {
      for (const [key, value] of Object.entries(init)) this.set(key, value);
    }
  }

  append(name, value) {
    const key = this.normalizeName(name);
    const existing = this.map.get(key);
    this.map.set(key, existing ? `${existing}, ${value}` : String(value));
  }

  delete(name) {
    this.map.delete(this.normalizeName(name));
  }

  entries() {
    return this.map.entries();
  }

  get(name) {
    return this.map.get(this.normalizeName(name)) ?? null;
  }

  has(name) {
    return this.map.has(this.normalizeName(name));
  }

  set(name, value) {
    this.map.set(this.normalizeName(name), String(value));
  }

  forEach(callback, thisArg) {
    for (const [key, value] of this.map) {
      callback.call(thisArg, value, key, this);
    }
  }

  [Symbol.iterator]() {
    return this.entries();
  }

  normalizeName(name) {
    return String(name).toLowerCase();
  }
}

class RuntimeRequest {
  constructor(input, init = {}) {
    if (input instanceof RuntimeRequest) {
      this.url = input.url;
      this.method = init.method || input.method;
      this.headers = new RuntimeHeaders(init.headers || input.headers);
      this.body = init.body ?? input.body;
    } else {
      this.url = String(input);
      this.method = init.method || 'GET';
      this.headers = new RuntimeHeaders(init.headers);
      this.body = init.body;
    }
  }
}

class RuntimeResponse {
  constructor(body = null, init = {}) {
    this.status = init.status || 200;
    this.statusText = init.statusText || '';
    this.headers = new RuntimeHeaders(init.headers);
    this.url = init.url || '';
    this._body = body == null ? Buffer.alloc(0) : Buffer.isBuffer(body) ? body : Buffer.from(String(body));
    this.ok = this.status >= 200 && this.status < 300;
  }

  async arrayBuffer() {
    const buffer = this._body;
    return buffer.buffer.slice(buffer.byteOffset, buffer.byteOffset + buffer.byteLength);
  }

  async json() {
    return JSON.parse(await this.text());
  }

  async text() {
    return this._body.toString('utf8');
  }
}

class RuntimeFormData {
  constructor() {
    this.fields = [];
  }

  append(name, value, filename) {
    this.fields.push([String(name), value, filename]);
  }

  entries() {
    return this.fields.map(([name, value]) => [name, value])[Symbol.iterator]();
  }

  forEach(callback, thisArg) {
    for (const [name, value] of this.fields) {
      callback.call(thisArg, value, name, this);
    }
  }

  get(name) {
    const item = this.fields.find(([key]) => key === name);
    return item ? item[1] : null;
  }

  getAll(name) {
    return this.fields.filter(([key]) => key === name).map(([, value]) => value);
  }

  has(name) {
    return this.fields.some(([key]) => key === name);
  }

  set(name, value, filename) {
    this.delete(name);
    this.append(name, value, filename);
  }

  delete(name) {
    this.fields = this.fields.filter(([key]) => key !== name);
  }

  [Symbol.iterator]() {
    return this.entries();
  }
}

const RuntimeWebAssembly = globalThis.WebAssembly || {
  compile() {
    return Promise.resolve({ __annaDummyWasmModule: true });
  },
  instantiate() {
    const exports = new Proxy({
      memory: { buffer: new ArrayBuffer(1024 * 1024) },
      malloc: () => 0,
      free: () => {},
      llhttp_alloc: () => 1,
      llhttp_free: () => {},
      llhttp_execute: () => 0,
      llhttp_get_error_pos: () => 0,
      llhttp_get_error_reason: () => 0,
      llhttp_resume: () => 0
    }, {
      get(target, property) {
        if (property in target) {
          return target[property];
        }
        return () => 0;
      }
    });
    return Promise.resolve({ exports });
  },
  validate() {
    return false;
  },
  Module: class RuntimeWebAssemblyModule {},
  Instance: class RuntimeWebAssemblyInstance {}
};

async function nodeFetch(input, init = {}) {
  const request = input instanceof RuntimeRequest ? input : new RuntimeRequest(input, init);
  const target = new URL(request.url);
  const startedAt = Date.now();
  const redirectTarget = DOMAIN_REDIRECTS[target.hostname];
  if (redirectTarget) {
    console.log(`[JSTVRuntime] Redirecting fetch from ${target.hostname} to ${redirectTarget}`);
    target.hostname = redirectTarget;
  }
  const transport = target.protocol === 'https:' ? https : http;
  const body = normalizeRequestBody(request.body);
  const headers = Object.fromEntries(request.headers.entries());
  if (redirectTarget) {
    for (const key of Object.keys(headers)) {
      if (key.toLowerCase() === 'host') {
        headers[key] = redirectTarget;
      }
    }
  }
  if (request.body instanceof RuntimeFormData && headers['content-type'] == null) {
    headers['content-type'] = 'application/x-www-form-urlencoded;charset=UTF-8';
  }
  if (body && headers['content-length'] == null) {
    headers['content-length'] = String(body.length);
  }

  return new Promise((resolve, reject) => {
    if (init.signal?.aborted) {
      reject(init.signal.reason || new Error('Request aborted'));
      return;
    }
    const req = transport.request(target, {
      method: request.method,
      headers
    }, res => {
      const chunks = [];
      res.on('data', chunk => chunks.push(Buffer.from(chunk)));
      res.on('end', () => {
        const bodyBuffer = Buffer.concat(chunks);
        const bodyStr = bodyBuffer.toString('utf8');
        if (bodyStr.includes('acw_sc__v2') && bodyStr.includes('arg1=')) {
          console.error(`[JSTVRuntime] Alibaba Cloud WAF challenge (acw_sc__v2) detected for request to ${target.toString()}`);
          let provider = '网盘';
          if (target.hostname.includes('quark')) {
            provider = '夸克网盘';
          } else if (target.hostname.includes('uc')) {
            provider = 'UC网盘';
          }
          finish(reject)(new Error(`[${provider}] 阿里云安全验证已触发或登录已失效，请重新登录网盘 (acw_sc__v2 challenge)`));
          return;
        }
        finish(resolve)(new RuntimeResponse(bodyBuffer, {
          status: res.statusCode || 0,
          statusText: res.statusMessage || '',
          headers: res.headers,
          url: target.toString()
        }));
      });
    });
    const abortRequest = () => {
      req.destroy(init.signal?.reason || new Error(`Request aborted for ${target.toString()}`));
    };
    const finish = callback => value => {
      init.signal?.removeEventListener('abort', abortRequest);
      callback(value);
    };
    init.signal?.addEventListener('abort', abortRequest, { once: true });
    req.on('error', error => {
      if (isRuntimeNetworkDiagnosticError(error)) {
        console.log(`[JSTVRuntime][fetch] error after ${Date.now() - startedAt}ms ${request.method} ${redactRuntimeURL(target.toString())}: ${error?.message || error}`);
      }
      finish(reject)(error);
    });
    req.setTimeout(30000, () => {
      console.log(`[JSTVRuntime][fetch] timeout after ${Date.now() - startedAt}ms ${request.method} ${redactRuntimeURL(target.toString())}`);
      req.destroy(new Error(`Request timeout for ${target.toString()}`));
    });
    if (body) req.write(body);
    req.end();
  });
}

function normalizeRequestBody(body) {
  if (body == null) return null;
  if (Buffer.isBuffer(body)) return body;
  if (body instanceof ArrayBuffer) return Buffer.from(body);
  if (ArrayBuffer.isView(body)) return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
  if (typeof body === 'string') return Buffer.from(body);
  if (body instanceof RuntimeFormData) {
    return Buffer.from([...body.entries()]
      .map(([key, value]) => `${encodeURIComponent(key)}=${encodeURIComponent(String(value))}`)
      .join('&'));
  }
  if (typeof URLSearchParams !== 'undefined' && body instanceof URLSearchParams) {
    return Buffer.from(body.toString());
  }
  return Buffer.from(String(body));
}

function installRuntimeFetchGlobals() {
  try {
    Object.defineProperty(globalThis, 'fetch', {
      configurable: true,
      writable: true,
      value: nodeFetch
    });
    Object.defineProperty(globalThis, 'Headers', {
      configurable: true,
      writable: true,
      value: RuntimeHeaders
    });
    Object.defineProperty(globalThis, 'Request', {
      configurable: true,
      writable: true,
      value: RuntimeRequest
    });
    Object.defineProperty(globalThis, 'Response', {
      configurable: true,
      writable: true,
      value: RuntimeResponse
    });
    Object.defineProperty(globalThis, 'FormData', {
      configurable: true,
      writable: true,
      value: RuntimeFormData
    });
    Object.defineProperty(globalThis, 'WebAssembly', {
      configurable: true,
      writable: true,
      value: RuntimeWebAssembly
    });
  } catch (error) {
    console.warn('[JSTVRuntime] Failed to install runtime fetch globals:', error?.message || error);
  }
}

installRuntimeFetchGlobals();
installHTTPDiagnostics();

function parsePayload(payload) {
  if (payload == null || payload === '') {
    return {};
  }
  if (typeof payload !== 'string') {
    return payload;
  }
  try {
    return JSON.parse(payload);
  } catch {
    return payload;
  }
}

function rewriteRuntimeServerURLs(payload, internalBaseURL) {
  if (typeof payload !== 'string') {
    return payload;
  }
  const publicBaseURL = `http://${HOST}:${PORT}`;
  let rewritten = internalBaseURL
    ? payload.split(internalBaseURL).join(publicBaseURL)
    : payload;
  // Some CatVod bundles create proxy URLs with their own transient localhost
  // port instead of the captured custom-server base URL. Those URLs are only
  // valid inside the isolated runtime; the app must always call the stable
  // host runtime port so /spider/.../proxy can forward the request correctly.
  rewritten = rewritten.replace(/https?:\/\/(?:127\.0\.0\.1|localhost|0\.0\.0\.0):\d+(\/spider\/[^"'\\\s]+)/g, `${publicBaseURL}$1`);
  rewritten = rewritten.replace(/https?:\\\/\\\/(?:127\.0\.0\.1|localhost|0\.0\.0\.0):\d+(\\\/spider\\\/[^"'\\\s]+)/g, match => {
    const normalizedPath = match.replace(/^https?:\\\/\\\/(?:127\.0\.0\.1|localhost|0\.0\.0\.0):\d+/, '').replace(/\\\//g, '/');
    return `${publicBaseURL}${normalizedPath}`.replace(/\//g, '\\/');
  });
  return rewritten;
}

await app.listen({ host: HOST, port: PORT });
console.log(`JSTV runtime listening on http://${HOST}:${PORT}`);
