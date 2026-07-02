import { fileURLToPath } from 'node:url';
import fs from 'node:fs';
import path from 'node:path';

// Unconditional polyfill for setImmediate / clearImmediate on global scope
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

process.env.JSTV_RUNTIME_HOST = process.env.JSTV_RUNTIME_HOST || '127.0.0.1';
process.env.JSTV_RUNTIME_PORT = process.env.JSTV_RUNTIME_PORT || '19989';
process.env.JSTV_RUNTIME_READY_DELAY_MS = process.env.JSTV_RUNTIME_READY_DELAY_MS || '250';

const bundleDir = fileURLToPath(new URL('.', import.meta.url));
let writableDir = process.cwd();

// On iOS, the sandboxed cache path is passed as the argument after script path
if (process.argv[2] && fs.existsSync(process.argv[2])) {
  writableDir = process.argv[2];
}

console.log(`[JSTVRuntime] Bundle directory: ${bundleDir}`);
console.log(`[JSTVRuntime] Writable directory: ${writableDir}`);

if (writableDir !== process.cwd()) {
  try {
    process.chdir(writableDir);
    console.log(`[JSTVRuntime] Changed working directory to: ${process.cwd()}`);
  } catch (err) {
    console.error(`[JSTVRuntime] Failed to change working directory:`, err);
  }
}

// Write preload-polyfill.js to writable directory for Worker preloading
const polyfillCode = `// Throttle worker immediates so recursive polling cannot pin a CPU core.
const polyfillSetImmediate = (cb, ...args) => setTimeout(cb, 16, ...args);
const polyfillClearImmediate = (id) => clearTimeout(id);

globalThis.setImmediate = polyfillSetImmediate;
global.setImmediate = polyfillSetImmediate;
globalThis.clearImmediate = polyfillClearImmediate;
global.clearImmediate = polyfillClearImmediate;
`;

try {
  fs.writeFileSync(path.join(writableDir, 'preload-polyfill.js'), polyfillCode, 'utf8');
  console.log('[JSTVRuntime] Created preload-polyfill.js in writable directory.');
} catch (err) {
  console.error('[JSTVRuntime] Failed to write preload-polyfill.js:', err);
}

// Copy default databases if they don't exist in writableDir
const dbFiles = ['db_xn.json', 'db.json', 'cookie.json', 'default.db.json', 'shan.db.json'];
for (const file of dbFiles) {
  const src = path.join(bundleDir, file);
  const dest = path.join(writableDir, file);
  if (fs.existsSync(src) && !fs.existsSync(dest)) {
    try {
      fs.copyFileSync(src, dest);
      console.log(`[JSTVRuntime] Copied default database ${file} to writable directory.`);
    } catch (err) {
      console.error(`[JSTVRuntime] Failed to copy database ${file}:`, err);
    }
  }
}

// 🩹 自愈 writableDir 目录下损坏的 JSON 数据库文件，防止 node-json-db 抛出 "Can't Load Database"
try {
  for (const file of dbFiles) {
    const filePath = path.join(writableDir, file);
    if (fs.existsSync(filePath)) {
      try {
        const stats = fs.statSync(filePath);
        if (stats.isFile()) {
          const content = fs.readFileSync(filePath, 'utf-8');
          if (!content || content.trim() === '') {
            fs.writeFileSync(filePath, '{}', 'utf-8');
            console.log(`[JSTVRuntime-Healer] Reset empty JSON file: ${file}`);
            continue;
          }
          JSON.parse(content);
        }
      } catch (err) {
        console.error(`[JSTVRuntime-Healer] JSON file ${file} is corrupted: ${err.message}. Healing by resetting to '{}'...`);
        try {
          fs.writeFileSync(filePath, '{}', 'utf-8');
          console.log(`[JSTVRuntime-Healer] Successfully healed JSON file: ${file}`);
        } catch (writeErr) {
          console.error(`[JSTVRuntime-Healer] Failed to write healed JSON file ${file}:`, writeErr);
        }
      }
    }
  }
} catch (dirErr) {
  console.error('[JSTVRuntime-Healer] Failed to run JSON healing:', dirErr);
}

await import('./server.mjs');
