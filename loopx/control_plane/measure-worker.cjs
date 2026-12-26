const fs = require("node:fs");
const path = require("node:path");
const { parentPort } = require("node:worker_threads");

const LOCAL_ASSET_PATH = path.join(__dirname, "meter_assets", "cjs", "encoding", "o200k_base.js");
const PACKAGE_SPECIFIERS = [
  "gpt-tokenizer/encoding/o200k_base",
  "gpt-tokenizer/cjs/encoding/o200k_base.js",
];

// Deterministic o200k-like lexical chunker used when neither build-hydrated
// meter_assets nor node_modules/gpt-tokenizer is installed in a dev checkout.
const TOKEN_CHUNK_RE =
  / ?[A-Za-z]+|\d{1,3}|[\r\n]+|[ \t]+|[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]|[^\sA-Za-z0-9\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]/gu;

const ordinaryTokens = { allowedSpecial: new Set(), disallowedSpecial: new Set() };
let cachedPath;
let cachedEncode = null;

function resolveTokenizerPath() {
  const overrideDir = process.env.LOOPX_GPT_TOKENIZER_DIR;
  if (overrideDir) {
    for (const rel of [
      path.join("cjs", "encoding", "o200k_base.js"),
      path.join("encoding", "o200k_base.js"),
    ]) {
      const candidate = path.join(overrideDir, rel);
      if (fs.existsSync(candidate)) return candidate;
    }
  }
  if (fs.existsSync(LOCAL_ASSET_PATH)) {
    return LOCAL_ASSET_PATH;
  }
  const searchPaths = [__dirname, process.cwd()];
  for (const specifier of PACKAGE_SPECIFIERS) {
    try {
      return require.resolve(specifier, { paths: searchPaths });
    } catch {
      // Try next candidate before falling back to deterministic estimation.
    }
  }
  return null;
}

function estimateOrdinaryTokens(text) {
  if (!text) return 0;
  let tokens = 0;
  TOKEN_CHUNK_RE.lastIndex = 0;
  for (let match = TOKEN_CHUNK_RE.exec(text); match !== null; match = TOKEN_CHUNK_RE.exec(text)) {
    const chunk = match[0];
    const first = chunk.charCodeAt(0);
    if (first === 10 || first === 13) {
      let breaks = 0;
      for (let i = 0; i < chunk.length; i++) {
        if (chunk.charCodeAt(i) === 10) breaks++;
      }
      tokens += breaks || chunk.length;
    } else if (first === 32 || first === 9) {
      if (chunk.length > 1) {
        const second = chunk.charCodeAt(1);
        if ((second >= 65 && second <= 90) || (second >= 97 && second <= 122)) {
          const wordLen = chunk.length - 1;
          tokens += wordLen <= 7 ? 1 : Math.ceil(wordLen / 4);
          continue;
        }
      }
      tokens += Math.ceil(chunk.length / 4);
    } else if ((first >= 65 && first <= 90) || (first >= 97 && first <= 122)) {
      tokens += chunk.length <= 7 ? 1 : Math.ceil(chunk.length / 4);
    } else {
      tokens += 1;
    }
  }
  return tokens;
}

function loadEncoder() {
  const resolved = resolveTokenizerPath();
  if (resolved === cachedPath) return cachedEncode;
  cachedPath = resolved;
  cachedEncode = null;
  if (!resolved) return null;
  try {
    const mod = require(resolved);
    if (mod && typeof mod.encode === "function") {
      if (typeof mod.setMergeCacheSize === "function") {
        // Retain the vocabulary between requests without caching user-provided text.
        mod.setMergeCacheSize(0);
      }
      cachedEncode = mod.encode;
    }
  } catch {
    cachedEncode = null;
  }
  return cachedEncode;
}

function countOrdinaryTokens(text) {
  const encode = loadEncoder();
  if (encode) {
    try {
      return encode(text, ordinaryTokens).length;
    } catch {
      // Fall back deterministically if the loaded tokenizer fails at runtime.
    }
  }
  return estimateOrdinaryTokens(text);
}

if (parentPort) {
  loadEncoder();
  parentPort.on("message", (text) => {
    parentPort.postMessage({ count: countOrdinaryTokens(text) });
  });
}

module.exports = {
  countOrdinaryTokens,
  estimateOrdinaryTokens,
  resolveTokenizerPath,
};
