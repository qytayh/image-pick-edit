import { createServer } from "node:http";
import { stat } from "node:fs/promises";
import { createReadStream, existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const publicDir = path.join(__dirname, "public");
const envPath = path.join(__dirname, ".env");

loadEnvFile(envPath);

const PORT = Number(process.env.PORT || 5173);
const DEFAULT_BASE_URL = process.env.SUB2API_BASE_URL || "";
const DEFAULT_MODEL = process.env.IMAGE_MODEL || "gpt-image-2";
const DEFAULT_RESPONSES_MODEL = process.env.RESPONSES_MODEL || "gpt-5.5";
const DEFAULT_API_MODE = normalizeApiMode(process.env.API_MODE || "images");
const DEFAULT_CODEX_CLI = parseBoolean(process.env.CODEX_CLI_COMPAT || process.env.CODEX_CLI);
const UPSTREAM_IMAGE_FIELD = process.env.UPSTREAM_IMAGE_FIELD || "image[]";
const ALLOWED_PROXY_PATHS = new Set(["/v1/images/edits", "/v1/images/generations", "/v1/responses"]);
const MAX_BODY_BYTES = 55 * 1024 * 1024;
const MAX_BATCH_BODY_BYTES = Number(process.env.MAX_BATCH_BODY_MB || 512) * 1024 * 1024;
const RETOUCH_TIMEOUT_MS = Number(process.env.RETOUCH_TIMEOUT_MS || 180000);
const MAX_RETOUCH_CONCURRENCY = Math.max(1, Number(process.env.MAX_RETOUCH_CONCURRENCY || 3));
const MAX_RETOUCH_RETRY_ATTEMPTS = Math.max(1, Number(process.env.MAX_RETOUCH_RETRY_ATTEMPTS || 30));
const PROMPT_REWRITE_GUARD_PREFIX = "Use the following text as the complete prompt.\nDo not rewrite it:";
let activeRetouchRequests = 0;
const batchRetouchJobs = new Map();
let lastRetouchStatus = {
  state: "idle",
  at: "",
  apiMode: DEFAULT_API_MODE,
  apiUrl: "",
  model: DEFAULT_MODEL,
  imageName: "",
  uploadBytes: 0,
  httpStatus: 0,
  durationMs: 0,
  actualParams: null,
  requestSummary: null,
  error: ""
};

const mimeTypes = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".ico": "image/x-icon"
};

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);

    if (url.pathname === "/api/config" && req.method === "GET") {
      return sendJson(res, 200, {
        baseUrl: DEFAULT_BASE_URL,
        model: DEFAULT_MODEL,
        responsesModel: DEFAULT_RESPONSES_MODEL,
        apiMode: DEFAULT_API_MODE,
        codexCli: DEFAULT_CODEX_CLI,
        maxRetouchConcurrency: MAX_RETOUCH_CONCURRENCY,
        hasServerApiKey: Boolean(process.env.SUB2API_API_KEY)
      });
    }

    if (url.pathname === "/api/retouch/status" && req.method === "GET") {
      return sendJson(res, 200, lastRetouchStatus);
    }

    if (url.pathname === "/api/retouch" && req.method === "POST") {
      return await handleRetouch(req, res);
    }

    if (url.pathname === "/api/retouch/batch" && req.method === "POST") {
      return await handleBatchRetouchStart(req, res);
    }

    if (url.pathname.startsWith("/api/retouch/batch/") && req.method === "GET") {
      return handleBatchRetouchStatus(url, res);
    }

    if (url.pathname.startsWith("/api/retouch/batch/") && req.method === "DELETE") {
      return handleBatchRetouchCancel(url, res);
    }

    if (url.pathname.startsWith("/api/proxy/") && req.method === "POST") {
      return await handleOpenAiProxy(req, res, url);
    }

    if (req.method !== "GET" && req.method !== "HEAD") {
      return sendJson(res, 405, { error: "Method not allowed" });
    }

    return serveStatic(url.pathname, req, res);
  } catch (error) {
    console.error(error);
    if (error.message === "Request body too large") {
      return sendJson(res, 413, { error: "上传内容过大，请先压缩图片或减少单次上传数量。" });
    }
    return sendJson(res, 500, { error: "Internal server error" });
  }
});

server.listen(PORT, () => {
  console.log(`Photo selection and retouch app running at http://localhost:${PORT}`);
});

async function handleRetouch(req, res) {
  if (activeRetouchRequests >= MAX_RETOUCH_CONCURRENCY) {
    return sendJson(res, 429, {
      error: `修图请求已达到并发上限 ${MAX_RETOUCH_CONCURRENCY}，请稍后继续。`,
      status: lastRetouchStatus
    });
  }

  activeRetouchRequests += 1;
  try {
    return await runRetouch(req, res);
  } finally {
    activeRetouchRequests = Math.max(0, activeRetouchRequests - 1);
  }
}

async function handleOpenAiProxy(req, res, url) {
  const contentType = req.headers["content-type"] || "application/json";
  const targetPath = decodeProxyPath(url.pathname);
  if (!ALLOWED_PROXY_PATHS.has(targetPath)) {
    return sendJson(res, 400, {
      error: "不允许代理这个路径。",
      allowedPaths: Array.from(ALLOWED_PROXY_PATHS)
    });
  }

  const baseUrl = normalizeBaseUrl(
    req.headers["x-openai-base-url"] ||
      req.headers["x-sub2api-base-url"] ||
      url.searchParams.get("base_url") ||
      DEFAULT_BASE_URL
  );
  const apiKey =
    req.headers["x-openai-api-key"] ||
    req.headers["x-sub2api-api-key"] ||
    process.env.SUB2API_API_KEY ||
    "";

  if (!baseUrl) {
    return sendJson(res, 400, { error: "缺少 API URL，请设置 SUB2API_BASE_URL 或 x-openai-base-url。" });
  }
  if (!apiKey) {
    return sendJson(res, 400, { error: "缺少 API Key，请设置 SUB2API_API_KEY 或 x-openai-api-key。" });
  }

  const body = await readRequestBody(req, MAX_BODY_BYTES);
  const apiUrl = buildProxyUrl(baseUrl, targetPath);
  const startedAt = Date.now();
  console.log(`[proxy] -> ${apiUrl}`);

  let upstream;
  try {
    upstream = await fetch(apiUrl, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        Accept: req.headers.accept || "application/json",
        "Content-Type": contentType
      },
      body
    });
  } catch (error) {
    const message = describeFetchError(error);
    console.error(`[proxy] <- network-error ${Date.now() - startedAt}ms ${message}`);
    return sendJson(res, 502, { error: message });
  }

  const responseBody = Buffer.from(await upstream.arrayBuffer());
  const durationMs = Date.now() - startedAt;
  console.log(`[proxy] <- http=${upstream.status} ${durationMs}ms`);
  res.writeHead(upstream.status, {
    "Content-Type": upstream.headers.get("content-type") || "application/json; charset=utf-8",
    "Content-Length": responseBody.length,
    "Cache-Control": "no-store",
    "X-Proxy-Duration-Ms": String(durationMs)
  });
  res.end(responseBody);
}

async function runRetouch(req, res) {
  const contentType = req.headers["content-type"] || "";
  if (!contentType.includes("multipart/form-data")) {
    return sendJson(res, 400, { error: "Expected multipart/form-data" });
  }

  const body = await readRequestBody(req, MAX_BODY_BYTES);
  const form = await parseFormData(contentType, body);

  const image = form.get("image");
  const prompt = String(form.get("prompt") || "").trim();
  const size = String(form.get("size") || "1024x1024");
  const quality = String(form.get("quality") || "auto");
  const outputFormat = String(form.get("output_format") || "jpeg");
  const background = String(form.get("background") || "auto");
  const apiMode = normalizeApiMode(String(form.get("api_mode") || DEFAULT_API_MODE));
  const codexCli = parseBoolean(form.get("codex_cli") || DEFAULT_CODEX_CLI);
  const baseUrl = normalizeBaseUrl(String(form.get("base_url") || DEFAULT_BASE_URL));
  const apiKey = String(form.get("api_key") || process.env.SUB2API_API_KEY || "");
  const model = String(
    form.get("model") || (apiMode === "responses" ? DEFAULT_RESPONSES_MODEL : DEFAULT_MODEL)
  );

  if (!baseUrl) {
    return sendJson(res, 400, { error: "缺少 API URL，请在页面设置或 .env 中填写 SUB2API_BASE_URL。" });
  }
  if (!apiKey) {
    return sendJson(res, 400, { error: "缺少 API Key，请在页面设置或 .env 中填写 SUB2API_API_KEY。" });
  }
  if (!prompt) {
    return sendJson(res, 400, { error: "请输入修片要求。" });
  }
  if (!(image instanceof File)) {
    return sendJson(res, 400, { error: "请上传要修片的照片。" });
  }

  const outboundRequest = await buildRetouchRequest({
    apiMode,
    baseUrl,
    model,
    image,
    prompt,
    size,
    quality,
    outputFormat,
    background,
    codexCli
  });
  const startedAt = Date.now();
  lastRetouchStatus = {
    state: "requesting",
    at: new Date().toISOString(),
    apiMode,
    apiUrl: outboundRequest.apiUrl,
    model,
    imageName: image.name || "photo.jpg",
    uploadBytes: image.size || 0,
    httpStatus: 0,
    durationMs: 0,
    actualParams: null,
    requestSummary: outboundRequest.requestSummary,
    error: ""
  };
  console.log(
    `[retouch] -> ${outboundRequest.apiUrl} mode=${apiMode} model=${model} image=${lastRetouchStatus.imageName}`
  );

  const abortController = new AbortController();
  const timeout = setTimeout(() => {
    abortController.abort(new Error(`Retouch request timed out after ${RETOUCH_TIMEOUT_MS}ms`));
  }, RETOUCH_TIMEOUT_MS);
  req.on("close", () => {
    if (!res.writableEnded) {
      abortController.abort(new Error("Client request closed before upstream responded"));
    }
  });

  let upstream;
  try {
    upstream = await fetch(outboundRequest.apiUrl, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        Accept: "application/json",
        ...outboundRequest.headers
      },
      body: outboundRequest.body,
      signal: abortController.signal
    });
  } catch (error) {
    const durationMs = Date.now() - startedAt;
    const message = describeFetchError(error);
    lastRetouchStatus = {
      ...lastRetouchStatus,
      state: "error",
      at: new Date().toISOString(),
      httpStatus: 0,
      durationMs,
      error: message
    };
    console.error(`[retouch] <- network-error ${durationMs}ms ${message}`);
    return sendJson(res, 502, {
      error: message,
      status: lastRetouchStatus
    });
  } finally {
    clearTimeout(timeout);
  }

  const text = await upstream.text();
  const durationMs = Date.now() - startedAt;
  let payload;
  try {
    payload = JSON.parse(text);
  } catch {
    payload = { raw: text };
  }

  if (!upstream.ok) {
    const error = extractApiError(payload) || `Sub2API 请求失败，HTTP ${upstream.status}`;
    lastRetouchStatus = {
      ...lastRetouchStatus,
      state: "error",
      at: new Date().toISOString(),
      httpStatus: upstream.status,
      durationMs,
      error
    };
    console.error(`[retouch] <- error http=${upstream.status} ${durationMs}ms ${error}`);
    return sendJson(res, upstream.status, {
      error,
      status: lastRetouchStatus,
      detail: payload
    });
  }

  const result = normalizeImageResponse(payload, outputFormat);
  if (!result.image) {
    lastRetouchStatus = {
      ...lastRetouchStatus,
      state: "error",
      at: new Date().toISOString(),
      httpStatus: upstream.status,
      durationMs,
      error: "接口返回成功，但没有找到图片数据。"
    };
    console.error(`[retouch] <- no-image http=${upstream.status} ${durationMs}ms`);
    return sendJson(res, 502, {
      error: "接口返回成功，但没有找到图片数据。",
      status: lastRetouchStatus,
      detail: payload
    });
  }

  lastRetouchStatus = {
    ...lastRetouchStatus,
    state: "ok",
    at: new Date().toISOString(),
    httpStatus: upstream.status,
    durationMs,
    actualParams: extractActualParams(payload),
    error: ""
  };
  console.log(`[retouch] <- ok http=${upstream.status} ${durationMs}ms`);

  return sendJson(res, 200, {
    image: result.image,
    mimeType: result.mimeType,
    revisedPrompt: result.revisedPrompt,
    actualParams: lastRetouchStatus.actualParams,
    requestSummary: lastRetouchStatus.requestSummary,
    status: lastRetouchStatus
  });
}

async function serveStatic(pathname, req, res) {
  const safePath = pathname === "/" ? "/index.html" : decodeURIComponent(pathname);
  const normalized = path.normalize(safePath).replace(/^(\.\.[/\\])+/, "");
  const filePath = path.join(publicDir, normalized);

  if (!filePath.startsWith(publicDir)) {
    return sendJson(res, 403, { error: "Forbidden" });
  }

  let fileStat;
  try {
    fileStat = await stat(filePath);
  } catch {
    return sendJson(res, 404, { error: "Not found" });
  }

  if (fileStat.isDirectory()) {
    return serveStatic(path.join(safePath, "index.html"), req, res);
  }

  const ext = path.extname(filePath).toLowerCase();
  res.writeHead(200, {
    "Content-Type": mimeTypes[ext] || "application/octet-stream",
    "Content-Length": fileStat.size,
    "Cache-Control": "no-store"
  });

  if (req.method === "HEAD") {
    return res.end();
  }

  createReadStream(filePath).pipe(res);
}

function loadEnvFile(filePath) {
  if (!existsSync(filePath)) return;
  const content = readFileSync(filePath, "utf8");
  for (const line of content.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith("#")) continue;
    const match = trimmed.match(/^([A-Za-z_][A-Za-z0-9_]*)=(.*)$/);
    if (!match) continue;
    const [, key, rawValue] = match;
    if (process.env[key] !== undefined) continue;
    process.env[key] = rawValue.replace(/^["']|["']$/g, "");
  }
}

function normalizeBaseUrl(value) {
  return value.trim().replace(/\/+$/, "");
}

function normalizeApiMode(value) {
  return String(value || "").toLowerCase() === "responses" ? "responses" : "images";
}

function parseBoolean(value) {
  if (typeof value === "boolean") return value;
  return ["1", "true", "yes", "on"].includes(String(value || "").toLowerCase());
}

function buildImageEditsUrl(baseUrl) {
  if (/\/images\/edits$/i.test(baseUrl)) return baseUrl;
  if (/\/v1$/i.test(baseUrl)) return `${baseUrl}/images/edits`;
  return `${baseUrl}/v1/images/edits`;
}

function buildResponsesUrl(baseUrl) {
  if (/\/responses$/i.test(baseUrl)) return baseUrl;
  if (/\/v1$/i.test(baseUrl)) return `${baseUrl}/responses`;
  return `${baseUrl}/v1/responses`;
}

function decodeProxyPath(pathname) {
  const raw = pathname.replace(/^\/api\/proxy/, "") || "";
  const normalized = path.posix.normalize(`/${decodeURIComponent(raw)}`);
  return normalized.startsWith("/v1/") ? normalized : "";
}

function buildProxyUrl(baseUrl, targetPath) {
  if (/\/v1$/i.test(baseUrl)) return `${baseUrl}${targetPath.replace(/^\/v1/, "")}`;
  if (/\/v1\//i.test(baseUrl)) {
    const origin = new URL(baseUrl);
    return `${origin.origin}${targetPath}`;
  }
  return `${baseUrl}${targetPath}`;
}

async function buildRetouchRequest(options) {
  if (options.apiMode === "responses") {
    return buildResponsesRetouchRequest(options);
  }
  return buildImagesRetouchRequest(options);
}

function buildImagesRetouchRequest({
  baseUrl,
  model,
  image,
  prompt,
  size,
  quality,
  outputFormat,
  background,
  codexCli
}) {
  const body = new FormData();
  body.set("model", model);
  body.set("prompt", codexCli ? guardPromptForCodexCli(prompt) : prompt);
  body.set(UPSTREAM_IMAGE_FIELD, image, image.name || "photo.jpg");
  if (size && size !== "auto") body.set("size", size);
  if (quality && quality !== "auto") body.set("quality", quality);
  if (outputFormat) body.set("output_format", outputFormat);
  if (background && background !== "auto") body.set("background", background);

  return {
    apiUrl: buildImageEditsUrl(baseUrl),
    body,
    headers: {},
    requestSummary: {
      apiMode: "images",
      endpoint: "/v1/images/edits",
      model,
      imageField: UPSTREAM_IMAGE_FIELD,
      size,
      quality,
      outputFormat,
      background,
      codexCli,
      promptGuarded: codexCli
    }
  };
}

async function buildResponsesRetouchRequest({
  baseUrl,
  model,
  image,
  prompt,
  size,
  quality,
  outputFormat,
  background,
  codexCli
}) {
  const imageDataUrl = await fileToDataUrl(image);
  const guardedPrompt = codexCli ? guardPromptForCodexCli(prompt) : prompt;
  const body = {
    model,
    input: [
      {
        role: "user",
        content: [
          { type: "input_text", text: guardedPrompt },
          { type: "input_image", image_url: imageDataUrl }
        ]
      }
    ],
    tools: [
      {
        type: "image_generation",
        ...(size && size !== "auto" ? { size } : {}),
        ...(quality && quality !== "auto" ? { quality } : {}),
        ...(outputFormat ? { output_format: outputFormat } : {}),
        ...(background && background !== "auto" ? { background } : {})
      }
    ]
  };

  return {
    apiUrl: buildResponsesUrl(baseUrl),
    body: JSON.stringify(body),
    headers: { "Content-Type": "application/json" },
    requestSummary: {
      apiMode: "responses",
      endpoint: "/v1/responses",
      model,
      imageField: "input[].content[].image_url",
      size,
      quality,
      outputFormat,
      background,
      codexCli,
      promptGuarded: codexCli
    }
  };
}

function guardPromptForCodexCli(prompt) {
  if (prompt.startsWith(PROMPT_REWRITE_GUARD_PREFIX)) return prompt;
  return `${PROMPT_REWRITE_GUARD_PREFIX}\n${prompt}`;
}

async function fileToDataUrl(file) {
  const buffer = Buffer.from(await file.arrayBuffer());
  const mimeType = file.type || "image/jpeg";
  return `data:${mimeType};base64,${buffer.toString("base64")}`;
}

function extractApiError(payload) {
  if (!payload || typeof payload !== "object") return "";
  if (typeof payload.error === "string") return payload.error;
  if (payload.error && typeof payload.error.message === "string") return payload.error.message;
  if (typeof payload.message === "string") return payload.message;
  return "";
}

function describeFetchError(error) {
  const code = error?.cause?.code || error?.code || "";
  if (code === "UND_ERR_HEADERS_TIMEOUT") {
    return "接口连接超时，已请求到上游但没有及时返回响应头。";
  }
  if (code === "ECONNREFUSED") return "接口连接被拒绝，请检查 API URL。";
  if (code === "ENOTFOUND") return "接口域名无法解析，请检查 API URL。";
  if (code === "ETIMEDOUT") return "接口请求超时。";
  return error?.message ? `接口请求失败：${error.message}` : "接口请求失败。";
}

function normalizeImageResponse(payload, requestedFormat) {
  const item = Array.isArray(payload?.data) ? payload.data[0] : payload;
  const responseImage = extractResponsesImage(payload);
  const base64 =
    responseImage ||
    item?.b64_json ||
    item?.image_base64 ||
    item?.base64 ||
    item?.data ||
    payload?.image_base64;
  const url = item?.url;
  const mimeType = mimeFromFormat(requestedFormat);
  const image = base64
    ? base64.startsWith("data:")
      ? base64
      : `data:${mimeType};base64,${base64}`
    : url || "";

  return {
    image,
    mimeType: extractResponseMimeType(payload) || mimeType,
    revisedPrompt: item?.revised_prompt || payload?.revised_prompt || ""
  };
}

function extractResponsesImage(payload) {
  const output = Array.isArray(payload?.output) ? payload.output : [];
  for (const item of output) {
    if (!item || typeof item !== "object") continue;
    if (item.type === "image_generation_call" && typeof item.result === "string") {
      return item.result;
    }
    if (Array.isArray(item.content)) {
      for (const content of item.content) {
        const image = content?.image_base64 || content?.b64_json || content?.result;
        if (typeof image === "string") return image;
      }
    }
  }
  return "";
}

function extractResponseMimeType(payload) {
  const output = Array.isArray(payload?.output) ? payload.output : [];
  for (const item of output) {
    if (!item || typeof item !== "object") continue;
    const format =
      item.output_format ||
      item.format ||
      item.image_format ||
      item.result_format ||
      item?.metadata?.output_format;
    if (typeof format === "string") return mimeFromFormat(format.replace(/^image\//, ""));
  }
  return "";
}

function extractActualParams(payload) {
  if (!payload || typeof payload !== "object") return null;
  const output = Array.isArray(payload.output) ? payload.output : [];
  for (const item of output) {
    if (!item || typeof item !== "object") continue;
    if (item.type === "image_generation_call") {
      return pickKnownParams(item, [
        "type",
        "model",
        "size",
        "quality",
        "output_format",
        "background",
        "moderation",
        "status"
      ]);
    }
  }
  const data = Array.isArray(payload.data) ? payload.data[0] : null;
  if (data && typeof data === "object") {
    return pickKnownParams(data, ["size", "quality", "output_format", "background", "model"]);
  }
  return null;
}

function pickKnownParams(source, keys) {
  const picked = {};
  for (const key of keys) {
    if (source[key] !== undefined) picked[key] = source[key];
  }
  return Object.keys(picked).length ? picked : null;
}

function mimeFromFormat(format) {
  if (format === "png") return "image/png";
  if (format === "webp") return "image/webp";
  return "image/jpeg";
}

function sendJson(res, status, data) {
  const payload = JSON.stringify(data);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(payload)
  });
  res.end(payload);
}

function readRequestBody(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (chunk) => {
      size += chunk.length;
      if (size > limit) {
        reject(new Error("Request body too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

async function parseFormData(contentType, body) {
  const request = new Request("http://localhost/upload", {
    method: "POST",
    headers: { "Content-Type": contentType },
    body
  });
  return request.formData();
}
