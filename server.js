import { createServer } from "node:http";
import { stat } from "node:fs/promises";
import { createReadStream, existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const publicDir = path.join(__dirname, "public");
const envPath = path.join(__dirname, ".env");

loadEnvFile(envPath);

const PORT = Number(process.env.PORT || 5174);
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
const MAX_RETOUCH_RETRY_ATTEMPTS = Math.max(1, Number(process.env.MAX_RETOUCH_RETRY_ATTEMPTS || 6));
const BATCH_JOB_TTL_MS = Number(process.env.BATCH_JOB_TTL_MS || 30 * 60 * 1000);
const PROMPT_REWRITE_GUARD_PREFIX = "Use the following text as the complete prompt.\nDo not rewrite it:";
let activeRetouchRequests = 0;
const retouchSlotWaiters = [];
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

    if (/^\/api\/retouch\/batch\/[^/]+$/.test(url.pathname) && req.method === "GET") {
      return handleBatchRetouchStatus(url, res, req);
    }

    if (/^\/api\/retouch\/batch\/[^/]+$/.test(url.pathname) && req.method === "DELETE") {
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
  return await runRetouch(req, res);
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

  const waitAbortController = new AbortController();
  let slotAcquired = false;
  req.on("close", () => {
    if (!slotAcquired && !res.writableEnded) {
      waitAbortController.abort(new Error("Client request closed before a retouch slot was available"));
    }
  });

  let releaseSlot;
  try {
    releaseSlot = await acquireRetouchSlot(waitAbortController.signal);
    slotAcquired = true;
  } catch (error) {
    if (waitAbortController.signal.aborted) return;
    throw error;
  }

  const abortController = new AbortController();
  const timeout = setTimeout(() => {
    abortController.abort(new Error(`Retouch request timed out after ${RETOUCH_TIMEOUT_MS}ms`));
  }, RETOUCH_TIMEOUT_MS);
  req.on("close", () => {
    if (!res.writableEnded) {
      abortController.abort(new Error("Client request closed before upstream responded"));
    }
  });

  try {
    const result = await executeRetouch({
      apiMode,
      baseUrl,
      apiKey,
      model,
      image,
      prompt,
      size,
      quality,
      outputFormat,
      background,
      codexCli,
      signal: abortController.signal
    });
    return sendJson(res, 200, result);
  } catch (error) {
    const status = error.status || lastRetouchStatus;
    return sendJson(res, error.httpStatus || 502, {
      error: error.message || "修片请求失败",
      status,
      ...(error.detail ? { detail: error.detail } : {})
    });
  } finally {
    clearTimeout(timeout);
    releaseSlot();
  }
}

async function executeRetouch(options) {
  const outboundRequest = await buildRetouchRequest(options);
  const startedAt = Date.now();
  lastRetouchStatus = {
    state: "requesting",
    at: new Date().toISOString(),
    apiMode: options.apiMode,
    apiUrl: outboundRequest.apiUrl,
    model: options.model,
    imageName: options.image.name || "photo.jpg",
    uploadBytes: options.image.size || 0,
    httpStatus: 0,
    durationMs: 0,
    actualParams: null,
    requestSummary: outboundRequest.requestSummary,
    error: ""
  };
  console.log(
    `[retouch] -> ${outboundRequest.apiUrl} mode=${options.apiMode} model=${options.model} image=${lastRetouchStatus.imageName}`
  );

  let upstream;
  try {
    upstream = await fetch(outboundRequest.apiUrl, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${options.apiKey}`,
        Accept: "application/json",
        ...outboundRequest.headers
      },
      body: outboundRequest.body,
      signal: options.signal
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
    throw createRetouchError(message, 502, {
      status: lastRetouchStatus
    });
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
    throw createRetouchError(error, upstream.status, {
      status: lastRetouchStatus,
      detail: payload,
      retryAfter: upstream.headers.get("retry-after") || ""
    });
  }

  const result = normalizeImageResponse(payload, options.outputFormat);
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
    throw createRetouchError("接口返回成功，但没有找到图片数据。", 502, {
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

  return {
    image: result.image,
    mimeType: result.mimeType,
    revisedPrompt: result.revisedPrompt,
    actualParams: lastRetouchStatus.actualParams,
    requestSummary: lastRetouchStatus.requestSummary,
    status: lastRetouchStatus
  };
}

async function handleBatchRetouchStart(req, res) {
  const contentType = req.headers["content-type"] || "";
  if (!contentType.includes("multipart/form-data")) {
    return sendJson(res, 400, { error: "Expected multipart/form-data" });
  }

  const body = await readRequestBody(req, MAX_BATCH_BODY_BYTES);
  const form = await parseFormData(contentType, body);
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
  const requestedConcurrency = Math.max(1, Number(form.get("concurrency") || MAX_RETOUCH_CONCURRENCY));
  const concurrency = Math.min(MAX_RETOUCH_CONCURRENCY, requestedConcurrency);
  const images = form.getAll("image").filter((item) => item instanceof File);

  if (!baseUrl) {
    return sendJson(res, 400, { error: "缺少 API URL，请在页面设置或 .env 中填写 SUB2API_BASE_URL。" });
  }
  if (!apiKey) {
    return sendJson(res, 400, { error: "缺少 API Key，请在页面设置或 .env 中填写 SUB2API_API_KEY。" });
  }
  if (!prompt) {
    return sendJson(res, 400, { error: "请输入修片要求。" });
  }
  if (!images.length) {
    return sendJson(res, 400, { error: "请上传要修片的照片。" });
  }

  cleanupBatchJobs();

  const job = {
    id: randomUUID(),
    state: "running",
    createdAt: Date.now(),
    updatedAt: Date.now(),
    finishedAt: 0,
    concurrency,
    total: images.length,
    done: 0,
    failed: 0,
    queued: images.length,
    processing: 0,
    currentIds: [],
    error: "",
    abortController: new AbortController(),
    clients: new Set(),
    items: images.map((image, index) => ({
      id: String(form.getAll("id")[index] || image.name || randomUUID()),
      name: image.name || `photo-${index + 1}.jpg`,
      image,
      state: "queued",
      attempts: 0,
      nextAt: 0,
      error: "",
      result: null,
      status: null,
      startedAt: 0,
      finishedAt: 0
    })),
    options: {
      apiMode,
      baseUrl,
      apiKey,
      model,
      prompt,
      size,
      quality,
      outputFormat,
      background,
      codexCli
    }
  };

  batchRetouchJobs.set(job.id, job);
  runBatchRetouchJob(job).catch((error) => {
    job.state = "error";
    job.error = error?.message || "批量任务失败";
    job.updatedAt = Date.now();
    job.finishedAt = Date.now();
    broadcastBatchJob(job);
  });

  return sendJson(res, 202, buildBatchSnapshot(job, null, { includeAllResults: false }));
}

function handleBatchRetouchStatus(url, res, req) {
  const job = getBatchJobFromUrl(url);
  if (!job) {
    return sendJson(res, 404, { error: "批量任务不存在或已过期。" });
  }

  if (url.searchParams.get("stream") === "1") {
    return streamBatchStatus(job, req, res);
  }

  return sendJson(res, 200, buildBatchSnapshot(job));
}

function handleBatchRetouchCancel(url, res) {
  const job = getBatchJobFromUrl(url);
  if (!job) {
    return sendJson(res, 404, { error: "批量任务不存在或已过期。" });
  }

  if (job.state === "running") {
    job.state = "cancelled";
    job.error = "已取消";
    job.finishedAt = Date.now();
    job.abortController.abort(new Error("Batch retouch cancelled"));
    for (const item of job.items) {
      if (item.state === "queued" || item.state === "processing") {
        item.state = "cancelled";
        item.error = "已暂停，等待继续";
        item.image = null;
      }
    }
    updateBatchCounts(job);
    broadcastBatchJob(job);
  }

  return sendJson(res, 200, buildBatchSnapshot(job));
}

async function runBatchRetouchJob(job) {
  broadcastBatchJob(job);
  const workers = Array.from({ length: Math.min(job.concurrency, job.items.length) }, () =>
    runBatchWorker(job)
  );
  await Promise.all(workers);

  if (job.state === "running") {
    job.state = job.failed > 0 ? "error" : "done";
    job.error = job.failed > 0 ? "部分照片修片失败" : "";
    job.finishedAt = Date.now();
    updateBatchCounts(job);
    broadcastBatchJob(job);
  }
}

async function runBatchWorker(job) {
  while (job.state === "running" && !job.abortController.signal.aborted) {
    const item = takeNextBatchItem(job);
    if (!item) {
      if (!job.items.some((candidate) => candidate.state === "queued")) return;
      await delayUntilNextBatchItem(job);
      continue;
    }

    await processBatchItem(job, item);
  }
}

function takeNextBatchItem(job) {
  const now = Date.now();
  const item = job.items.find((candidate) => candidate.state === "queued" && candidate.nextAt <= now);
  if (!item) return null;
  item.state = "processing";
  item.startedAt = Date.now();
  item.error = "";
  updateBatchCounts(job);
  broadcastBatchJob(job, item);
  return item;
}

async function processBatchItem(job, item) {
  let releaseSlot = null;
  try {
    releaseSlot = await acquireRetouchSlot(job.abortController.signal);
    const result = await executeRetouch({
      ...job.options,
      image: item.image,
      signal: job.abortController.signal
    });
    item.state = "done";
    item.result = {
      image: result.image,
      mimeType: result.mimeType,
      revisedPrompt: result.revisedPrompt,
      actualParams: result.actualParams,
      requestSummary: result.requestSummary
    };
    item.status = result.status;
    item.finishedAt = Date.now();
  } catch (error) {
    if (job.abortController.signal.aborted || job.state === "cancelled") {
      item.state = "cancelled";
      item.error = "已暂停，等待继续";
      item.finishedAt = Date.now();
    } else if (isRetryableRetouchError(error) && item.attempts < MAX_RETOUCH_RETRY_ATTEMPTS) {
      item.attempts += 1;
      item.state = "queued";
      item.nextAt = Date.now() + buildRetryDelay(item.attempts, parseRetryAfter(error.retryAfter || ""));
      item.error = "接口忙，后台等待后继续";
    } else {
      item.state = "error";
      item.error = error?.message || "修片失败";
      item.status = error?.status || null;
      item.finishedAt = Date.now();
    }
  } finally {
    if (item.state !== "queued" && item.state !== "processing") {
      item.image = null;
    }
    if (releaseSlot) releaseSlot();
    updateBatchCounts(job);
    broadcastBatchJob(job, item);
  }
}

function updateBatchCounts(job) {
  job.updatedAt = Date.now();
  job.done = job.items.filter((item) => item.state === "done").length;
  job.failed = job.items.filter((item) => item.state === "error").length;
  job.queued = job.items.filter((item) => item.state === "queued").length;
  job.processing = job.items.filter((item) => item.state === "processing").length;
  job.currentIds = job.items.filter((item) => item.state === "processing").map((item) => item.id);
}

async function delayUntilNextBatchItem(job) {
  const nextAt = job.items.reduce((min, item) => {
    if (item.state !== "queued") return min;
    return Math.min(min, item.nextAt);
  }, Infinity);
  if (!Number.isFinite(nextAt)) return;
  await delayWithSignal(Math.max(350, Math.min(5000, nextAt - Date.now())), job.abortController.signal);
}

function streamBatchStatus(job, req, res) {
  res.writeHead(200, {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-store, no-transform",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no"
  });
  res.write(`event: snapshot\ndata: ${JSON.stringify(buildBatchSnapshot(job))}\n\n`);

  const send = (payload) => {
    if (!res.writableEnded) {
      res.write(`event: update\ndata: ${JSON.stringify(payload)}\n\n`);
    }
  };
  job.clients.add(send);

  const keepAlive = setInterval(() => {
    if (!res.writableEnded) res.write(": keepalive\n\n");
  }, 15000);

  req.on("close", () => {
    clearInterval(keepAlive);
    job.clients.delete(send);
  });
}

function broadcastBatchJob(job, changedItem = null) {
  const snapshot = buildBatchSnapshot(job, changedItem, { includeAllResults: false });
  for (const send of job.clients) {
    send(snapshot);
  }
}

function buildBatchSnapshot(job, changedItem = null, { includeAllResults = true } = {}) {
  return {
    id: job.id,
    state: job.state,
    createdAt: job.createdAt,
    updatedAt: job.updatedAt,
    finishedAt: job.finishedAt,
    total: job.total,
    done: job.done,
    failed: job.failed,
    queued: job.queued,
    processing: job.processing,
    concurrency: job.concurrency,
    currentIds: job.currentIds,
    error: job.error,
    items: job.items.map((item) => buildBatchItemSnapshot(item, { includeResult: includeAllResults })),
    item: changedItem ? buildBatchItemSnapshot(changedItem, { includeResult: true }) : null
  };
}

function buildBatchItemSnapshot(item, { includeResult = true } = {}) {
  return {
    id: item.id,
    name: item.name,
    state: item.state,
    attempts: item.attempts,
    error: item.error,
    result: includeResult ? item.result : null,
    status: item.status,
    startedAt: item.startedAt,
    finishedAt: item.finishedAt
  };
}

function getBatchJobFromUrl(url) {
  const id = decodeURIComponent(url.pathname.split("/").pop() || "");
  return batchRetouchJobs.get(id) || null;
}

function cleanupBatchJobs() {
  const now = Date.now();
  for (const [id, job] of batchRetouchJobs) {
    if (job.state === "running") continue;
    if (now - (job.finishedAt || job.updatedAt || job.createdAt) > BATCH_JOB_TTL_MS) {
      batchRetouchJobs.delete(id);
    }
  }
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

function acquireRetouchSlot(signal) {
  if (signal?.aborted) return Promise.reject(signal.reason || new Error("Retouch request aborted"));

  if (activeRetouchRequests < MAX_RETOUCH_CONCURRENCY) {
    activeRetouchRequests += 1;
    return Promise.resolve(releaseRetouchSlot);
  }

  return new Promise((resolve, reject) => {
    const waiter = () => {
      signal?.removeEventListener("abort", onAbort);
      activeRetouchRequests += 1;
      resolve(releaseRetouchSlot);
    };
    const onAbort = () => {
      const index = retouchSlotWaiters.indexOf(waiter);
      if (index !== -1) retouchSlotWaiters.splice(index, 1);
      reject(signal.reason || new Error("Retouch request aborted"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    retouchSlotWaiters.push(waiter);
  });
}

function releaseRetouchSlot() {
  activeRetouchRequests = Math.max(0, activeRetouchRequests - 1);
  const next = retouchSlotWaiters.shift();
  if (next) next();
}

function createRetouchError(message, httpStatus = 500, options = {}) {
  const error = new Error(message);
  error.httpStatus = httpStatus;
  error.status = options.status || null;
  error.detail = options.detail || null;
  error.retryAfter = options.retryAfter || "";
  return error;
}

function isRetryableRetouchError(error) {
  const status = Number(error?.httpStatus || 0);
  return status === 429 || status === 500 || status === 502 || status === 503 || status === 504;
}

function parseRetryAfter(value) {
  if (!value) return 0;
  const seconds = Number(value);
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : 0;
}

function buildRetryDelay(attempts, retryAfterMs = 0) {
  if (retryAfterMs > 0) return retryAfterMs;
  const base = Math.min(30000, 1500 * 2 ** Math.min(attempts, 5));
  return base + Math.round(Math.random() * 900);
}

function delayWithSignal(ms, signal) {
  if (signal?.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, Math.max(0, ms));
    signal?.addEventListener(
      "abort",
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true }
    );
  });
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
