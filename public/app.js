const DB_NAME = "photo-edit-workspace-db";
const DB_VERSION = 1;
const WORKSPACE_ID = "workspace";
const NATURAL_RETOUCH_PROMPT =
  "优化户外人像照片，自然调色、修正光影色差；温和淡化痘印、斑点、黑眼圈、毛孔等瑕疵，完全保留原生五官、脸型与面部特征，轻微瘦脸、瘦身(尤其胳膊、腿、肚子)、不变形、不改五官比例；保留皮肤质感，肤色通透自然，整体氛围感柔和，高度还原本人样貌，保证辨识度一致";
const LEGACY_NATURAL_RETOUCH_PROMPT =
  "保留人物真实五官和构图，做自然精修：优化肤色、清理小瑕疵、提升光线层次，整体保持高级、干净、自然。";
const WORKSPACE_SCHEMA_VERSION = 3;
const SMART_UPLOAD_MAX_BYTES = 8 * 1024 * 1024;
const SMART_UPLOAD_MAX_SIDE = 4096;
const SMART_UPLOAD_JPEG_QUALITY = 0.92;
const FALLBACK_MAX_RETOUCH_CONCURRENCY = 4;
const MAX_CLIENT_CONCURRENCY = 12;
const BATCH_CHUNK_MULTIPLIER = 2;
const DEFAULT_MAX_BATCH_CHUNK_SIZE = 8;

const DEFAULT_WORKSPACE = {
  id: WORKSPACE_ID,
  schemaVersion: WORKSPACE_SCHEMA_VERSION,
  activeId: "",
  view: "grid",
  filters: {
    search: "",
    status: "all",
    rating: 0,
    sort: "newest"
  },
  prompt: NATURAL_RETOUCH_PROMPT,
  settings: {
    baseUrl: "",
    apiKey: "",
    model: "gpt-image-2",
    apiMode: "images",
    codexCli: false
  },
  retouchOptions: {
    size: "match",
    quality: "high",
    outputFormat: "jpeg",
    inputMaxSide: "smart",
    concurrency: 2
  },
  exportFolderName: "",
  exportDirHandle: null
};

const state = {
  db: null,
  workspace: structuredClone(DEFAULT_WORKSPACE),
  photos: [],
  batch: {
    running: false,
    stopRequested: false,
    currentPhotoId: "",
    activeIds: []
  },
  server: {
    maxRetouchConcurrency: FALLBACK_MAX_RETOUCH_CONCURRENCY,
    maxRetouchQueue: 0,
    retouchTimeoutMs: 0,
    maxRetouchRetryAttempts: 1,
    maxBatchBodyMb: 128,
    maxBatchItems: DEFAULT_MAX_BATCH_CHUNK_SIZE,
    enableResponsesApiMode: false
  },
  lightbox: {
    open: false,
    photoId: "",
    variant: "preview"
  },
  urls: new Map()
};

const els = {
  folderInput: document.querySelector("#folderInput"),
  fileInput: document.querySelector("#fileInput"),
  dropZone: document.querySelector("#dropZone"),
  searchInput: document.querySelector("#searchInput"),
  statusFilter: document.querySelector("#statusFilter"),
  ratingFilter: document.querySelector("#ratingFilter"),
  sortSelect: document.querySelector("#sortSelect"),
  gallery: document.querySelector("#gallery"),
  emptyState: document.querySelector("#emptyState"),
  template: document.querySelector("#photoCardTemplate"),
  totalCount: document.querySelector("#totalCount"),
  pickedCount: document.querySelector("#pickedCount"),
  confirmedCount: document.querySelector("#confirmedCount"),
  editedCount: document.querySelector("#editedCount"),
  queuedCount: document.querySelector("#queuedCount"),
  currentCount: document.querySelector("#currentCount"),
  queueDone: document.querySelector("#queueDone"),
  queueTodo: document.querySelector("#queueTodo"),
  queueFailed: document.querySelector("#queueFailed"),
  selectAllBtn: document.querySelector("#selectAllBtn"),
  confirmSelectionBtn: document.querySelector("#confirmSelectionBtn"),
  batchRetouchBtn: document.querySelector("#batchRetouchBtn"),
  resumeBtn: document.querySelector("#resumeBtn"),
  stopBatchBtn: document.querySelector("#stopBatchBtn"),
  exportBtn: document.querySelector("#exportBtn"),
  clearBtn: document.querySelector("#clearBtn"),
  chooseExportFolderBtn: document.querySelector("#chooseExportFolderBtn"),
  exportFolderLabel: document.querySelector("#exportFolderLabel"),
  selectedPreview: document.querySelector("#selectedPreview"),
  activePhotoName: document.querySelector("#activePhotoName"),
  promptInput: document.querySelector("#promptInput"),
  sizeSelect: document.querySelector("#sizeSelect"),
  qualitySelect: document.querySelector("#qualitySelect"),
  formatSelect: document.querySelector("#formatSelect"),
  inputMaxSideSelect: document.querySelector("#inputMaxSideSelect"),
  concurrencySelect: document.querySelector("#concurrencySelect"),
  retouchBtn: document.querySelector("#retouchBtn"),
  retouchStatus: document.querySelector("#retouchStatus"),
  resultPanel: document.querySelector("#resultPanel"),
  resultImage: document.querySelector("#resultImage"),
  requestMeta: document.querySelector("#requestMeta"),
  downloadBtn: document.querySelector("#downloadBtn"),
  lightbox: document.querySelector("#lightbox"),
  lightboxImage: document.querySelector("#lightboxImage"),
  lightboxTitle: document.querySelector("#lightboxTitle"),
  lightboxCloseBtn: document.querySelector("#lightboxCloseBtn"),
  lightboxPrevBtn: document.querySelector("#lightboxPrevBtn"),
  lightboxNextBtn: document.querySelector("#lightboxNextBtn"),
  apiModeSelect: document.querySelector("#apiModeSelect"),
  baseUrlInput: document.querySelector("#baseUrlInput"),
  apiKeyInput: document.querySelector("#apiKeyInput"),
  modelInput: document.querySelector("#modelInput"),
  codexCliInput: document.querySelector("#codexCliInput"),
  saveSettingsBtn: document.querySelector("#saveSettingsBtn"),
  apiStatus: document.querySelector("#apiStatus")
};

let batchAbortController = null;
let batchEventSource = null;
let activeBatchJobId = "";
let workspaceSaveTimer = null;
let photosSaveTimer = null;
const pendingPhotoSaveIds = new Set();

init().catch((error) => {
  console.error(error);
  setStatus(error.message || "初始化失败", true);
});

async function init() {
  state.db = await openDatabase();
  const [workspace, photos] = await Promise.all([loadWorkspace(), loadPhotos()]);
  state.workspace = mergeWorkspace(workspace);
  state.photos = photos;
  await applyServerConfig();
  await hydrateMissingPhotoDimensions();
  normalizeInterruptedJobs();
  bindEvents();
  syncFormsFromState();
  render();
  await persistAllPhotos(); // ensure interrupted-job normalization is written back
  await persistWorkspace();
  refreshExportFolderLabel();
  await refreshApiStatus();
}

async function applyServerConfig() {
  try {
    const response = await fetch("/api/config");
    if (!response.ok) return;
    const config = await response.json();
    if (!state.workspace.settings.baseUrl && config.baseUrl) {
      state.workspace.settings.baseUrl = config.baseUrl;
    }
    if (!state.workspace.settings.model && config.model) {
      state.workspace.settings.model = config.model;
    }
    if (!state.workspace.settings.apiMode && config.apiMode) {
      state.workspace.settings.apiMode = config.apiMode;
    }
    if (state.workspace.settings.codexCli === undefined && typeof config.codexCli === "boolean") {
      state.workspace.settings.codexCli = config.codexCli;
    }
    if (config.hasServerApiKey && !state.workspace.settings.apiKey) {
      els.apiKeyInput.placeholder = "已使用 .env 中的 API Key";
    }
    state.server.maxRetouchConcurrency = clampServerConcurrency(config.maxRetouchConcurrency);
    state.server.maxRetouchQueue = Math.max(0, Number(config.maxRetouchQueue || 0));
    state.server.retouchTimeoutMs = Math.max(0, Number(config.retouchTimeoutMs || 0));
    state.server.maxRetouchRetryAttempts = Math.max(1, Number(config.maxRetouchRetryAttempts || 1));
    state.server.maxBatchBodyMb = Math.max(1, Number(config.maxBatchBodyMb || 128));
    state.server.maxBatchItems = Math.max(1, Number(config.maxBatchItems || DEFAULT_MAX_BATCH_CHUNK_SIZE));
    state.server.enableResponsesApiMode = Boolean(config.enableResponsesApiMode);
    configureApiModeOptions();
  } catch {
    // Local config is optional; the page form can still provide API settings.
  }
}

function configureApiModeOptions() {
  const responsesOption = els.apiModeSelect?.querySelector('option[value="responses"]');
  if (!responsesOption) return;
  responsesOption.hidden = !state.server.enableResponsesApiMode;
  responsesOption.disabled = !state.server.enableResponsesApiMode;
  if (!state.server.enableResponsesApiMode && normalizeApiMode(state.workspace.settings.apiMode) === "responses") {
    state.workspace.settings.apiMode = "images";
    if (els.modelInput && (!els.modelInput.value.trim() || els.modelInput.value === defaultModelForMode("responses"))) {
      state.workspace.settings.model = defaultModelForMode("images");
      els.modelInput.value = state.workspace.settings.model;
    }
    if (els.apiModeSelect) els.apiModeSelect.value = "images";
    scheduleWorkspaceSave();
  }
}

function bindEvents() {
  els.folderInput.addEventListener("change", async (event) => {
    await importFiles(Array.from(event.target.files || []), { fromFolder: true });
    event.target.value = "";
  });

  els.fileInput.addEventListener("change", async (event) => {
    await importFiles(Array.from(event.target.files || []), { fromFolder: false });
    event.target.value = "";
  });

  for (const eventName of ["dragenter", "dragover"]) {
    els.dropZone.addEventListener(eventName, (event) => {
      event.preventDefault();
      els.dropZone.classList.add("dragover");
    });
  }

  for (const eventName of ["dragleave", "drop"]) {
    els.dropZone.addEventListener(eventName, (event) => {
      event.preventDefault();
      els.dropZone.classList.remove("dragover");
    });
  }

  els.dropZone.addEventListener("drop", async (event) => {
    await importFiles(Array.from(event.dataTransfer?.files || []), { fromFolder: false });
  });

  els.searchInput.addEventListener("input", () => {
    state.workspace.filters.search = els.searchInput.value.trim().toLowerCase();
    scheduleWorkspaceSave();
    render();
  });

  els.statusFilter.addEventListener("change", () => {
    state.workspace.filters.status = els.statusFilter.value;
    scheduleWorkspaceSave();
    render();
  });

  els.ratingFilter.addEventListener("change", () => {
    state.workspace.filters.rating = Number(els.ratingFilter.value);
    scheduleWorkspaceSave();
    render();
  });

  els.sortSelect.addEventListener("change", () => {
    state.workspace.filters.sort = els.sortSelect.value;
    scheduleWorkspaceSave();
    render();
  });

  document.querySelectorAll(".tab").forEach((button) => {
    button.addEventListener("click", () => {
      state.workspace.view = button.dataset.view || "grid";
      scheduleWorkspaceSave();
      render();
    });
  });

  document.querySelectorAll(".quick-prompts button").forEach((button) => {
    button.addEventListener("click", () => {
      els.promptInput.value = button.dataset.prompt || "";
      state.workspace.prompt = els.promptInput.value;
      scheduleWorkspaceSave();
      render();
    });
  });

  els.promptInput.addEventListener("input", () => {
    state.workspace.prompt = els.promptInput.value;
    scheduleWorkspaceSave();
    renderBatchControls();
  });

  els.sizeSelect.addEventListener("change", () => {
    state.workspace.retouchOptions.size = els.sizeSelect.value;
    scheduleWorkspaceSave();
  });

  els.qualitySelect.addEventListener("change", () => {
    state.workspace.retouchOptions.quality = els.qualitySelect.value;
    scheduleWorkspaceSave();
  });

  els.formatSelect.addEventListener("change", () => {
    state.workspace.retouchOptions.outputFormat = els.formatSelect.value;
    scheduleWorkspaceSave();
  });

  els.inputMaxSideSelect.addEventListener("change", () => {
    state.workspace.retouchOptions.inputMaxSide = normalizeInputMaxSide(els.inputMaxSideSelect.value);
    scheduleWorkspaceSave();
  });

  els.concurrencySelect.addEventListener("change", () => {
    state.workspace.retouchOptions.concurrency = clampConcurrency(els.concurrencySelect.value);
    scheduleWorkspaceSave();
  });

  els.apiModeSelect.addEventListener("change", () => {
    const selectedApiMode = normalizeApiMode(els.apiModeSelect.value);
    state.workspace.settings.apiMode =
      selectedApiMode === "responses" && !state.server.enableResponsesApiMode ? "images" : selectedApiMode;
    if (els.apiModeSelect.value !== state.workspace.settings.apiMode) {
      els.apiModeSelect.value = state.workspace.settings.apiMode;
    }
    if (!els.modelInput.value.trim()) {
      state.workspace.settings.model = defaultModelForMode(state.workspace.settings.apiMode);
      els.modelInput.value = state.workspace.settings.model;
    }
    scheduleWorkspaceSave();
    renderApiStatus(null);
  });

  els.codexCliInput.addEventListener("change", () => {
    state.workspace.settings.codexCli = els.codexCliInput.checked;
    scheduleWorkspaceSave();
  });

  els.selectAllBtn.addEventListener("click", () => {
    const visibleIds = new Set(getVisiblePhotos().map((photo) => photo.id));
    state.photos = state.photos.map((photo) =>
      visibleIds.has(photo.id) ? { ...photo, picked: true } : photo
    );
    persistAllPhotos();
    render();
  });

  els.confirmSelectionBtn.addEventListener("click", async () => {
    const changed = await confirmPickedPhotos();
    setStatus(
      changed
        ? `已确认 ${changed} 张照片，接下来可以批量修片。`
        : "当前没有需要确认的已选照片。",
      false
    );
  });

  els.batchRetouchBtn.addEventListener("click", () => startBatchRetouch());
  els.resumeBtn.addEventListener("click", () => startBatchRetouch({ resumeOnly: true }));
  els.stopBatchBtn.addEventListener("click", stopBatchRetouch);
  els.exportBtn.addEventListener("click", exportCompletedPhotos);
  els.clearBtn.addEventListener("click", clearWorkspace);
  els.chooseExportFolderBtn.addEventListener("click", chooseExportFolder);
  els.saveSettingsBtn.addEventListener("click", saveApiSettings);
  els.retouchBtn.addEventListener("click", () => retouchPhotoById(getActivePhoto()?.id));
  els.downloadBtn.addEventListener("click", downloadActiveResult);
  els.lightboxCloseBtn.addEventListener("click", closeLightbox);
  els.lightboxPrevBtn.addEventListener("click", () => stepLightbox(-1));
  els.lightboxNextBtn.addEventListener("click", () => stepLightbox(1));
  els.lightbox.addEventListener("click", (event) => {
    if (event.target === els.lightbox) closeLightbox();
  });

  window.addEventListener("keydown", (event) => {
    if (state.lightbox.open) {
      if (event.key === "Escape") closeLightbox();
      if (event.key === "ArrowLeft") stepLightbox(-1);
      if (event.key === "ArrowRight") stepLightbox(1);
      return;
    }
    const active = getActivePhoto();
    if (!active) return;
    if (event.key >= "1" && event.key <= "5") {
      setRating(active.id, Number(event.key));
    }
    if (event.key.toLowerCase() === "p") {
      togglePick(active.id);
    }
  });
}

function mergeWorkspace(workspace) {
  const merged = structuredClone(DEFAULT_WORKSPACE);
  if (workspace && typeof workspace === "object") {
    Object.assign(merged, workspace);
    const previousSchemaVersion = Number(workspace.schemaVersion || 1);
    const shouldMigrateQualityDefaults = previousSchemaVersion < 2;
    const shouldMigrateSmartUploadDefaults = previousSchemaVersion < 3;
    if (!workspace.prompt || workspace.prompt === LEGACY_NATURAL_RETOUCH_PROMPT) {
      merged.prompt = NATURAL_RETOUCH_PROMPT;
    }
    merged.filters = { ...DEFAULT_WORKSPACE.filters, ...(workspace.filters || {}) };
    merged.settings = { ...DEFAULT_WORKSPACE.settings, ...(workspace.settings || {}) };
    merged.settings.apiMode = normalizeApiMode(merged.settings.apiMode);
    merged.settings.codexCli = Boolean(merged.settings.codexCli);
    merged.retouchOptions = {
      ...DEFAULT_WORKSPACE.retouchOptions,
      ...(workspace.retouchOptions || {})
    };
    if (shouldMigrateQualityDefaults) {
      if (merged.retouchOptions.size === "1024x1024") {
        merged.retouchOptions.size = DEFAULT_WORKSPACE.retouchOptions.size;
      }
      if (merged.retouchOptions.quality === "auto") {
        merged.retouchOptions.quality = DEFAULT_WORKSPACE.retouchOptions.quality;
      }
      if (Number(merged.retouchOptions.inputMaxSide) === 2048) {
        merged.retouchOptions.inputMaxSide = DEFAULT_WORKSPACE.retouchOptions.inputMaxSide;
      }
    }
    if (shouldMigrateSmartUploadDefaults) {
      const inputMaxSide = normalizeInputMaxSide(merged.retouchOptions.inputMaxSide);
      if (inputMaxSide === 0 || inputMaxSide === 2048) {
        merged.retouchOptions.inputMaxSide = DEFAULT_WORKSPACE.retouchOptions.inputMaxSide;
      } else {
        merged.retouchOptions.inputMaxSide = inputMaxSide;
      }
      if (Number(merged.retouchOptions.concurrency) === 3) {
        merged.retouchOptions.concurrency = DEFAULT_WORKSPACE.retouchOptions.concurrency;
      }
    } else {
      merged.retouchOptions.inputMaxSide = normalizeInputMaxSide(merged.retouchOptions.inputMaxSide);
    }
    merged.schemaVersion = WORKSPACE_SCHEMA_VERSION;
  }
  return merged;
}

function syncFormsFromState() {
  ensureConcurrencyOptions();
  configureApiModeOptions();
  els.searchInput.value = state.workspace.filters.search || "";
  els.statusFilter.value = state.workspace.filters.status || "all";
  els.ratingFilter.value = String(state.workspace.filters.rating || 0);
  els.sortSelect.value = state.workspace.filters.sort || "newest";
  els.promptInput.value = state.workspace.prompt || DEFAULT_WORKSPACE.prompt;
  els.sizeSelect.value = state.workspace.retouchOptions.size || "1024x1024";
  els.qualitySelect.value = state.workspace.retouchOptions.quality || "auto";
  els.formatSelect.value = state.workspace.retouchOptions.outputFormat || "jpeg";
  els.inputMaxSideSelect.value = String(
    normalizeInputMaxSide(state.workspace.retouchOptions.inputMaxSide)
  );
  els.concurrencySelect.value = String(clampConcurrency(state.workspace.retouchOptions.concurrency));
  els.apiModeSelect.value = normalizeApiMode(state.workspace.settings.apiMode);
  els.baseUrlInput.value = state.workspace.settings.baseUrl || "";
  els.apiKeyInput.value = state.workspace.settings.apiKey || "";
  els.modelInput.value =
    state.workspace.settings.model || defaultModelForMode(state.workspace.settings.apiMode);
  els.codexCliInput.checked = Boolean(state.workspace.settings.codexCli);
}

function ensureConcurrencyOptions() {
  const max = getMaxClientConcurrency();
  const selected = clampConcurrency(state.workspace.retouchOptions.concurrency);
  const highestOption = Math.max(max, selected);
  els.concurrencySelect.innerHTML = "";
  for (let value = 1; value <= highestOption; value += 1) {
    const option = document.createElement("option");
    option.value = String(value);
    option.textContent = String(value);
    els.concurrencySelect.append(option);
  }
}

function normalizeInterruptedJobs() {
  let changed = false;
  state.photos = state.photos.map((photo) => {
    if (photo.status === "processing") {
      changed = true;
      return {
        ...photo,
        status: "queued",
        processingStartedAt: 0,
        errorMessage: "上次任务中断，已恢复为待修",
        confirmed: true
      };
    }
    return photo;
  });
  if (changed) schedulePhotosSave();
}

async function hydrateMissingPhotoDimensions() {
  const updated = [];
  for (const photo of state.photos) {
    if ((photo.width && photo.height) || !photo.originalBlob) continue;
    const dimensions = await readImageDimensions(photo.originalBlob);
    if (!dimensions.width || !dimensions.height) continue;
    photo.width = dimensions.width;
    photo.height = dimensions.height;
    updated.push(photo);
  }
  if (updated.length) {
    await persistPhotos(updated);
  }
}

function render() {
  const visible = getVisiblePhotos();
  const active = getActivePhoto();

  els.totalCount.textContent = String(state.photos.length);
  els.pickedCount.textContent = String(state.photos.filter((photo) => photo.picked).length);
  els.confirmedCount.textContent = String(state.photos.filter((photo) => photo.confirmed).length);
  els.editedCount.textContent = String(state.photos.filter((photo) => photo.status === "done").length);
  els.queuedCount.textContent = String(
    state.photos.filter((photo) => photo.status === "queued" || photo.status === "error").length
  );
  els.currentCount.textContent = String(visible.length);
  els.queueDone.textContent = String(state.photos.filter((photo) => photo.status === "done").length);
  els.queueTodo.textContent = String(
    state.photos.filter((photo) => photo.confirmed && photo.status !== "done").length
  );
  els.queueFailed.textContent = String(state.photos.filter((photo) => photo.status === "error").length);

  els.emptyState.classList.toggle("hidden", state.photos.length > 0);
  els.gallery.classList.toggle("compare", state.workspace.view === "compare");

  document.querySelectorAll(".tab").forEach((button) => {
    button.classList.toggle("active", button.dataset.view === state.workspace.view);
  });

  renderGallery(visible);
  renderActivePhoto(active);
  renderBatchControls();
  renderExportControls();
}

function renderGallery(photos) {
  els.gallery.innerHTML = "";
  const fragment = document.createDocumentFragment();

  for (const photo of photos) {
    const card = els.template.content.firstElementChild.cloneNode(true);
    card.classList.toggle("active", photo.id === state.workspace.activeId);
    card.classList.toggle("picked", photo.picked);
    card.classList.toggle("portrait", isPortraitPhoto(photo));
    card.dataset.id = photo.id;

    const image = card.querySelector("img");
    const previewUrl = getPreviewUrl(photo);
    image.src = previewUrl;
    image.alt = photo.name;
    card.querySelector(".photo-image-button").style.backgroundImage = `url("${cssUrl(previewUrl)}")`;

    const selectPhoto = () => {
      state.workspace.activeId = photo.id;
      scheduleWorkspaceSave();
      render();
    };

    card.querySelector(".photo-image-button").addEventListener("click", selectPhoto);
    card.querySelector(".photo-compare-button").addEventListener("click", selectPhoto);

    card.querySelector(".zoom-chip").addEventListener("click", (event) => {
      event.stopPropagation();
      openLightbox(photo.id, "preview");
    });

    const compareOriginal = card.querySelector(".compare-original");
    const compareEdited = card.querySelector(".compare-edited");
    compareOriginal.src = getOriginalUrl(photo);
    compareOriginal.alt = `原片：${photo.name}`;
    compareEdited.src = photo.editedBlob ? getEditedUrl(photo) : getOriginalUrl(photo);
    compareEdited.alt = photo.editedBlob ? `修后：${photo.name}` : `未修：${photo.name}`;
    card.classList.toggle("has-edited", Boolean(photo.editedBlob));

    card.querySelector(".photo-name").textContent = photo.name;

    const pickButton = card.querySelector(".pick-button");
    pickButton.textContent = photo.picked ? "已选" : "选择";
    pickButton.addEventListener("click", () => togglePick(photo.id));

    const subline = card.querySelector(".photo-subline");
    subline.textContent = buildPhotoSubline(photo);
    subline.classList.toggle("error", photo.status === "error");

    const ratingRow = card.querySelector(".rating-row");
    for (let rating = 1; rating <= 5; rating += 1) {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "star-button";
      button.textContent = "★";
      button.classList.toggle("active", rating <= photo.rating);
      button.title = `${rating} 星`;
      button.addEventListener("click", () => setRating(photo.id, rating));
      ratingRow.append(button);
    }

    fragment.append(card);
  }

  els.gallery.append(fragment);
}

function renderActivePhoto(photo) {
  els.selectedPreview.innerHTML = "";

  if (!photo) {
    els.selectedPreview.innerHTML = '<div class="preview-empty">选择一张照片</div>';
    els.activePhotoName.textContent = "未选择照片";
    els.retouchBtn.disabled = true;
    els.downloadBtn.disabled = true;
    els.resultPanel.classList.add("hidden");
    els.resultImage.removeAttribute("src");
    renderRequestMeta(null);
    return;
  }

  if (photo.status === "done" && photo.editedBlob) {
    els.selectedPreview.classList.add("has-comparison");
    els.selectedPreview.append(
      createPreviewPane(photo, "原片", "original"),
      createPreviewPane(photo, "修后", "edited")
    );
  } else {
    els.selectedPreview.classList.remove("has-comparison");
    els.selectedPreview.append(createPreviewPane(photo, "原片", "original"));
  }
  els.activePhotoName.textContent = photo.relativePath || photo.name;
  els.retouchBtn.disabled = false;
  els.downloadBtn.disabled = photo.status !== "done" || !photo.editedBlob;

  els.resultPanel.classList.add("hidden");
  els.resultImage.removeAttribute("src");
  renderRequestMeta(photo);
}

function createPreviewPane(photo, label, variant) {
  const button = document.createElement("button");
  button.type = "button";
  button.className = "preview-pane";
  button.classList.toggle("portrait", isPortraitPhoto(photo));
  button.addEventListener("click", () => openLightbox(photo.id, variant));

  const image = document.createElement("img");
  image.src = variant === "edited" ? getEditedUrl(photo) : getOriginalUrl(photo);
  image.alt = `${label}：${photo.name}`;

  const badge = document.createElement("span");
  badge.className = "preview-badge";
  badge.textContent = label;

  button.append(image, badge);
  return button;
}

function renderBatchControls() {
  const hasConfirmedTodo = state.photos.some((photo) => photo.confirmed && photo.status !== "done");
  const hasPicked = state.photos.some((photo) => photo.picked);
  const promptReady = Boolean(state.workspace.prompt.trim());
  const activeCount = state.batch.activeIds.length;

  els.batchRetouchBtn.disabled = state.batch.running || !hasConfirmedTodo || !promptReady;
  els.resumeBtn.disabled = state.batch.running || !hasConfirmedTodo || !promptReady;
  els.retouchBtn.disabled = state.batch.running || !getActivePhoto();
  els.stopBatchBtn.classList.toggle("hidden", !state.batch.running);

  if (state.batch.running) {
    const done = state.photos.filter((photo) => photo.status === "done").length;
    const todo = state.photos.filter((photo) => photo.confirmed && photo.status !== "done").length;
    const waiting = state.photos.filter((photo) => photo.status === "queued").length;
    setStatus(
      `后台修片中：${activeCount} 张处理中，${waiting} 张等待，已完成 ${done} 张，剩余 ${todo} 张。`,
      false
    );
  } else if (!hasConfirmedTodo && hasPicked) {
    setStatus("请先确认选片，再开始批量修片。", false);
  }
}

function renderExportControls() {
  const doneCount = state.photos.filter((photo) => photo.status === "done").length;
  els.exportBtn.disabled = state.batch.running || doneCount === 0;
}

function buildPhotoSubline(photo) {
  const parts = [];
  if (photo.relativePath && photo.relativePath !== photo.name) {
    parts.push(photo.relativePath);
  }
  parts.push(statusLabel(photo));
  if (photo.rating > 0) {
    parts.push(`${photo.rating}★`);
  }
  return parts.join(" · ");
}

function statusLabel(photo) {
  if (photo.status === "done") return "已修";
  if (photo.status === "processing") return "处理中";
  if (photo.status === "queued") return "待修";
  if (photo.status === "error") return photo.errorMessage ? `失败：${photo.errorMessage}` : "失败";
  if (photo.status === "idle" && photo.confirmed) return "已确认";
  if (photo.confirmed) return "已确认";
  if (photo.picked) return "已选";
  return "未选";
}

function getVisiblePhotos() {
  const search = state.workspace.filters.search;
  const minRating = state.workspace.filters.rating;
  const status = state.workspace.filters.status;

  const filtered = state.photos.filter((photo) => {
    if (search && !`${photo.name} ${photo.relativePath || ""}`.toLowerCase().includes(search)) {
      return false;
    }
    if (photo.rating < minRating) return false;
    if (status === "picked" && !photo.picked) return false;
    if (status === "confirmed" && !photo.confirmed) return false;
    if (status === "unpicked" && photo.picked) return false;
    if (status === "queued" && photo.status !== "queued") return false;
    if (status === "processing" && photo.status !== "processing") return false;
    if (status === "edited" && photo.status !== "done") return false;
    if (status === "error" && photo.status !== "error") return false;
    return true;
  });

  return filtered.sort((a, b) => {
    if (state.workspace.filters.sort === "rating") {
      return b.rating - a.rating || b.createdAt - a.createdAt;
    }
    if (state.workspace.filters.sort === "name") {
      return `${a.relativePath || a.name}`.localeCompare(`${b.relativePath || b.name}`, "zh-CN");
    }
    return b.createdAt - a.createdAt;
  });
}

function getActivePhoto() {
  return state.photos.find((photo) => photo.id === state.workspace.activeId) || state.photos[0] || null;
}

function isPortraitPhoto(photo) {
  return Number(photo?.height || 0) > Number(photo?.width || 0);
}

function openLightbox(photoId, variant = "preview") {
  const photo = state.photos.find((item) => item.id === photoId);
  if (!photo) return;

  state.lightbox.open = true;
  state.lightbox.photoId = photoId;
  state.lightbox.variant = variant;
  state.workspace.activeId = photoId;
  scheduleWorkspaceSave();
  renderLightbox();
  render();
}

function closeLightbox() {
  state.lightbox.open = false;
  state.lightbox.photoId = "";
  els.lightbox.classList.add("hidden");
  els.lightboxImage.removeAttribute("src");
}

function stepLightbox(direction) {
  if (!state.lightbox.open) return;
  const visible = getVisiblePhotos();
  if (!visible.length) return;
  const currentIndex = Math.max(
    0,
    visible.findIndex((photo) => photo.id === state.lightbox.photoId)
  );
  const nextIndex = (currentIndex + direction + visible.length) % visible.length;
  state.lightbox.photoId = visible[nextIndex].id;
  state.workspace.activeId = state.lightbox.photoId;
  scheduleWorkspaceSave();
  renderLightbox();
  render();
}

function renderLightbox() {
  if (!state.lightbox.open) return;
  const photo = state.photos.find((item) => item.id === state.lightbox.photoId);
  if (!photo) {
    closeLightbox();
    return;
  }

  const variant =
    state.lightbox.variant === "edited" && photo.editedBlob
      ? "edited"
      : state.lightbox.variant === "original"
        ? "original"
        : "preview";
  const imageUrl = variant === "edited" ? getEditedUrl(photo) : getPreviewUrl(photo, variant === "original");
  const variantLabel = variant === "edited" ? "修后" : variant === "original" ? "原片" : "预览";

  els.lightboxImage.src = imageUrl;
  els.lightboxImage.alt = `${variantLabel}：${photo.name}`;
  els.lightboxTitle.textContent = `${variantLabel} · ${photo.relativePath || photo.name}`;
  els.lightbox.classList.remove("hidden");
}

function togglePick(id) {
  const photo = state.photos.find((item) => item.id === id);
  if (!photo) return;
  updatePhoto(id, {
    picked: !photo.picked,
    confirmed: photo.picked ? false : photo.confirmed,
    status: photo.picked && photo.status !== "done" ? "idle" : photo.status,
    errorMessage: photo.picked ? "" : photo.errorMessage
  });
}

function setRating(id, rating) {
  updatePhoto(id, { rating });
}

function updatePhoto(id, patch) {
  let changed = false;
  state.photos = state.photos.map((photo) => {
    if (photo.id !== id) return photo;
    changed = true;
    if (patch.editedBlob !== undefined) {
      revokeBlobUrl(photo.id, "edited", photo.editedVersion || 0);
    }
    if (patch.originalBlob !== undefined) {
      revokeBlobUrl(photo.id, "original", photo.originalVersion || 0);
    }
    return { ...photo, ...patch };
  });
  if (changed) {
    schedulePhotosSave();
    render();
  }
}

function updateBatchActive(photoId, isActive) {
  const activeIds = new Set(state.batch.activeIds);
  if (isActive) {
    activeIds.add(photoId);
  } else {
    activeIds.delete(photoId);
  }
  state.batch.activeIds = Array.from(activeIds);
}

async function confirmPickedPhotos() {
  const changedIds = [];
  const updated = state.photos.map((photo) => {
    if (!photo.picked) return photo;
    if (photo.confirmed && photo.status !== "error" && photo.status !== "queued" && photo.status !== "idle") {
      return photo;
    }
    changedIds.push(photo.id);
    return {
      ...photo,
      confirmed: true,
      status: photo.status === "done" ? "done" : "queued",
      errorMessage: photo.status === "done" ? photo.errorMessage : ""
    };
  });

  if (!changedIds.length) return 0;
  state.photos = updated;
  await persistAllPhotos();
  render();
  return changedIds.length;
}

async function startBatchRetouch({ resumeOnly = false } = {}) {
  if (state.batch.running) return;

  const queue = state.photos.filter((photo) => photo.confirmed && photo.status !== "done");
  if (!queue.length) {
    setStatus(
      state.photos.some((photo) => photo.picked)
        ? "请先确认选片，再开始批量修片。"
        : "没有可处理的照片。",
      false
    );
    return;
  }

  if (resumeOnly) {
    const actionable = queue.filter((photo) => photo.status !== "done");
    if (!actionable.length) {
      setStatus("没有未完成的任务。", false);
      return;
    }
  }

  const prompt = state.workspace.prompt.trim();
  if (!prompt) {
    setStatus("请输入统一修片提示词。", true);
    return;
  }

  state.batch.running = true;
  state.batch.stopRequested = false;
  state.batch.currentPhotoId = "";
  state.batch.activeIds = [];
  batchAbortController = new AbortController();
  activeBatchJobId = "";
  render();

  const concurrency = clampConcurrency(state.workspace.retouchOptions.concurrency);
  setStatus(`开始批量修片，并发 ${concurrency}。`, false);

  let batchError = null;
  try {
    await runServerBatchRetouch(queue, {
      prompt,
      concurrency,
      signal: batchAbortController.signal
    });
  } catch (error) {
    batchError = error;
    if (!state.batch.stopRequested) {
      markActiveBatchAsQueued(error.message || "批量任务中断，可继续未完成任务");
    }
  } finally {
    const wasStopped = state.batch.stopRequested;
    state.batch.running = false;
    state.batch.currentPhotoId = "";
    state.batch.activeIds = [];
    batchAbortController = null;
    activeBatchJobId = "";
    closeBatchEventSource();
    scheduleWorkspaceSave();
    render();
    if (batchError && !wasStopped) {
      setStatus(`批量修片中断：${batchError.message || "未知错误"}，可继续未完成任务。`, true);
    } else if (wasStopped) {
      setStatus("批量任务已停止，未完成的照片保持待修状态。", false);
    } else if (state.photos.some((photo) => photo.confirmed && photo.status === "error")) {
      setStatus("批量修片结束，部分照片失败，可继续未完成任务。", true);
    } else {
      setStatus("批量修片已完成。", false);
    }
    state.batch.stopRequested = false;
  }
}

async function runServerBatchRetouch(queue, options) {
  markBatchQueued(queue);

  const chunkSize = getBatchChunkSize(options.concurrency);
  for (let index = 0; index < queue.length; index += chunkSize) {
    if (options.signal.aborted || state.batch.stopRequested) return;
    const chunk = queue.slice(index, index + chunkSize);
    setStatus(
      `提交批量任务：${index + 1}-${Math.min(index + chunk.length, queue.length)}/${queue.length}`,
      false
    );
    await runServerBatchRetouchChunk(chunk, {
      ...options,
      offset: index,
      total: queue.length
    });
  }
}

async function runServerBatchRetouchChunk(queue, options) {
  const response = await fetch("/api/retouch/batch", {
    method: "POST",
    body: await buildBatchRetouchForm(queue, options),
    signal: options.signal
  });
  const payload = await response.json();
  if (!response.ok) {
    throw new Error(payload.error || "批量修片请求失败");
  }

  activeBatchJobId = payload.id || "";
  applyBatchSnapshot(payload);
  if (!activeBatchJobId) return;

  await listenToBatchJob(activeBatchJobId, options.signal);
}

function markBatchQueued(queue) {
  const queueIds = new Set(queue.map((photo) => photo.id));
  state.photos = state.photos.map((photo) => {
    if (!queueIds.has(photo.id)) return photo;
    return {
      ...photo,
      status: "queued",
      confirmed: true,
      picked: true,
      errorMessage: "",
      processingStartedAt: 0
    };
  });
  schedulePhotosSave();
  render();
}

function markActiveBatchAsQueued(message) {
  const activeIds = new Set(state.batch.activeIds);
  state.photos = state.photos.map((photo) => {
    if (!photo.confirmed || photo.status === "done") return photo;
    if (photo.status !== "processing" && !activeIds.has(photo.id)) return photo;
    return {
      ...photo,
      status: "queued",
      confirmed: true,
      picked: true,
      errorMessage: message,
      processingStartedAt: 0
    };
  });
  schedulePhotosSave();
  render();
}

async function buildBatchRetouchForm(queue, options) {
  const settings = state.workspace.settings;
  const apiMode = normalizeApiMode(settings.apiMode);
  const form = new FormData();
  form.set("prompt", options.prompt);
  form.set("size", state.workspace.retouchOptions.size);
  form.set("quality", state.workspace.retouchOptions.quality);
  form.set("output_format", state.workspace.retouchOptions.outputFormat);
  form.set("background", "auto");
  form.set("api_mode", apiMode);
  form.set("codex_cli", settings.codexCli ? "1" : "0");
  form.set("base_url", settings.baseUrl);
  form.set("api_key", settings.apiKey);
  form.set("model", settings.model || defaultModelForMode(apiMode));
  form.set("concurrency", String(options.concurrency));

  let prepared = 0;
  for (const photo of queue) {
    const absoluteIndex =
      Number.isFinite(options.offset) && Number.isFinite(options.total)
        ? `${options.offset + prepared + 1}/${options.total}`
        : `${prepared + 1}/${queue.length}`;
    setStatus(`正在准备上传：${absoluteIndex} ${photo.relativePath || photo.name}`, false);
    const uploadBlob = await prepareUploadBlob(photo.originalBlob, {
      inputMaxSide: state.workspace.retouchOptions.inputMaxSide,
      mimeType: "image/jpeg",
      quality: SMART_UPLOAD_JPEG_QUALITY
    });
    form.append("id", photo.id);
    form.append("item_size", resolveOutputSizeForPhoto(photo));
    form.append("image_name", replaceExtension(photo.name, "jpg"));
    if (apiMode === "responses") {
      form.append("image_data_url", await blobToDataUrl(uploadBlob));
    } else {
      form.append("image", buildUploadFile(photo, uploadBlob));
    }
    prepared += 1;
  }

  return form;
}

function listenToBatchJob(jobId, signal) {
  return new Promise((resolve, reject) => {
    let settled = false;
    let reconnectTimer = null;
    let reconnectAttempts = 0;
    closeBatchEventSource();

    const settle = (callback, value) => {
      if (settled) return;
      settled = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      closeBatchEventSource();
      callback(value);
    };

    const handleMessage = (event) => {
      reconnectAttempts = 0;
      const snapshot = JSON.parse(event.data);
      applyBatchSnapshot(snapshot);
      if (snapshot.state === "done") {
        settle(resolve);
      } else if (snapshot.state === "cancelled") {
        settle(resolve);
      } else if (snapshot.state === "error") {
        settle(resolve);
      }
    };

    const connect = () => {
      if (settled || signal.aborted || state.batch.stopRequested) return;
      closeBatchEventSource();
      batchEventSource = new EventSource(`/api/retouch/batch/${encodeURIComponent(jobId)}?stream=1`);
      batchEventSource.addEventListener("snapshot", handleMessage);
      batchEventSource.addEventListener("update", handleMessage);
      batchEventSource.onerror = handleStreamError;
    };

    const handleStreamError = async () => {
      closeBatchEventSource();
      if (reconnectTimer) return;
      if (!state.batch.stopRequested && !signal.aborted) {
        try {
          const snapshot = await fetchBatchSnapshot(jobId);
          applyBatchSnapshot(snapshot);
          if (snapshot.state !== "running") {
            settle(resolve);
            return;
          }
          reconnectAttempts += 1;
          const delayMs = Math.min(5000, 500 * 2 ** Math.min(reconnectAttempts, 4));
          reconnectTimer = setTimeout(() => {
            reconnectTimer = null;
            connect();
          }, delayMs);
        } catch {
          reconnectAttempts += 1;
          if (reconnectAttempts >= 8) {
            settle(reject, new Error("批量状态连接中断"));
            return;
          }
          const delayMs = Math.min(8000, 500 * 2 ** Math.min(reconnectAttempts, 4));
          reconnectTimer = setTimeout(() => {
            reconnectTimer = null;
            connect();
          }, delayMs);
        }
      }
    };

    connect();
    signal.addEventListener(
      "abort",
      () => {
        settle(resolve);
      },
      { once: true }
    );
  });
}

async function fetchBatchSnapshot(jobId) {
  const response = await fetch(`/api/retouch/batch/${encodeURIComponent(jobId)}`);
  const payload = await response.json();
  if (!response.ok) {
    throw new Error(payload.error || "无法读取批量状态");
  }
  return payload;
}

function closeBatchEventSource() {
  if (!batchEventSource) return;
  batchEventSource.close();
  batchEventSource = null;
}

function applyBatchSnapshot(snapshot) {
  if (!snapshot) return;
  state.batch.activeIds = snapshot.currentIds || [];
  state.batch.currentPhotoId = state.batch.activeIds[0] || "";

  const items = new Map((snapshot.items || []).map((item) => [item.id, item]));
  if (snapshot.item) {
    items.set(snapshot.item.id, snapshot.item);
  }
  if (!items.size) {
    render();
    return;
  }

  state.photos = state.photos.map((photo) => {
    const item = items.get(photo.id);
    return item ? mergeBatchItemIntoPhoto(photo, item) : photo;
  });
  schedulePhotosSave();
  render();
}

function mergeBatchItemIntoPhoto(photo, item) {
  if (item.state === "processing") {
    return {
      ...photo,
      status: "processing",
      confirmed: true,
      picked: true,
      errorMessage: item.error || "",
      processingStartedAt: item.startedAt || photo.processingStartedAt || Date.now()
    };
  }

  if (item.state === "queued") {
    return {
      ...photo,
      status: "queued",
      confirmed: true,
      picked: true,
      errorMessage: item.error || "",
      processingStartedAt: 0
    };
  }

  if (item.state === "done" && item.result?.image) {
    if (photo.status === "done" && photo.editedBlob && photo.finishedAt === item.finishedAt) {
      return {
        ...photo,
        lastRetouchStatus: item.status || photo.lastRetouchStatus || null
      };
    }
    const blob = dataUrlToBlob(item.result.image, item.result.mimeType);
    return {
      ...photo,
      status: "done",
      confirmed: true,
      picked: true,
      editedBlob: blob,
      editedMimeType: item.result.mimeType || blob.type || "image/jpeg",
      editedVersion: (photo.editedVersion || 0) + 1,
      revisedPrompt: item.result.revisedPrompt || state.workspace.prompt,
      requestSummary: item.result.requestSummary || item.status?.requestSummary || null,
      actualParams: item.result.actualParams || item.status?.actualParams || null,
      lastRetouchStatus: item.status || null,
      errorMessage: "",
      processingStartedAt: 0,
      finishedAt: item.finishedAt || Date.now()
    };
  }

  if (item.state === "error") {
    return {
      ...photo,
      status: "error",
      confirmed: true,
      picked: true,
      errorMessage: item.error || "修片失败",
      lastRetouchStatus: item.status || photo.lastRetouchStatus || null,
      processingStartedAt: 0
    };
  }

  if (item.state === "cancelled") {
    return {
      ...photo,
      status: photo.status === "done" ? "done" : "queued",
      confirmed: true,
      picked: true,
      errorMessage: item.error || "已暂停，等待继续",
      processingStartedAt: 0
    };
  }

  return photo;
}

function stopBatchRetouch() {
  if (!state.batch.running) return;
  state.batch.stopRequested = true;
  if (batchAbortController) {
    batchAbortController.abort();
  }
  if (activeBatchJobId) {
    fetch(`/api/retouch/batch/${encodeURIComponent(activeBatchJobId)}`, { method: "DELETE" }).catch(() => {});
  }
  closeBatchEventSource();
}

async function retouchPhotoById(photoId, options = {}) {
  const photo = state.photos.find((item) => item.id === photoId);
  if (!photo) return;
  if (photo.status === "done" && options.batch) return photo;

  const prompt = options.prompt || state.workspace.prompt.trim();
  if (!prompt) {
    setStatus("请输入修片提示词。", true);
    return;
  }

  const current = {
    ...photo,
    status: "processing",
    confirmed: true,
    picked: true,
    errorMessage: "",
    processingStartedAt: Date.now()
  };
  state.batch.currentPhotoId = photoId;
  if (options.batch) {
    updateBatchActive(photoId, true);
  }
  state.workspace.activeId = photoId;
  scheduleWorkspaceSave();
  replacePhoto(current);
  if (!options.batch) {
    setStatus(`正在修片：${photo.relativePath || photo.name}`, false);
  }

  try {
    const result = await requestRetouch(current, prompt, options.signal);
    const next = {
      ...current,
      status: "done",
      confirmed: true,
      picked: true,
      editedBlob: result.blob,
      editedMimeType: result.mimeType,
      editedVersion: (photo.editedVersion || 0) + 1,
      revisedPrompt: result.revisedPrompt || prompt,
      requestSummary: result.requestSummary,
      actualParams: result.actualParams,
      lastRetouchStatus: result.statusPayload,
      errorMessage: "",
      processingStartedAt: 0,
      finishedAt: Date.now()
    };
    replacePhoto(next);
    setStatus(`修片完成：${photo.relativePath || photo.name}`, false);
    return next;
  } catch (error) {
    if (error.name === "AbortError" || options.signal?.aborted || state.batch.stopRequested) {
      const queued = {
        ...photo,
        status: "queued",
        confirmed: true,
        picked: true,
        errorMessage: "已暂停，等待继续",
        processingStartedAt: 0
      };
      replacePhoto(queued);
      if (!options.batch) {
        setStatus("修片已暂停。", false);
      }
      return null;
    }

    const shouldRetryLater = error.httpStatus === 429;
    if (shouldRetryLater && options.batch) {
      const queued = {
        ...current,
        status: "queued",
        confirmed: true,
        picked: true,
        errorMessage: "接口忙，后台等待后继续",
        processingStartedAt: 0
      };
      replacePhoto(queued);
      return {
        retryable: true,
        retryAfterMs: error.retryAfterMs || 0
      };
    }

    const failed = {
      ...(shouldRetryLater ? photo : current),
      status: "error",
      confirmed: true,
      picked: true,
      errorMessage: shouldRetryLater ? "接口忙，稍后继续" : error.message || "修片失败",
      processingStartedAt: 0
    };
    replacePhoto(failed);
    if (!options.batch) {
      setStatus(`修片失败：${error.message || "未知错误"}`, true);
    }
    return null;
  } finally {
    if (options.batch) {
      updateBatchActive(photoId, false);
    }
    state.batch.currentPhotoId = "";
    scheduleWorkspaceSave();
    render();
  }
}

async function requestRetouch(photo, prompt, signal) {
  const settings = state.workspace.settings;
  const apiMode = normalizeApiMode(settings.apiMode);
  const uploadBlob = await prepareUploadBlob(photo.originalBlob, {
    inputMaxSide: state.workspace.retouchOptions.inputMaxSide,
    mimeType: "image/jpeg",
    quality: SMART_UPLOAD_JPEG_QUALITY
  });
  const uploadName = replaceExtension(photo.name, "jpg");
  setStatus(
    `正在请求接口：${photo.relativePath || photo.name}，上传 ${formatBytes(uploadBlob.size)} / 原图 ${formatBytes(photo.originalBlob.size)}`,
    false
  );

  const form = new FormData();
  form.set("image_name", uploadName);
  form.set("prompt", prompt);
  form.set("size", resolveOutputSizeForPhoto(photo));
  form.set("quality", state.workspace.retouchOptions.quality);
  form.set("output_format", state.workspace.retouchOptions.outputFormat);
  form.set("background", "auto");
  form.set("api_mode", apiMode);
  form.set("codex_cli", settings.codexCli ? "1" : "0");
  form.set("base_url", settings.baseUrl);
  form.set("api_key", settings.apiKey);
  form.set("model", settings.model || defaultModelForMode(apiMode));
  if (apiMode === "responses") {
    form.set("image_data_url", await blobToDataUrl(uploadBlob));
  } else {
    form.set("image", buildUploadFile(photo, uploadBlob, uploadName));
  }

  const response = await fetch("/api/retouch", {
    method: "POST",
    body: form,
    signal
  });
  const payload = await response.json();
  renderApiStatus(payload.status || null, !response.ok);

  if (!response.ok) {
    const error = new Error(payload.error || "修片请求失败");
    error.httpStatus = response.status;
    error.statusPayload = payload.status || null;
    error.retryAfterMs = parseRetryAfter(response.headers.get("retry-after"));
    throw error;
  }

  const blob = await toBlob(payload.image, payload.mimeType);
  return {
    blob,
    mimeType: payload.mimeType || blob.type || "image/jpeg",
    revisedPrompt: payload.revisedPrompt || "",
    requestSummary: payload.requestSummary || payload.status?.requestSummary || null,
    actualParams: payload.actualParams || payload.status?.actualParams || null,
    statusPayload: payload.status || null
  };
}

async function refreshApiStatus() {
  try {
    const response = await fetch("/api/retouch/status");
    if (!response.ok) return;
    renderApiStatus(await response.json(), false);
  } catch {
    // Status is diagnostic only; the retouch flow can still run.
  }
}

function renderRequestMeta(photo) {
  if (!els.requestMeta) return;
  if (!photo?.requestSummary && !photo?.lastRetouchStatus) {
    els.requestMeta.classList.add("hidden");
    els.requestMeta.textContent = "";
    return;
  }

  const summary = photo.requestSummary || photo.lastRetouchStatus?.requestSummary || {};
  const status = photo.lastRetouchStatus || {};
  const actual = photo.actualParams || status.actualParams || null;
  const lines = [
    `接口：${summary.apiMode || status.apiMode || "-"}`,
    `端点：${summary.endpoint || shortEndpoint(status.apiUrl) || "-"}`,
    `模型：${summary.model || status.model || "-"}`,
    `参数：${buildOptionSummary(summary)}`,
    `耗时：${status.durationMs ? `${status.durationMs}ms` : "-"}`
  ];
  if (status.attempt || status.maxAttempts) {
    lines.push(`重试：${status.attempt || 1}/${status.maxAttempts || 1}`);
  }
  if (actual) {
    lines.push(`实际：${buildActualParamSummary(actual)}`);
  }

  els.requestMeta.innerHTML = lines.map((line) => `<div>${escapeHtml(line)}</div>`).join("");
  els.requestMeta.classList.remove("hidden");
}

function renderApiStatus(status, isError = false) {
  if (!els.apiStatus || !status || status.state === "idle") {
    if (els.apiStatus) els.apiStatus.textContent = "尚未发起修图请求";
    return;
  }

  const stateText =
    status.state === "ok"
      ? "接口已调通"
      : status.state === "requesting"
        ? "正在请求接口"
        : "接口失败";
  const httpText = status.httpStatus ? `HTTP ${status.httpStatus}` : "等待响应";
  const timeText = status.durationMs ? `${status.durationMs}ms` : "";
  const modeText = status.apiMode ? status.apiMode : "";
  const urlText = status.apiUrl ? status.apiUrl.replace(/^https?:\/\//, "") : "";
  const attemptText =
    status.attempt || status.maxAttempts ? ` · 尝试 ${status.attempt || 1}/${status.maxAttempts || 1}` : "";
  const errorText = status.error ? `；${status.error}` : "";

  els.apiStatus.textContent = `${stateText} · ${httpText}${timeText ? ` · ${timeText}` : ""}${attemptText}${modeText ? ` · ${modeText}` : ""}${urlText ? ` · ${urlText}` : ""}${errorText}`;
  els.apiStatus.classList.toggle("error", isError || status.state === "error");
  els.apiStatus.classList.toggle("ok", status.state === "ok");
}

async function exportCompletedPhotos() {
  const photos = state.photos.filter((photo) => photo.status === "done" && photo.editedBlob);
  if (!photos.length) {
    setStatus("没有可以导出的修片结果。", false);
    return;
  }

  const folderHandle = await ensureExportDirectory();
  if (!folderHandle) {
    await exportViaDownload(photos);
    return;
  }

  setStatus(`正在导出到 ${state.workspace.exportFolderName || "指定文件夹"}...`, false);

  try {
    for (const photo of photos) {
      await exportPhotoToDirectory(photo, folderHandle);
      updatePhoto(photo.id, {
        exportedAt: Date.now()
      });
    }
    setStatus(`已导出 ${photos.length} 张照片。`, false);
  } catch (error) {
    setStatus(error.message || "导出失败", true);
  }
}

async function exportViaDownload(photos) {
  setStatus("当前浏览器不支持文件夹写入，正在改为逐张下载。", false);
  for (const photo of photos) {
    downloadBlob(photo.editedBlob, buildExportName(photo, photo.editedMimeType));
    await delay(120);
  }
}

async function chooseExportFolder() {
  if (!("showDirectoryPicker" in window)) {
    setStatus("当前浏览器不支持选择导出文件夹。", false);
    return;
  }

  try {
    const handle = await window.showDirectoryPicker({ mode: "readwrite" });
    state.workspace.exportDirHandle = handle;
    state.workspace.exportFolderName = handle.name || "已选择文件夹";
    scheduleWorkspaceSave();
    refreshExportFolderLabel();
    setStatus(`已选择导出文件夹：${state.workspace.exportFolderName}`, false);
  } catch (error) {
    if (error.name !== "AbortError") {
      setStatus(error.message || "未能选择导出文件夹", true);
    }
  }
}

async function ensureExportDirectory() {
  if (!("showDirectoryPicker" in window)) return null;

  let handle = state.workspace.exportDirHandle;
  if (!handle) {
    await chooseExportFolder();
    handle = state.workspace.exportDirHandle;
  }
  if (!handle) return null;

  const permission = await handle.queryPermission({ mode: "readwrite" });
  if (permission === "granted") return handle;
  const requested = await handle.requestPermission({ mode: "readwrite" });
  return requested === "granted" ? handle : null;
}

async function exportPhotoToDirectory(photo, rootHandle) {
  const parts = (photo.relativePath || photo.name).split("/").filter(Boolean);
  const fileName = buildExportName(photo, photo.editedMimeType);
  parts.pop();
  let current = rootHandle;

  for (const part of parts) {
    current = await current.getDirectoryHandle(part, { create: true });
  }

  const fileHandle = await current.getFileHandle(fileName, { create: true });
  const writable = await fileHandle.createWritable();
  await writable.write(photo.editedBlob);
  await writable.close();
}

function buildExportName(photo, mimeType) {
  const baseName = stripExtension((photo.relativePath || photo.name).split("/").pop() || photo.name);
  return `${baseName}-retouched.${extensionFromMime(mimeType || photo.editedMimeType || "image/jpeg")}`;
}

async function downloadActiveResult() {
  const photo = getActivePhoto();
  if (!photo?.editedBlob) return;
  downloadBlob(photo.editedBlob, buildExportName(photo, photo.editedMimeType));
}

function downloadBlob(blob, fileName) {
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = fileName;
  document.body.append(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1500);
}

async function clearWorkspace() {
  if (!state.photos.length) return;
  const confirmed = window.confirm("确定清空当前项目？这会删除本地保存的照片、评分、状态和修片结果。");
  if (!confirmed) return;

  revokeAllUrls();
  state.photos = [];
  state.workspace = structuredClone(DEFAULT_WORKSPACE);
  syncFormsFromState();
  await clearDatabase();
  await persistWorkspace();
  render();
  refreshExportFolderLabel();
  setStatus("已清空当前项目。", false);
}

async function saveApiSettings() {
  const selectedApiMode = normalizeApiMode(els.apiModeSelect.value);
  const apiMode =
    selectedApiMode === "responses" && !state.server.enableResponsesApiMode ? "images" : selectedApiMode;
  state.workspace.settings = {
    apiMode,
    baseUrl: els.baseUrlInput.value.trim().replace(/\/+$/, ""),
    apiKey: els.apiKeyInput.value.trim(),
    model: els.modelInput.value.trim() || defaultModelForMode(apiMode),
    codexCli: els.codexCliInput.checked
  };
  syncFormsFromState();
  await persistWorkspace();
  setStatus("API 设置已保存。", false);
}

async function importFiles(files, { fromFolder = false } = {}) {
  const images = files
    .filter((file) => file.type.startsWith("image/"))
    .sort((a, b) => {
      const left = a.webkitRelativePath || a.name;
      const right = b.webkitRelativePath || b.name;
      return left.localeCompare(right, "zh-CN");
    });

  if (!images.length) {
    setStatus(fromFolder ? "所选文件夹里没有可导入的图片。" : "没有可导入的图片。", false);
    return;
  }

  const existing = new Set(state.photos.map((photo) => photo.sourceKey));
  let order = nextOrder();
  const added = [];

  for (const file of images) {
    const relativePath = file.webkitRelativePath || file.name;
    const sourceKey = `${relativePath}|${file.size}|${file.lastModified}`;
    if (existing.has(sourceKey)) continue;
    const dimensions = await readImageDimensions(file);

    const photo = {
      id: crypto.randomUUID(),
      sourceKey,
      name: file.name,
      relativePath,
      createdAt: Date.now(),
      order,
      rating: 0,
      picked: false,
      confirmed: false,
      status: "idle",
      errorMessage: "",
      originalBlob: file.slice(0, file.size, file.type || "image/jpeg"),
      originalMimeType: file.type || "image/jpeg",
      width: dimensions.width,
      height: dimensions.height,
      originalVersion: 1,
      editedBlob: null,
      editedMimeType: "",
      editedVersion: 0,
      revisedPrompt: "",
      requestSummary: null,
      actualParams: null,
      lastRetouchStatus: null,
      exportedAt: 0,
      processingStartedAt: 0,
      finishedAt: 0
    };
    added.push(photo);
    existing.add(sourceKey);
    order += 1;
  }

  if (!added.length) {
    setStatus("这些照片已经导入过了。", false);
    return;
  }

  state.photos = [...added, ...state.photos];
  if (!state.workspace.activeId) {
    state.workspace.activeId = added[0].id;
  }
  await persistPhotos(added);
  await persistWorkspace();
  render();
  setStatus(`已导入 ${added.length} 张照片。`, false);
}

function nextOrder() {
  return state.photos.reduce((max, photo) => Math.max(max, photo.order || 0), 0) + 1;
}

function replacePhoto(next) {
  state.photos = state.photos.map((photo) => (photo.id === next.id ? next : photo));
  schedulePhotosSave(next);
  render();
}

function getPreviewUrl(photo, preferOriginal = false) {
  if (!preferOriginal && photo.status === "done" && photo.editedBlob) {
    return getEditedUrl(photo);
  }
  return getOriginalUrl(photo);
}

function getOriginalUrl(photo) {
  return getCachedBlobUrl(photo.id, "original", photo.originalVersion || 1, photo.originalBlob);
}

function getEditedUrl(photo) {
  if (!photo.editedBlob) return getOriginalUrl(photo);
  return getCachedBlobUrl(photo.id, "edited", photo.editedVersion || 1, photo.editedBlob);
}

function getCachedBlobUrl(id, kind, version, blob) {
  if (!blob) return "";
  const key = `${id}:${kind}:${version}`;
  const cached = state.urls.get(key);
  if (cached) return cached;
  const url = URL.createObjectURL(blob);
  state.urls.set(key, url);
  return url;
}

function revokeBlobUrl(id, kind, version) {
  const key = `${id}:${kind}:${version}`;
  const url = state.urls.get(key);
  if (url) {
    URL.revokeObjectURL(url);
    state.urls.delete(key);
  }
}

function revokeAllUrls() {
  for (const url of state.urls.values()) {
    URL.revokeObjectURL(url);
  }
  state.urls.clear();
}

function stripExtension(name) {
  return name.replace(/\.[^.]+$/, "");
}

function replaceExtension(name, extension) {
  return `${stripExtension(name)}.${extension}`;
}

function extensionFromMime(mimeType) {
  if (mimeType === "image/png") return "png";
  if (mimeType === "image/webp") return "webp";
  return "jpg";
}

function normalizeApiMode(value) {
  return value === "responses" ? "responses" : "images";
}

function defaultModelForMode(apiMode) {
  return normalizeApiMode(apiMode) === "responses" ? "gpt-5.5" : "gpt-image-2";
}

function normalizeInputMaxSide(value) {
  if (value === "smart") return "smart";
  const number = Number(value);
  if (!Number.isFinite(number)) return DEFAULT_WORKSPACE.retouchOptions.inputMaxSide;
  return Math.max(0, Math.round(number));
}

function resolveOutputSizeForPhoto(photo) {
  const configuredSize = state.workspace.retouchOptions.size || "match";
  if (configuredSize !== "match") return configuredSize;

  const width = Number(photo?.width || 0);
  const height = Number(photo?.height || 0);
  if (!width || !height) return "auto";

  const ratio = width / height;
  if (ratio >= 1.12) return "1536x1024";
  if (ratio <= 0.9) return "1024x1536";
  return "1024x1024";
}

function clampConcurrency(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) return DEFAULT_WORKSPACE.retouchOptions.concurrency;
  return Math.min(getMaxClientConcurrency(), Math.max(1, Math.round(number)));
}

function clampServerConcurrency(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) return FALLBACK_MAX_RETOUCH_CONCURRENCY;
  return Math.min(MAX_CLIENT_CONCURRENCY, Math.max(1, Math.round(number)));
}

function getMaxClientConcurrency() {
  return clampServerConcurrency(state.server?.maxRetouchConcurrency || FALLBACK_MAX_RETOUCH_CONCURRENCY);
}

function getBatchChunkSize(concurrency) {
  return Math.max(
    1,
    Math.min(getMaxBatchChunkSize(), clampConcurrency(concurrency) * BATCH_CHUNK_MULTIPLIER)
  );
}

function getMaxBatchChunkSize() {
  const maxBatchItems = Number(state.server?.maxBatchItems || DEFAULT_MAX_BATCH_CHUNK_SIZE);
  return Math.max(1, Math.min(DEFAULT_MAX_BATCH_CHUNK_SIZE, Math.round(maxBatchItems)));
}

function shortEndpoint(apiUrl) {
  if (!apiUrl) return "";
  try {
    return new URL(apiUrl).pathname;
  } catch {
    return apiUrl;
  }
}

function buildOptionSummary(summary) {
  const parts = [];
  if (summary.size) parts.push(summary.size);
  if (summary.quality) parts.push(`quality=${summary.quality}`);
  if (summary.outputFormat) parts.push(`format=${summary.outputFormat}`);
  if (summary.background) parts.push(`bg=${summary.background}`);
  if (summary.codexCli) parts.push("codex-cli");
  return parts.join(" / ") || "-";
}

function buildActualParamSummary(actual) {
  return Object.entries(actual)
    .filter(([, value]) => value !== undefined && value !== null && value !== "")
    .map(([key, value]) => `${key}=${String(value)}`)
    .join(" / ");
}

function parseRetryAfter(value) {
  if (!value) return 0;
  const seconds = Number(value);
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : 0;
}

function escapeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function cssUrl(value) {
  return String(value).replaceAll("\\", "\\\\").replaceAll('"', '\\"');
}

async function prepareUploadBlob(blob, options) {
  const bitmap = await createImageBitmap(blob);
  try {
    const inputMaxSide = options.inputMaxSide ?? options.maxSide;
    const longestSide = Math.max(bitmap.width, bitmap.height);
    const isSmart = inputMaxSide === "smart";
    const maxSide = isSmart ? SMART_UPLOAD_MAX_SIDE : Number(inputMaxSide || 0);
    if (!isSmart && !maxSide) return blob;
    if (isSmart && blob.size <= SMART_UPLOAD_MAX_BYTES && longestSide <= SMART_UPLOAD_MAX_SIDE) {
      return blob;
    }

    const scale = Math.min(1, maxSide / Math.max(bitmap.width, bitmap.height));
    if (!isSmart && scale >= 1 && blob.type === options.mimeType) return blob;

    const width = Math.max(1, Math.round(bitmap.width * scale));
    const height = Math.max(1, Math.round(bitmap.height * scale));
    const canvas = document.createElement("canvas");
    canvas.width = width;
    canvas.height = height;
    const context = canvas.getContext("2d", { alpha: false });
    context.drawImage(bitmap, 0, 0, width, height);

    const prepared = isSmart
      ? await encodeSmartUpload(canvas, options.mimeType, options.quality)
      : await encodeCanvasBlob(canvas, options.mimeType, options.quality);
    return prepared.size <= blob.size || isSmart || longestSide > maxSide ? prepared : blob;
  } finally {
    bitmap.close();
  }
}

async function encodeSmartUpload(canvas, mimeType, initialQuality) {
  const qualities = [initialQuality || SMART_UPLOAD_JPEG_QUALITY, 0.9, 0.88, 0.86];
  let best = null;
  for (const quality of qualities) {
    const blob = await encodeCanvasBlob(canvas, mimeType, quality);
    best = blob;
    if (blob.size <= SMART_UPLOAD_MAX_BYTES) return blob;
  }
  return best;
}

function encodeCanvasBlob(canvas, mimeType, quality) {
  return new Promise((resolve, reject) => {
    canvas.toBlob(
      (result) => {
        if (result) resolve(result);
        else reject(new Error("图片压缩失败"));
      },
      mimeType,
      quality
    );
  });
}

function buildUploadFile(photo, blob, fallbackName = "") {
  const mimeType = blob.type || photo.originalMimeType || "image/jpeg";
  const fileName =
    blob === photo.originalBlob
      ? photo.name
      : fallbackName || replaceExtension(photo.name, extensionFromMime(mimeType));
  return new File([blob], fileName, { type: mimeType });
}

async function blobToDataUrl(blob) {
  const buffer = await blob.arrayBuffer();
  const bytes = new Uint8Array(buffer);
  let binary = "";
  const chunkSize = 0x8000;
  for (let index = 0; index < bytes.length; index += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(index, index + chunkSize));
  }
  const mimeType = blob.type || "application/octet-stream";
  return `data:${mimeType};base64,${btoa(binary)}`;
}

async function readImageDimensions(blob) {
  try {
    const bitmap = await createImageBitmap(blob);
    const dimensions = { width: bitmap.width, height: bitmap.height };
    bitmap.close();
    return dimensions;
  } catch {
    return { width: 0, height: 0 };
  }
}

function formatBytes(bytes) {
  if (!Number.isFinite(bytes)) return "0B";
  if (bytes < 1024) return `${bytes}B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)}KB`;
  return `${(bytes / 1024 / 1024).toFixed(1)}MB`;
}

async function toBlob(image, fallbackMimeType = "image/jpeg") {
  if (!image) throw new Error("接口没有返回图片内容");
  if (image.startsWith("data:")) {
    return dataUrlToBlob(image, fallbackMimeType);
  }

  const response = await fetch(image);
  if (!response.ok) {
    throw new Error("无法读取修片结果图片");
  }
  return response.blob();
}

function dataUrlToBlob(image, fallbackMimeType = "image/jpeg") {
  const [head, data] = image.split(",");
  const mime = head.match(/^data:(.*?);base64$/)?.[1] || fallbackMimeType;
  const binary = atob(data || "");
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index += 1) {
    bytes[index] = binary.charCodeAt(index);
  }
  return new Blob([bytes], { type: mime });
}

function openDatabase() {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, DB_VERSION);

    request.onupgradeneeded = () => {
      const db = request.result;
      if (!db.objectStoreNames.contains("workspace")) {
        db.createObjectStore("workspace", { keyPath: "id" });
      }
      if (!db.objectStoreNames.contains("photos")) {
        db.createObjectStore("photos", { keyPath: "id" });
      }
    };

    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error || new Error("无法打开本地数据库"));
  });
}

function dbGet(storeName, key) {
  return new Promise((resolve, reject) => {
    const tx = state.db.transaction(storeName, "readonly");
    const store = tx.objectStore(storeName);
    const request = store.get(key);
    request.onsuccess = () => resolve(request.result || null);
    request.onerror = () => reject(request.error || new Error("读取失败"));
  });
}

function dbGetAll(storeName) {
  return new Promise((resolve, reject) => {
    const tx = state.db.transaction(storeName, "readonly");
    const store = tx.objectStore(storeName);
    const request = store.getAll();
    request.onsuccess = () => resolve(request.result || []);
    request.onerror = () => reject(request.error || new Error("读取失败"));
  });
}

function dbPut(storeName, value) {
  return new Promise((resolve, reject) => {
    const tx = state.db.transaction(storeName, "readwrite");
    const store = tx.objectStore(storeName);
    store.put(value);
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error || new Error("写入失败"));
  });
}

function dbClear(storeName) {
  return new Promise((resolve, reject) => {
    const tx = state.db.transaction(storeName, "readwrite");
    const store = tx.objectStore(storeName);
    store.clear();
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error || new Error("清空失败"));
  });
}

async function loadWorkspace() {
  return (await dbGet("workspace", WORKSPACE_ID)) || structuredClone(DEFAULT_WORKSPACE);
}

async function loadPhotos() {
  const photos = await dbGetAll("photos");
  return photos.sort((a, b) => (a.order || 0) - (b.order || 0));
}

async function persistWorkspace() {
  try {
    await dbPut("workspace", state.workspace);
  } catch (error) {
    if (!state.workspace.exportDirHandle) throw error;
    const fallback = { ...state.workspace, exportDirHandle: null };
    await dbPut("workspace", fallback);
  }
}

async function persistPhotos(photos = state.photos) {
  if (!photos.length) return;
  const tx = state.db.transaction("photos", "readwrite");
  const store = tx.objectStore("photos");
  for (const photo of photos) {
    store.put(photo);
  }
  await new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error || new Error("写入失败"));
  });
}

async function persistAllPhotos() {
  await persistPhotos(state.photos);
}

function scheduleWorkspaceSave() {
  if (workspaceSaveTimer) clearTimeout(workspaceSaveTimer);
  workspaceSaveTimer = setTimeout(() => {
    persistWorkspace().catch((error) => console.error(error));
  }, 150);
}

function schedulePhotosSave(photo) {
  if (photo) {
    pendingPhotoSaveIds.add(photo.id);
  } else {
    for (const item of state.photos) {
      pendingPhotoSaveIds.add(item.id);
    }
  }
  if (photosSaveTimer) clearTimeout(photosSaveTimer);
  photosSaveTimer = setTimeout(() => {
    flushPendingPhotoSaves().catch((error) => console.error(error));
  }, 150);
}

async function flushPendingPhotoSaves() {
  const ids = new Set(pendingPhotoSaveIds);
  pendingPhotoSaveIds.clear();
  photosSaveTimer = null;
  if (!ids.size) return;
  const photos = state.photos.filter((photo) => ids.has(photo.id));
  try {
    await persistPhotos(photos);
  } catch (error) {
    for (const id of ids) {
      pendingPhotoSaveIds.add(id);
    }
    throw error;
  }
}

async function clearDatabase() {
  await Promise.all([dbClear("photos"), dbClear("workspace")]);
}

function refreshExportFolderLabel() {
  if (state.workspace.exportDirHandle) {
    els.exportFolderLabel.textContent = state.workspace.exportFolderName || "已选择导出文件夹";
  } else {
    els.exportFolderLabel.textContent = "未选择导出文件夹";
  }
}

function setStatus(message, isError = false) {
  els.retouchStatus.textContent = message;
  els.retouchStatus.classList.toggle("error", Boolean(isError));
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function delayWithSignal(ms, signal) {
  if (signal?.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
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
