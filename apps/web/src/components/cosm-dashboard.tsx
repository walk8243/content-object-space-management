"use client";

import Image from "next/image";
import { useCallback, useEffect, useRef, useState, type ChangeEvent, type FormEvent } from "react";
import {
  MAX_UPLOAD_SIZE_BYTES,
  buildDistributionMediaPath,
  buildSpaceSelectOptions,
  findSpaceById,
  formatBytes,
  formatSpaceQuota,
  hasActiveConversions,
  isObjectInProgress,
  isSpaceRegistered,
  parseCreateUploadSessionResponse,
  parseSpacesDirectoryResponse,
  resolveUploadMimeType,
  validateUploadFile,
  type ApiErrorPayload,
  type ConversionStatus,
  type CosmObjectItem,
  type CosmObjectType,
  type CosmSpaceItem,
  type ObjectStatus,
} from "../lib/cosm-types.ts";
import { SpaceCreateForm } from "./space-create-form.tsx";

const POLL_INTERVAL_MS = 2000;

interface CosmDashboardProps {
  readonly initialDefaultSpaceId: string;
  readonly initialConfigError?: string | null;
}

function formatDateTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) {
    return iso;
  }
  return date.toLocaleString("ja-JP", {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function statusBadgeClasses(status: ConversionStatus): string {
  switch (status) {
    case "ready":
      return "border-emerald-200 bg-emerald-50 text-emerald-800 dark:border-emerald-900 dark:bg-emerald-950/60 dark:text-emerald-300";
    case "processing":
      return "border-sky-200 bg-sky-50 text-sky-800 dark:border-sky-900 dark:bg-sky-950/60 dark:text-sky-300";
    case "pending":
      return "border-amber-200 bg-amber-50 text-amber-800 dark:border-amber-900 dark:bg-amber-950/60 dark:text-amber-300";
    case "failed":
      return "border-rose-200 bg-rose-50 text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-300";
  }
}

function statusLabel(status: ConversionStatus): string {
  switch (status) {
    case "ready":
      return "ready";
    case "processing":
      return "processing";
    case "pending":
      return "pending";
    case "failed":
      return "failed";
  }
}

function objectStatusBadgeClasses(status: ObjectStatus): string {
  switch (status) {
    case "active":
      return "border-emerald-200 bg-emerald-50 text-emerald-800 dark:border-emerald-900 dark:bg-emerald-950/60 dark:text-emerald-300";
    case "quarantined":
      return "border-amber-200 bg-amber-50 text-amber-800 dark:border-amber-900 dark:bg-amber-950/60 dark:text-amber-300";
    case "rejected":
      return "border-rose-200 bg-rose-50 text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-300";
    case "archived":
    case "deleted":
      return "border-zinc-200 bg-zinc-50 text-zinc-700 dark:border-zinc-700 dark:bg-zinc-800 dark:text-zinc-300";
  }
}

function objectStatusLabel(status: ObjectStatus): string {
  switch (status) {
    case "quarantined":
      return "quarantined（スキャン中）";
    case "rejected":
      return "rejected（拒否）";
    case "active":
    case "archived":
    case "deleted":
      return status;
  }
}

async function extractErrorMessage(response: Response, fallback: string): Promise<string> {
  try {
    const payload = (await response.json()) as ApiErrorPayload;
    if (payload.message && payload.message.trim().length > 0) {
      return `${payload.message} (HTTP ${response.status})`;
    }
    if (payload.error && payload.error.trim().length > 0) {
      return `${payload.error} (HTTP ${response.status})`;
    }
  } catch {
    // Fallback to generic message when body is not JSON.
  }
  return `${fallback} (HTTP ${response.status})`;
}

function findType(object: CosmObjectItem, typeName: string): CosmObjectType | undefined {
  return object.types.find((type) => type.typeName === typeName);
}

export function CosmDashboard({
  initialDefaultSpaceId,
  initialConfigError = null,
}: CosmDashboardProps) {
  const [defaultSpaceId, setDefaultSpaceId] = useState(initialDefaultSpaceId);
  const [selectedSpaceId, setSelectedSpaceId] = useState(initialDefaultSpaceId);
  const [spaces, setSpaces] = useState<readonly CosmSpaceItem[]>([]);
  const [hasLoadedSpaces, setHasLoadedSpaces] = useState(false);
  const [isSpacesLoading, setIsSpacesLoading] = useState(!initialConfigError);
  const [spacesError, setSpacesError] = useState<string | null>(null);
  const [isCreateFormOpen, setIsCreateFormOpen] = useState(false);
  const [isCreatingSpace, setIsCreatingSpace] = useState(false);
  const [spaceCreateSuccess, setSpaceCreateSuccess] = useState<string | null>(null);

  const [objects, setObjects] = useState<readonly CosmObjectItem[]>([]);
  const [isLoading, setIsLoading] = useState(!initialConfigError);
  const [isRefreshing, setIsRefreshing] = useState(false);
  const [listError, setListError] = useState<string | null>(null);
  const [lastUpdatedAt, setLastUpdatedAt] = useState<string | null>(null);

  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [fileError, setFileError] = useState<string | null>(null);
  const [isUploading, setIsUploading] = useState(false);
  const [uploadSuccess, setUploadSuccess] = useState<string | null>(null);
  const [uploadError, setUploadError] = useState<string | null>(null);

  const [brokenImages, setBrokenImages] = useState<Readonly<Record<string, boolean>>>({});

  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const selectedSpaceIdRef = useRef(initialDefaultSpaceId);
  const isFetchingRef = useRef(false);
  const fetchSeqRef = useRef(0);
  const activeFetchAbortRef = useRef<AbortController | null>(null);
  const spacesFetchSeqRef = useRef(0);
  const activeSpacesAbortRef = useRef<AbortController | null>(null);
  const isMountedRef = useRef(true);

  const objectsApiPath = `/api/spaces/${encodeURIComponent(selectedSpaceId)}/objects`;
  const hasConfigError = Boolean(initialConfigError);
  const isPollingActive = !hasConfigError && hasActiveConversions(objects);

  const fetchSpaces = useCallback(async () => {
    activeSpacesAbortRef.current?.abort();
    const controller = new AbortController();
    activeSpacesAbortRef.current = controller;
    const seq = ++spacesFetchSeqRef.current;

    try {
      const response = await fetch("/api/spaces", {
        method: "GET",
        cache: "no-store",
        signal: controller.signal,
      });

      if (controller.signal.aborted || !isMountedRef.current || seq !== spacesFetchSeqRef.current) {
        return;
      }

      if (!response.ok) {
        const message = await extractErrorMessage(response, "Space 一覧の取得に失敗しました");
        if (!controller.signal.aborted && isMountedRef.current && seq === spacesFetchSeqRef.current) {
          setSpacesError(message);
        }
        return;
      }

      const raw: unknown = await response.json();
      const parsed = parseSpacesDirectoryResponse(raw);
      if (!parsed) {
        if (!controller.signal.aborted && isMountedRef.current && seq === spacesFetchSeqRef.current) {
          setSpacesError("Space 一覧の応答形式が不正です。");
        }
        return;
      }

      if (!controller.signal.aborted && isMountedRef.current && seq === spacesFetchSeqRef.current) {
        setDefaultSpaceId(parsed.defaultSpaceId);
        setSpaces(parsed.spaces);
        setHasLoadedSpaces(true);
        setSpacesError(null);
      }
    } catch (error: unknown) {
      if (controller.signal.aborted || !isMountedRef.current || seq !== spacesFetchSeqRef.current) {
        return;
      }
      const detail = error instanceof Error ? error.message : "通信エラーが発生しました";
      setSpacesError(`Space 一覧の取得に失敗しました: ${detail}`);
    } finally {
      if (seq === spacesFetchSeqRef.current && !controller.signal.aborted && isMountedRef.current) {
        setIsSpacesLoading(false);
      }
    }
  }, []);

  const fetchObjects = useCallback(
    async (force = false) => {
      if (initialConfigError) {
        return;
      }
      if (!force && isFetchingRef.current && !activeFetchAbortRef.current?.signal.aborted) {
        return;
      }

      activeFetchAbortRef.current?.abort();
      const controller = new AbortController();
      activeFetchAbortRef.current = controller;
      isFetchingRef.current = true;
      const seq = ++fetchSeqRef.current;

      try {
        const response = await fetch(objectsApiPath, {
          method: "GET",
          cache: "no-store",
          signal: controller.signal,
        });

        if (controller.signal.aborted || !isMountedRef.current || seq !== fetchSeqRef.current) {
          return;
        }

        if (!response.ok) {
          const message = await extractErrorMessage(response, "Object 一覧の取得に失敗しました");
          if (!controller.signal.aborted && isMountedRef.current && seq === fetchSeqRef.current) {
            setListError(message);
          }
          return;
        }

        const data = (await response.json()) as CosmObjectItem[];
        if (!controller.signal.aborted && isMountedRef.current && seq === fetchSeqRef.current) {
          setObjects(Array.isArray(data) ? data : []);
          setListError(null);
          setLastUpdatedAt(new Date().toISOString());
        }
      } catch (error: unknown) {
        if (controller.signal.aborted || !isMountedRef.current || seq !== fetchSeqRef.current) {
          return;
        }
        const detail = error instanceof Error ? error.message : "通信エラーが発生しました";
        setListError(`Object 一覧の取得に失敗しました: ${detail}`);
      } finally {
        if (seq === fetchSeqRef.current) {
          isFetchingRef.current = false;
          if (!controller.signal.aborted && isMountedRef.current) {
            setIsLoading(false);
            setIsRefreshing(false);
          }
        }
      }
    },
    [initialConfigError, objectsApiPath],
  );

  const handleSpaceChange = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) => {
      const nextSpaceId = event.target.value;
      if (hasConfigError || isUploading || isCreatingSpace || nextSpaceId === selectedSpaceId) {
        return;
      }

      activeFetchAbortRef.current?.abort();
      isFetchingRef.current = false;
      fetchSeqRef.current += 1;

      selectedSpaceIdRef.current = nextSpaceId;
      setSelectedSpaceId(nextSpaceId);
      setObjects([]);
      setIsLoading(true);
      setIsRefreshing(false);
      setListError(null);
      setLastUpdatedAt(null);
      setBrokenImages({});
      setUploadSuccess(null);
      setUploadError(null);
      setSpaceCreateSuccess(null);
    },
    [hasConfigError, isCreatingSpace, isUploading, selectedSpaceId],
  );

  const handleSpaceCreated = useCallback(
    (createdSpace: CosmSpaceItem) => {
      activeFetchAbortRef.current?.abort();
      isFetchingRef.current = false;
      fetchSeqRef.current += 1;

      setSpaces((prev) => [
        ...prev.filter((space) => space.id.toLowerCase() !== createdSpace.id.toLowerCase()),
        createdSpace,
      ]);
      setHasLoadedSpaces(true);
      setSpacesError(null);

      selectedSpaceIdRef.current = createdSpace.id;
      setSelectedSpaceId(createdSpace.id);
      setObjects([]);
      setIsLoading(true);
      setIsRefreshing(false);
      setListError(null);
      setLastUpdatedAt(null);
      setBrokenImages({});
      setUploadSuccess(null);
      setUploadError(null);
      setIsCreateFormOpen(false);
      setSpaceCreateSuccess(
        `Space「${createdSpace.name} (${createdSpace.slug})」を作成し、対象 Space に切り替えました。`,
      );

      void fetchSpaces();
    },
    [fetchSpaces],
  );

  const handleManualRefresh = useCallback(() => {
    if (initialConfigError || isCreatingSpace) {
      return;
    }
    setBrokenImages({});
    setIsRefreshing(true);
    setIsSpacesLoading(true);
    void fetchSpaces();
    void fetchObjects(true);
  }, [fetchObjects, fetchSpaces, initialConfigError, isCreatingSpace]);

  useEffect(() => {
    isMountedRef.current = true;
    return () => {
      isMountedRef.current = false;
      activeFetchAbortRef.current?.abort();
      activeSpacesAbortRef.current?.abort();
    };
  }, []);

  useEffect(() => {
    if (initialConfigError) {
      return;
    }
    activeSpacesAbortRef.current?.abort();
    const controller = new AbortController();
    activeSpacesAbortRef.current = controller;
    const seq = ++spacesFetchSeqRef.current;

    async function loadInitialSpaces() {
      try {
        const response = await fetch("/api/spaces", {
          method: "GET",
          cache: "no-store",
          signal: controller.signal,
        });

        if (controller.signal.aborted || !isMountedRef.current || seq !== spacesFetchSeqRef.current) {
          return;
        }

        if (!response.ok) {
          const message = await extractErrorMessage(response, "Space 一覧の取得に失敗しました");
          if (!controller.signal.aborted && isMountedRef.current && seq === spacesFetchSeqRef.current) {
            setSpacesError(message);
          }
          return;
        }

        const raw: unknown = await response.json();
        const parsed = parseSpacesDirectoryResponse(raw);
        if (!parsed) {
          if (!controller.signal.aborted && isMountedRef.current && seq === spacesFetchSeqRef.current) {
            setSpacesError("Space 一覧の応答形式が不正です。");
          }
          return;
        }

        if (!controller.signal.aborted && isMountedRef.current && seq === spacesFetchSeqRef.current) {
          setDefaultSpaceId(parsed.defaultSpaceId);
          setSpaces(parsed.spaces);
          setHasLoadedSpaces(true);
          setSpacesError(null);
        }
      } catch (error: unknown) {
        if (controller.signal.aborted || !isMountedRef.current || seq !== spacesFetchSeqRef.current) {
          return;
        }
        const detail = error instanceof Error ? error.message : "通信エラーが発生しました";
        setSpacesError(`Space 一覧の取得に失敗しました: ${detail}`);
      } finally {
        if (seq === spacesFetchSeqRef.current && !controller.signal.aborted && isMountedRef.current) {
          setIsSpacesLoading(false);
        }
      }
    }

    void loadInitialSpaces();
    return () => {
      controller.abort();
    };
  }, [initialConfigError]);

  useEffect(() => {
    if (initialConfigError) {
      return;
    }
    activeFetchAbortRef.current?.abort();
    const controller = new AbortController();
    activeFetchAbortRef.current = controller;
    isFetchingRef.current = true;
    const seq = ++fetchSeqRef.current;

    async function loadInitial() {
      try {
        const response = await fetch(objectsApiPath, {
          method: "GET",
          cache: "no-store",
          signal: controller.signal,
        });

        if (controller.signal.aborted || !isMountedRef.current || seq !== fetchSeqRef.current) {
          return;
        }

        if (!response.ok) {
          const message = await extractErrorMessage(response, "Object 一覧の取得に失敗しました");
          if (!controller.signal.aborted && isMountedRef.current && seq === fetchSeqRef.current) {
            setListError(message);
          }
          return;
        }

        const data = (await response.json()) as CosmObjectItem[];
        if (!controller.signal.aborted && isMountedRef.current && seq === fetchSeqRef.current) {
          setObjects(Array.isArray(data) ? data : []);
          setListError(null);
          setLastUpdatedAt(new Date().toISOString());
        }
      } catch (error: unknown) {
        if (controller.signal.aborted || !isMountedRef.current || seq !== fetchSeqRef.current) {
          return;
        }
        const detail = error instanceof Error ? error.message : "通信エラーが発生しました";
        setListError(`Object 一覧の取得に失敗しました: ${detail}`);
      } finally {
        if (seq === fetchSeqRef.current) {
          isFetchingRef.current = false;
          if (!controller.signal.aborted && isMountedRef.current) {
            setIsLoading(false);
            setIsRefreshing(false);
          }
        }
      }
    }

    void loadInitial();
    return () => {
      controller.abort();
    };
  }, [initialConfigError, objectsApiPath]);

  useEffect(() => {
    if (!isPollingActive) {
      return;
    }

    const timerId = window.setInterval(() => {
      void fetchObjects(false);
    }, POLL_INTERVAL_MS);

    return () => {
      window.clearInterval(timerId);
    };
  }, [isPollingActive, fetchObjects]);

  function handleFileChange(event: ChangeEvent<HTMLInputElement>) {
    if (hasConfigError || isCreatingSpace) {
      return;
    }
    setUploadSuccess(null);
    setUploadError(null);

    const file = event.target.files?.[0] ?? null;
    if (!file) {
      setSelectedFile(null);
      setFileError(null);
      return;
    }

    const validationError = validateUploadFile(file);
    if (validationError) {
      setSelectedFile(null);
      setFileError(validationError);
      return;
    }

    setSelectedFile(file);
    setFileError(null);
  }

  async function handleUploadSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (hasConfigError || isUploading || isCreatingSpace) {
      return;
    }

    setUploadSuccess(null);
    setUploadError(null);
    setSpaceCreateSuccess(null);

    if (!selectedFile) {
      setFileError("アップロードする画像ファイル（JPEG / PNG / WebP）を選択してください。");
      return;
    }

    const validationError = validateUploadFile(selectedFile);
    if (validationError) {
      setFileError(validationError);
      return;
    }

    const contentType = resolveUploadMimeType(selectedFile);
    const filename = selectedFile.name.trim();
    if (!contentType || filename.length === 0) {
      setFileError("対応していない形式です。JPEG / PNG / WebP 画像を選択してください。");
      return;
    }

    const targetSpaceId = selectedSpaceId;
    const uploadSessionApiPath = `/api/spaces/${encodeURIComponent(targetSpaceId)}/objects/upload-sessions`;

    setIsUploading(true);
    try {
      const sessionResponse = await fetch(uploadSessionApiPath, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        body: JSON.stringify({
          filename,
          contentType,
          sizeBytes: selectedFile.size,
        }),
      });

      if (!sessionResponse.ok) {
        const message = await extractErrorMessage(
          sessionResponse,
          "アップロードセッションの作成に失敗しました",
        );
        if (isMountedRef.current && selectedSpaceIdRef.current === targetSpaceId) {
          setUploadError(message);
        }
        return;
      }

      const rawSession: unknown = await sessionResponse.json();
      const session = parseCreateUploadSessionResponse(rawSession);
      if (!session) {
        if (isMountedRef.current && selectedSpaceIdRef.current === targetSpaceId) {
          setUploadError("アップロードセッションの応答形式が不正です。");
        }
        return;
      }

      let putResponse: Response;
      try {
        putResponse = await fetch(session.upload.url, {
          method: session.upload.method,
          headers: session.upload.requiredHeaders,
          body: selectedFile,
        });
      } catch (putErr: unknown) {
        if (isMountedRef.current && selectedSpaceIdRef.current === targetSpaceId) {
          const detail = putErr instanceof Error ? putErr.message : "通信エラーが発生しました";
          setUploadError(`Quarantine ストレージへの直接アップロードに失敗しました: ${detail}`);
          void fetchObjects(true);
        }
        return;
      }

      if (!putResponse.ok) {
        if (isMountedRef.current && selectedSpaceIdRef.current === targetSpaceId) {
          setUploadError(
            `Quarantine ストレージへの直接アップロードに失敗しました (HTTP ${putResponse.status})`,
          );
          void fetchObjects(true);
        }
        return;
      }

      if (!isMountedRef.current || selectedSpaceIdRef.current !== targetSpaceId) {
        return;
      }
      // Invalidate any stale in-flight poll started before this upload finished.
      activeFetchAbortRef.current?.abort();
      fetchSeqRef.current += 1;

      setUploadSuccess(
        `「${filename}」を Quarantine バケットへアップロードしました。ウイルススキャン完了後にサムネイル変換を開始します。`,
      );
      setSelectedFile(null);
      setFileError(null);
      if (fileInputRef.current) {
        fileInputRef.current.value = "";
      }

      setListError(null);
      setLastUpdatedAt(new Date().toISOString());
      await fetchObjects(true);
    } catch (error: unknown) {
      if (isMountedRef.current && selectedSpaceIdRef.current === targetSpaceId) {
        const detail = error instanceof Error ? error.message : "通信エラーが発生しました";
        setUploadError(`画像のアップロードに失敗しました: ${detail}`);
      }
    } finally {
      if (isMountedRef.current) {
        setIsUploading(false);
      }
    }
  }

  function handleImageError(key: string) {
    setBrokenImages((prev) => (prev[key] ? prev : { ...prev, [key]: true }));
  }

  const readyThumbnailCount = objects.filter(
    (obj) => obj.status === "active" && findType(obj, "thumbnail_png")?.status === "ready",
  ).length;
  const activeCount = objects.filter(isObjectInProgress).length;
  const spaceOptions = buildSpaceSelectOptions(
    spaces,
    selectedSpaceId,
    defaultSpaceId,
    hasLoadedSpaces,
  );
  const activeSpace = findSpaceById(spaces, selectedSpaceId);
  const isSelectedDefault = selectedSpaceId.toLowerCase() === defaultSpaceId.toLowerCase();
  const isSelectedUnregistered =
    hasLoadedSpaces && !spacesError && !isSpaceRegistered(spaces, selectedSpaceId);

  return (
    <div className="space-y-8">
      {initialConfigError ? (
        <div
          role="alert"
          className="rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-200"
        >
          サーバー設定エラー: {initialConfigError}
        </div>
      ) : null}

      <section
        aria-label="Space サマリー"
        className="grid gap-3 sm:grid-cols-4"
      >
        <div className="space-y-2 rounded-lg border border-zinc-200 bg-white p-4 shadow-xs dark:border-zinc-800 dark:bg-zinc-900 sm:col-span-2">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <label
              htmlFor="space-select"
              className="text-xs font-medium text-zinc-500 dark:text-zinc-400"
            >
              対象 Space
            </label>
            <div className="flex flex-wrap items-center gap-1.5">
              {isSelectedDefault ? (
                <span className="rounded-full border border-zinc-200 bg-zinc-50 px-2 py-0.5 text-[11px] font-medium text-zinc-700 dark:border-zinc-700 dark:bg-zinc-800 dark:text-zinc-300">
                  デフォルト
                </span>
              ) : null}
              {isSelectedUnregistered ? (
                <span className="rounded-full border border-amber-200 bg-amber-50 px-2 py-0.5 text-[11px] font-medium text-amber-800 dark:border-amber-900 dark:bg-amber-950/60 dark:text-amber-300">
                  未登録
                </span>
              ) : null}
              {isSpacesLoading && !hasLoadedSpaces ? (
                <span className="text-[11px] text-zinc-500 dark:text-zinc-400">読み込み中...</span>
              ) : null}
              <button
                type="button"
                onClick={() => {
                  setIsCreateFormOpen((prev) => !prev);
                  setSpaceCreateSuccess(null);
                }}
                disabled={isUploading || isCreatingSpace || hasConfigError}
                className="rounded-md border border-zinc-300 bg-white px-2.5 py-1 text-[11px] font-medium text-zinc-800 transition hover:bg-zinc-100 disabled:cursor-not-allowed disabled:opacity-50 dark:border-zinc-700 dark:bg-zinc-900 dark:text-zinc-100 dark:hover:bg-zinc-800"
              >
                {isCreateFormOpen ? "作成フォームを閉じる" : "+ 新規 Space"}
              </button>
            </div>
          </div>
          <select
            id="space-select"
            value={selectedSpaceId}
            onChange={handleSpaceChange}
            disabled={isUploading || isCreatingSpace || hasConfigError}
            className="w-full rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-2 text-sm text-zinc-900 focus:border-zinc-500 focus:outline-none disabled:cursor-not-allowed disabled:opacity-60 dark:border-zinc-700 dark:bg-zinc-950 dark:text-zinc-100"
          >
            {spaceOptions.map((option) => (
              <option key={option.id} value={option.id}>
                {option.label}
              </option>
            ))}
          </select>
          <p className="break-all font-mono text-[11px] text-zinc-500 dark:text-zinc-400">
            Space ID: {selectedSpaceId}
            {activeSpace ? ` / slug: ${activeSpace.slug}` : ""}
            {" / "}
            クォータ上限: {activeSpace ? formatSpaceQuota(activeSpace.maxStorageBytes) : "-"}
          </p>
        </div>
        <div className="rounded-lg border border-zinc-200 bg-white p-4 shadow-xs dark:border-zinc-800 dark:bg-zinc-900">
          <p className="text-xs font-medium text-zinc-500 dark:text-zinc-400">Object 数</p>
          <p className="mt-1 text-2xl font-semibold tabular-nums">{objects.length}</p>
        </div>
        <div className="rounded-lg border border-zinc-200 bg-white p-4 shadow-xs dark:border-zinc-800 dark:bg-zinc-900">
          <p className="text-xs font-medium text-zinc-500 dark:text-zinc-400">サムネイル準備完了</p>
          <p className="mt-1 text-2xl font-semibold tabular-nums">
            {readyThumbnailCount}
            {activeCount > 0 ? (
              <span className="ml-2 text-xs font-normal text-amber-700 dark:text-amber-300">
                処理中 {activeCount}
              </span>
            ) : null}
          </p>
        </div>
      </section>

      {isCreateFormOpen ? (
        <SpaceCreateForm
          disabled={isUploading || hasConfigError}
          onCreated={handleSpaceCreated}
          onCancel={() => setIsCreateFormOpen(false)}
          onSubmittingChange={setIsCreatingSpace}
        />
      ) : null}

      {spaceCreateSuccess ? (
        <div
          role="status"
          className="rounded-lg border border-emerald-200 bg-emerald-50 px-4 py-3 text-sm text-emerald-800 dark:border-emerald-900 dark:bg-emerald-950/60 dark:text-emerald-200"
        >
          {spaceCreateSuccess}
        </div>
      ) : null}

      {spacesError ? (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-200"
        >
          <span>{spacesError}</span>
          <button
            type="button"
            onClick={handleManualRefresh}
            disabled={isRefreshing || isCreatingSpace || hasConfigError}
            className="rounded-md border border-rose-300 bg-white px-3 py-1 text-xs font-medium text-rose-800 hover:bg-rose-100 disabled:cursor-not-allowed disabled:opacity-50 dark:border-rose-800 dark:bg-rose-950 dark:text-rose-200"
          >
            再試行
          </button>
        </div>
      ) : isSelectedUnregistered ? (
        <div
          role="status"
          className="rounded-lg border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900 dark:border-amber-900 dark:bg-amber-950/60 dark:text-amber-200"
        >
          指定された Space ID（<span className="font-mono">{selectedSpaceId}</span>）は Ingestion
          API の Space 一覧に未登録です。上のセレクタから登録済みの Space へ切り替えてください。
        </div>
      ) : null}

      <section
        aria-labelledby="upload-heading"
        className="rounded-xl border border-zinc-200 bg-white p-6 shadow-xs dark:border-zinc-800 dark:bg-zinc-900"
      >
        <div className="flex flex-wrap items-baseline justify-between gap-2">
          <h2 id="upload-heading" className="text-lg font-semibold">
            画像アップロード
          </h2>
          <p className="text-xs text-zinc-500 dark:text-zinc-400">
            JPEG / PNG / WebP（上限 {formatBytes(MAX_UPLOAD_SIZE_BYTES)}）・署名付き URL で Quarantine バケットへ直接 PUT（ClamAV スキャン後に変換・公開）
          </p>
        </div>

        <form onSubmit={handleUploadSubmit} className="mt-4 space-y-4">
          <div className="flex flex-col gap-3 sm:flex-row sm:items-center">
            <input
              ref={fileInputRef}
              type="file"
              accept="image/jpeg,image/png,image/webp,.jpg,.jpeg,.png,.webp"
              onChange={handleFileChange}
              disabled={isUploading || isCreatingSpace || hasConfigError}
              aria-label="アップロードする画像ファイル"
              className="block w-full cursor-pointer rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-2 text-sm text-zinc-800 file:mr-4 file:cursor-pointer file:rounded-md file:border-0 file:bg-zinc-900 file:px-3 file:py-1.5 file:text-xs file:font-medium file:text-white hover:file:bg-zinc-700 disabled:cursor-not-allowed disabled:opacity-60 dark:border-zinc-700 dark:bg-zinc-950 dark:text-zinc-100 dark:file:bg-zinc-100 dark:file:text-zinc-900 dark:hover:file:bg-zinc-300"
            />
            <button
              type="submit"
              disabled={isUploading || isCreatingSpace || !selectedFile || hasConfigError}
              className="inline-flex shrink-0 items-center justify-center rounded-lg bg-zinc-900 px-5 py-2.5 text-sm font-medium text-white transition hover:bg-zinc-700 disabled:cursor-not-allowed disabled:opacity-50 dark:bg-zinc-100 dark:text-zinc-900 dark:hover:bg-zinc-300"
            >
              {isUploading ? "アップロード中..." : "アップロード"}
            </button>
          </div>

          {selectedFile ? (
            <p className="text-xs text-zinc-600 dark:text-zinc-400">
              選択中: <span className="font-medium text-zinc-900 dark:text-zinc-100">{selectedFile.name}</span>（
              {selectedFile.type || "MIME 不明"} / {formatBytes(selectedFile.size)}）
            </p>
          ) : null}

          {fileError ? (
            <div
              role="alert"
              className="rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-200"
            >
              {fileError}
            </div>
          ) : null}

          {uploadError ? (
            <div
              role="alert"
              className="rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-200"
            >
              {uploadError}
            </div>
          ) : null}

          {uploadSuccess ? (
            <div
              role="status"
              className="rounded-lg border border-emerald-200 bg-emerald-50 px-4 py-3 text-sm text-emerald-800 dark:border-emerald-900 dark:bg-emerald-950/60 dark:text-emerald-200"
            >
              {uploadSuccess}
            </div>
          ) : null}
        </form>
      </section>

      <section
        aria-labelledby="objects-heading"
        className="space-y-4"
      >
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 id="objects-heading" className="text-lg font-semibold">
              Object 一覧・変換ステータス
            </h2>
            <p className="text-xs text-zinc-500 dark:text-zinc-400">
              ステータス取得は Ingestion API、画像表示・配信は Distribution Service（Read 専用）を利用します。
            </p>
          </div>
          <div className="flex items-center gap-3">
            {isPollingActive ? (
              <span className="inline-flex items-center gap-1.5 rounded-full border border-sky-200 bg-sky-50 px-3 py-1 text-xs font-medium text-sky-800 dark:border-sky-900 dark:bg-sky-950/60 dark:text-sky-300">
                <span className="h-2 w-2 animate-pulse rounded-full bg-sky-500" />
                自動更新中（2秒間隔）
              </span>
            ) : null}
            {lastUpdatedAt ? (
              <span className="text-xs text-zinc-500 dark:text-zinc-400">
                最終更新: {formatDateTime(lastUpdatedAt)}
              </span>
            ) : null}
            <button
              type="button"
              onClick={handleManualRefresh}
              disabled={isRefreshing || isCreatingSpace || hasConfigError}
              className="inline-flex items-center justify-center rounded-lg border border-zinc-300 bg-white px-3.5 py-1.5 text-sm font-medium text-zinc-800 transition hover:bg-zinc-100 disabled:cursor-not-allowed disabled:opacity-50 dark:border-zinc-700 dark:bg-zinc-900 dark:text-zinc-100 dark:hover:bg-zinc-800"
            >
              {isRefreshing ? "更新中..." : "更新"}
            </button>
          </div>
        </div>

        {listError ? (
          <div
            role="alert"
            className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-200"
          >
            <span>{listError}</span>
            <button
              type="button"
              onClick={handleManualRefresh}
              disabled={isRefreshing || isCreatingSpace || hasConfigError}
              className="rounded-md border border-rose-300 bg-white px-3 py-1 text-xs font-medium text-rose-800 hover:bg-rose-100 disabled:cursor-not-allowed disabled:opacity-50 dark:border-rose-800 dark:bg-rose-950 dark:text-rose-200"
            >
              再試行
            </button>
          </div>
        ) : null}

        {isLoading ? (
          <div className="rounded-xl border border-zinc-200 bg-white p-10 text-center text-sm text-zinc-500 dark:border-zinc-800 dark:bg-zinc-900 dark:text-zinc-400">
            Object 一覧を読み込んでいます...
          </div>
        ) : hasConfigError ? (
          <div className="rounded-xl border border-dashed border-rose-200 bg-white p-10 text-center text-sm text-zinc-500 dark:border-rose-900/60 dark:bg-zinc-900 dark:text-zinc-400">
            サーバー設定エラーのため Object 一覧を取得できません。環境変数を確認してください。
          </div>
        ) : objects.length === 0 ? (
          <div className="rounded-xl border border-dashed border-zinc-300 bg-white p-10 text-center text-sm text-zinc-500 dark:border-zinc-700 dark:bg-zinc-900 dark:text-zinc-400">
            まだ Object が登録されていません。上のフォームから画像をアップロードしてください。
          </div>
        ) : (
          <ul className="space-y-4">
            {objects.map((object) => {
              const originalType = findType(object, "original");
              const thumbnailType = findType(object, "thumbnail_png");
              const thumbnailUrl =
                object.status === "active" && thumbnailType?.status === "ready"
                  ? buildDistributionMediaPath(
                      object.spaceId,
                      object.id,
                      "thumbnail_png",
                      thumbnailType.jobId,
                    )
                  : null;
              const thumbnailBrokenKey = thumbnailType ? `${object.id}:${thumbnailType.jobId}` : "";
              const isThumbnailBroken = thumbnailBrokenKey ? Boolean(brokenImages[thumbnailBrokenKey]) : false;

              return (
                <li
                  key={object.id}
                  className="rounded-xl border border-zinc-200 bg-white p-5 shadow-xs dark:border-zinc-800 dark:bg-zinc-900"
                >
                  <div className="grid gap-5 md:grid-cols-[240px_1fr]">
                    <div className="space-y-2">
                      <div className="relative aspect-[4/3] w-full overflow-hidden rounded-lg border border-zinc-200 bg-zinc-100 dark:border-zinc-800 dark:bg-zinc-950">
                        {thumbnailUrl && !isThumbnailBroken ? (
                          <Image
                            src={thumbnailUrl}
                            alt={`${object.name} のサムネイル`}
                            fill
                            unoptimized
                            sizes="240px"
                            className="object-contain"
                            onError={() => handleImageError(thumbnailBrokenKey)}
                          />
                        ) : (
                          <div className="flex h-full w-full items-center justify-center px-4 text-center text-xs text-zinc-500 dark:text-zinc-400">
                            {object.status === "rejected"
                              ? "スキャン拒否（配信遮断）"
                              : object.status === "quarantined"
                                ? "ウイルススキャン待機・実行中..."
                                : isThumbnailBroken
                                  ? "サムネイルの読み込みに失敗しました"
                                  : thumbnailType?.status === "failed"
                                    ? "サムネイル変換失敗"
                                    : thumbnailType?.status === "processing"
                                      ? "サムネイル変換中..."
                                      : "サムネイル待機中..."}
                          </div>
                        )}
                      </div>
                      <p className="text-center font-mono text-[11px] text-zinc-500 dark:text-zinc-400">
                        thumbnail_png
                      </p>
                    </div>

                    <div className="min-w-0 space-y-4">
                      <div className="flex flex-wrap items-start justify-between gap-2">
                        <div className="min-w-0 space-y-1">
                          <h3 className="truncate text-base font-semibold text-zinc-900 dark:text-zinc-100">
                            {object.name}
                          </h3>
                          <p className="break-all font-mono text-xs text-zinc-500 dark:text-zinc-400">
                            Object ID: {object.id}
                          </p>
                        </div>
                        <span
                          className={`rounded-full border px-2.5 py-0.5 text-xs font-medium ${objectStatusBadgeClasses(object.status)}`}
                        >
                          {objectStatusLabel(object.status)}
                        </span>
                      </div>

                      {object.status === "rejected" ? (
                        <div
                          role="alert"
                          className="rounded-lg border border-rose-200 bg-rose-50 px-3 py-2 text-xs text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-200"
                        >
                          {originalType?.errorMessage ??
                            "ウイルス検出または形式検証失敗により入稿が拒否されました。"}
                        </div>
                      ) : null}

                      <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-zinc-600 dark:text-zinc-400">
                        <span>元形式: {object.originalContentType}</span>
                        <span>作成日時: {formatDateTime(object.createdAt)}</span>
                      </div>

                      <div className="space-y-2">
                        <p className="text-xs font-medium text-zinc-500 dark:text-zinc-400">
                          Type 一覧（実体配信: Distribution Service）
                        </p>
                        <div className="grid gap-2 sm:grid-cols-2">
                          {object.types.map((type) => {
                            const mediaHref =
                              object.status === "active" && type.status === "ready"
                                ? buildDistributionMediaPath(
                                    object.spaceId,
                                    object.id,
                                    type.typeName,
                                    type.jobId,
                                  )
                                : null;

                            return (
                              <div
                                key={type.id}
                                className="flex flex-col justify-between gap-2 rounded-lg border border-zinc-200 bg-zinc-50 p-3 dark:border-zinc-800 dark:bg-zinc-950/60"
                              >
                                <div className="space-y-1">
                                  <div className="flex items-center justify-between gap-2">
                                    <span className="font-mono text-xs font-semibold text-zinc-900 dark:text-zinc-100">
                                      {type.typeName}
                                    </span>
                                    <span
                                      className={`rounded-full border px-2 py-0.5 text-[11px] font-medium ${statusBadgeClasses(type.status)}`}
                                    >
                                      {statusLabel(type.status)}
                                    </span>
                                  </div>
                                  <p className="text-[11px] text-zinc-600 dark:text-zinc-400">
                                    {type.contentType ?? "-"} / {formatBytes(type.sizeBytes)}
                                  </p>
                                  <p className="truncate font-mono text-[10px] text-zinc-500 dark:text-zinc-500">
                                    job: {type.jobId}
                                  </p>
                                  {type.errorMessage ? (
                                    <p className="rounded bg-rose-100 px-2 py-1 text-[11px] text-rose-800 dark:bg-rose-950/80 dark:text-rose-200">
                                      {type.errorMessage}
                                    </p>
                                  ) : null}
                                </div>

                                {mediaHref ? (
                                  <a
                                    href={mediaHref}
                                    target="_blank"
                                    rel="noopener noreferrer"
                                    className="inline-flex w-fit items-center text-xs font-medium text-zinc-900 underline underline-offset-4 hover:text-zinc-600 dark:text-zinc-100 dark:hover:text-zinc-300"
                                  >
                                    {type.typeName === "original" ? "元画像を開く" : "サムネイルを開く"} ↗
                                  </a>
                                ) : null}
                              </div>
                            );
                          })}
                        </div>
                      </div>
                    </div>
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </section>
    </div>
  );
}
