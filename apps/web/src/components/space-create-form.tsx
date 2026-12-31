"use client";

import { useState, type FormEvent } from "react";
import {
  MAX_SPACE_NAME_LENGTH,
  MAX_SPACE_SLUG_LENGTH,
  formatSpaceQuota,
  isValidSpaceSlug,
  parseQuotaInputToBytes,
  parseUpstreamSpaceItem,
  suggestSpaceSlug,
  validateCreateSpacePayload,
  type ApiErrorPayload,
  type CosmSpaceItem,
  type StorageQuotaUnit,
} from "../lib/cosm-types.ts";

interface SpaceCreateFormProps {
  readonly disabled: boolean;
  readonly onCreated: (space: CosmSpaceItem) => void;
  readonly onCancel: () => void;
  readonly onSubmittingChange: (submitting: boolean) => void;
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

export function SpaceCreateForm({
  disabled,
  onCreated,
  onCancel,
  onSubmittingChange,
}: SpaceCreateFormProps) {
  const [name, setName] = useState("");
  const [slug, setSlug] = useState("");
  const [slugManuallyEdited, setSlugManuallyEdited] = useState(false);
  const [quotaValue, setQuotaValue] = useState("");
  const [quotaUnit, setQuotaUnit] = useState<StorageQuotaUnit>("GB");
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [formError, setFormError] = useState<string | null>(null);

  const controlsDisabled = disabled || isSubmitting;
  const quotaPreview = parseQuotaInputToBytes(quotaValue, quotaUnit);

  function handleNameChange(value: string) {
    setName(value);
    setFormError(null);
    if (!slugManuallyEdited) {
      setSlug(suggestSpaceSlug(value));
    }
  }

  function handleSlugChange(value: string) {
    setSlugManuallyEdited(true);
    setSlug(value);
    setFormError(null);
  }

  function handleQuotaValueChange(value: string) {
    setQuotaValue(value);
    setFormError(null);
  }

  function handleQuotaUnitChange(value: StorageQuotaUnit) {
    setQuotaUnit(value);
    setFormError(null);
  }

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (controlsDisabled) {
      return;
    }

    const trimmedName = name.trim();
    const trimmedSlug = slug.trim();

    if (trimmedName.length < 1 || trimmedName.length > MAX_SPACE_NAME_LENGTH) {
      setFormError(`表示名は 1〜${MAX_SPACE_NAME_LENGTH} 文字で入力してください。`);
      return;
    }
    if (!isValidSpaceSlug(trimmedSlug)) {
      setFormError(
        `slug は半角英小文字・数字・単一ハイフンの 1〜${MAX_SPACE_SLUG_LENGTH} 文字で入力してください。`,
      );
      return;
    }
    if (quotaPreview.error) {
      setFormError(quotaPreview.error);
      return;
    }
    const payloadValidation = validateCreateSpacePayload({
      slug: trimmedSlug,
      name: trimmedName,
      maxStorageBytes: quotaPreview.bytes,
    });
    if (!payloadValidation.data) {
      setFormError(payloadValidation.error ?? "入力内容を確認してください。");
      return;
    }

    setFormError(null);
    setIsSubmitting(true);
    onSubmittingChange(true);

    try {
      const response = await fetch("/api/spaces", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        body: JSON.stringify(payloadValidation.data),
      });

      if (!response.ok) {
        const message = await extractErrorMessage(response, "Space の作成に失敗しました");
        setFormError(message);
        return;
      }

      const raw: unknown = await response.json();
      const created = parseUpstreamSpaceItem(raw);
      if (!created) {
        setFormError("作成された Space の応答形式が不正です。");
        return;
      }

      setName("");
      setSlug("");
      setSlugManuallyEdited(false);
      setQuotaValue("");
      setQuotaUnit("GB");
      onCreated(created);
    } catch (error: unknown) {
      const detail = error instanceof Error ? error.message : "通信エラーが発生しました";
      setFormError(`Space の作成に失敗しました: ${detail}`);
    } finally {
      setIsSubmitting(false);
      onSubmittingChange(false);
    }
  }

  return (
    <form
      onSubmit={handleSubmit}
      aria-label="新規 Space 作成フォーム"
      className="rounded-xl border border-zinc-200 bg-white p-6 shadow-xs dark:border-zinc-800 dark:bg-zinc-900"
    >
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="text-lg font-semibold">新規 Space 作成</h2>
        <p className="text-xs text-zinc-500 dark:text-zinc-400">
          作成後に一覧を再同期し、対象 Space へ自動で切り替えます（容量上限は未入力で無制限）。
        </p>
      </div>

      <div className="mt-4 grid gap-4 sm:grid-cols-2">
        <div className="space-y-1.5">
          <label
            htmlFor="new-space-name"
            className="block text-xs font-medium text-zinc-700 dark:text-zinc-300"
          >
            表示名 <span className="text-rose-600">*</span>
          </label>
          <input
            id="new-space-name"
            type="text"
            value={name}
            onChange={(event) => handleNameChange(event.target.value)}
            maxLength={MAX_SPACE_NAME_LENGTH}
            disabled={controlsDisabled}
            placeholder="例: Marketing Assets"
            required
            className="w-full rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-2 text-sm text-zinc-900 focus:border-zinc-500 focus:outline-none disabled:cursor-not-allowed disabled:opacity-60 dark:border-zinc-700 dark:bg-zinc-950 dark:text-zinc-100"
          />
        </div>

        <div className="space-y-1.5">
          <label
            htmlFor="new-space-slug"
            className="block text-xs font-medium text-zinc-700 dark:text-zinc-300"
          >
            識別子 (slug) <span className="text-rose-600">*</span>
          </label>
          <input
            id="new-space-slug"
            type="text"
            value={slug}
            onChange={(event) => handleSlugChange(event.target.value)}
            maxLength={MAX_SPACE_SLUG_LENGTH}
            disabled={controlsDisabled}
            placeholder="例: marketing-assets"
            required
            className="w-full rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-2 font-mono text-sm text-zinc-900 focus:border-zinc-500 focus:outline-none disabled:cursor-not-allowed disabled:opacity-60 dark:border-zinc-700 dark:bg-zinc-950 dark:text-zinc-100"
          />
          <p className="text-[11px] text-zinc-500 dark:text-zinc-400">
            半角英小文字・数字・単一ハイフン（最大 {MAX_SPACE_SLUG_LENGTH} 文字）
          </p>
        </div>
      </div>

      <div className="mt-4 space-y-1.5">
        <label
          htmlFor="new-space-quota"
          className="block text-xs font-medium text-zinc-700 dark:text-zinc-300"
        >
          ストレージ容量上限（任意）
        </label>
        <div className="flex flex-col gap-2 sm:flex-row sm:items-center">
          <input
            id="new-space-quota"
            type="text"
            inputMode="decimal"
            value={quotaValue}
            onChange={(event) => handleQuotaValueChange(event.target.value)}
            disabled={controlsDisabled}
            placeholder="未入力で無制限（例: 5）"
            className="w-full rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-2 text-sm text-zinc-900 focus:border-zinc-500 focus:outline-none disabled:cursor-not-allowed disabled:opacity-60 sm:max-w-xs dark:border-zinc-700 dark:bg-zinc-950 dark:text-zinc-100"
          />
          <select
            aria-label="ストレージ容量上限の単位"
            value={quotaUnit}
            onChange={(event) => handleQuotaUnitChange(event.target.value as StorageQuotaUnit)}
            disabled={controlsDisabled}
            className="rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-2 text-sm text-zinc-900 focus:border-zinc-500 focus:outline-none disabled:cursor-not-allowed disabled:opacity-60 dark:border-zinc-700 dark:bg-zinc-950 dark:text-zinc-100"
          >
            <option value="MB">MB</option>
            <option value="GB">GB</option>
          </select>
          <span className="text-xs text-zinc-600 dark:text-zinc-400">
            設定値:{" "}
            {quotaPreview.error
              ? "入力エラー"
              : quotaPreview.bytes === null
                ? formatSpaceQuota(null)
                : `${formatSpaceQuota(quotaPreview.bytes)}（${quotaPreview.bytes.toLocaleString("ja-JP")} B）`}
          </span>
        </div>
        {quotaPreview.error ? (
          <p className="text-xs text-rose-700 dark:text-rose-300">{quotaPreview.error}</p>
        ) : null}
      </div>

      {formError ? (
        <div
          role="alert"
          className="mt-4 rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800 dark:border-rose-900 dark:bg-rose-950/60 dark:text-rose-200"
        >
          {formError}
        </div>
      ) : null}

      <div className="mt-5 flex flex-wrap items-center justify-end gap-2">
        <button
          type="button"
          onClick={onCancel}
          disabled={controlsDisabled}
          className="inline-flex items-center justify-center rounded-lg border border-zinc-300 bg-white px-4 py-2 text-sm font-medium text-zinc-800 transition hover:bg-zinc-100 disabled:cursor-not-allowed disabled:opacity-50 dark:border-zinc-700 dark:bg-zinc-900 dark:text-zinc-100 dark:hover:bg-zinc-800"
        >
          キャンセル
        </button>
        <button
          type="submit"
          disabled={controlsDisabled || Boolean(quotaPreview.error)}
          className="inline-flex items-center justify-center rounded-lg bg-zinc-900 px-5 py-2 text-sm font-medium text-white transition hover:bg-zinc-700 disabled:cursor-not-allowed disabled:opacity-50 dark:bg-zinc-100 dark:text-zinc-900 dark:hover:bg-zinc-300"
        >
          {isSubmitting ? "作成中..." : "Space を作成"}
        </button>
      </div>
    </form>
  );
}
