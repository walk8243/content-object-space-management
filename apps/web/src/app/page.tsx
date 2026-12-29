import { CosmDashboard } from "../components/cosm-dashboard.tsx";
import { DEFAULT_SPACE_ID } from "../lib/config.ts";

export default function HomePage() {
  return (
    <main className="mx-auto flex w-full max-w-5xl flex-1 flex-col gap-8 px-6 py-12">
      <header className="space-y-3">
        <span className="inline-block rounded-full border border-zinc-300 bg-white px-3 py-1 text-xs font-medium tracking-wide text-zinc-700 dark:border-zinc-700 dark:bg-zinc-900 dark:text-zinc-300">
          Phase 1 (MVP)
        </span>
        <h1 className="text-3xl font-bold tracking-tight sm:text-4xl">
          COSM — Content Object Space Management
        </h1>
        <p className="max-w-2xl text-sm leading-relaxed text-zinc-600 sm:text-base dark:text-zinc-400">
          画像をアップロードすると Ingestion API が Cloud Storage と Cloud SQL に記録し、Conversion
          Worker がサムネイルを生成します。生成済みの画像は Read 専用の Distribution Service
          経由で配信されます。
        </p>
      </header>

      <CosmDashboard spaceId={DEFAULT_SPACE_ID} />

      <footer className="flex flex-wrap items-center gap-4 border-t border-zinc-200 pt-6 text-sm text-zinc-600 dark:border-zinc-800 dark:text-zinc-400">
        <a
          href="/api/health"
          className="font-mono text-zinc-900 underline underline-offset-4 hover:text-zinc-600 dark:text-zinc-100 dark:hover:text-zinc-300"
        >
          GET /api/health
        </a>
        <span>Web UI ヘルスチェックエンドポイント</span>
      </footer>
    </main>
  );
}
