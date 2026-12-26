import Link from "next/link";

const tiers = [
  {
    name: "Space（空間）",
    description: "チーム・プロジェクト単位で権限管理、クォータ制限、配信設定を分離します。",
  },
  {
    name: "Object（物体）",
    description: "1 つの動画や写真といった論理アセットを表し、ライフサイクル状態を管理します。",
  },
  {
    name: "Type（型）",
    description: "original / hls_720p / thumbnail_png など用途別の実体と変換ステータスを管理します。",
  },
];

export default function HomePage() {
  return (
    <main className="mx-auto flex w-full max-w-4xl flex-1 flex-col justify-center gap-10 px-6 py-16">
      <header className="space-y-4">
        <span className="inline-block rounded-full border border-zinc-300 bg-white px-3 py-1 text-xs font-medium tracking-wide text-zinc-700 dark:border-zinc-700 dark:bg-zinc-900 dark:text-zinc-300">
          Phase 1 (MVP) / Scaffold
        </span>
        <h1 className="text-3xl font-bold tracking-tight sm:text-4xl">
          COSM — Content Object Space Management
        </h1>
        <p className="max-w-2xl text-base leading-relaxed text-zinc-600 dark:text-zinc-400">
          「空間・物体・型」の 3 階層モデルでメディア資産を最適化する管理システムの Web UI
          です。現在は最小ひな形として稼働しています。
        </p>
      </header>

      <section className="grid gap-4 sm:grid-cols-3" aria-label="3階層データモデル">
        {tiers.map((tier) => (
          <div
            key={tier.name}
            className="rounded-lg border border-zinc-200 bg-white p-5 shadow-xs dark:border-zinc-800 dark:bg-zinc-900"
          >
            <h2 className="text-sm font-semibold">{tier.name}</h2>
            <p className="mt-2 text-sm leading-relaxed text-zinc-600 dark:text-zinc-400">
              {tier.description}
            </p>
          </div>
        ))}
      </section>

      <footer className="flex flex-wrap items-center gap-4 border-t border-zinc-200 pt-6 text-sm text-zinc-600 dark:border-zinc-800 dark:text-zinc-400">
        <Link
          href="/api/health"
          className="font-mono text-zinc-900 underline underline-offset-4 hover:text-zinc-600 dark:text-zinc-100 dark:hover:text-zinc-300"
        >
          GET /api/health
        </Link>
        <span>ヘルスチェックエンドポイント</span>
      </footer>
    </main>
  );
}
