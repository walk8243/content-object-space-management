import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "COSM - Content Object Space Management",
  description: "Space / Object / Type 3階層モデルでメディア資産を最適化する管理システム",
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html lang="ja" className="h-full antialiased">
      <body className="min-h-full flex flex-col bg-zinc-50 text-zinc-900 dark:bg-zinc-950 dark:text-zinc-50">
        {children}
      </body>
    </html>
  );
}
