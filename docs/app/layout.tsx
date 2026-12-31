import type { Metadata } from "next";
import { RootProvider } from "fumadocs-ui/provider/next";
import { Analytics } from "@vercel/analytics/next";
import { CopyTracker } from "@/components/site/copy-tracker";
import "@garden-co/design/jazz/fonts.css";
import "./global.css";
import { siteUrl } from "@/lib/site-url";

export const metadata: Metadata = {
  metadataBase: new URL(siteUrl),
  alternates: {
    types: {
      "application/rss+xml": [
        {
          title: "Jazz Blog",
          url: "/rss.xml",
        },
      ],
    },
  },
};

export default function Layout({ children }: LayoutProps<"/">) {
  return (
    <html lang="en" suppressHydrationWarning>
      <body className="flex min-h-screen flex-col">
        {/* Site search is the Astryx command palette in the top nav. */}
        <RootProvider search={{ enabled: false }}>{children}</RootProvider>
        <Analytics />
        <CopyTracker />
      </body>
    </html>
  );
}
