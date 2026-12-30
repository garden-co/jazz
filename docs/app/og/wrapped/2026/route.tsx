import { readFile } from "node:fs/promises";
import path from "node:path";
import { ImageResponse } from "next/og";
import { jazzLogoSvg } from "@/components/brand/jazz-logo";

export const revalidate = false;

// The site's own heading font, as in the blog images (see app/og/blog).
const FONT_DIR = path.join(process.cwd(), "node_modules/@garden-co/design/fonts/jazz");

async function loadFonts() {
  const [regular, bold] = await Promise.all([
    readFile(path.join(FONT_DIR, "main-font-latin-400-normal.woff2")),
    readFile(path.join(FONT_DIR, "main-font-latin-700-normal.woff2")),
  ]);
  return [
    { name: "main_font", data: regular, weight: 400 as const },
    { name: "main_font", data: bold, weight: 700 as const },
  ];
}

const logoDataUrl = `data:image/svg+xml,${encodeURIComponent(jazzLogoSvg({ color: "#fff" }))}`;

const WIDTH = 1200;
const HEIGHT = 630;
const BLUE = "#146AFF";

// Keep in step with the figures on app/(home)/wrapped/2026/page.tsx.
const stats = [
  { value: "4,020", label: "pull requests merged" },
  { value: "75", label: "releases" },
  { value: "5", label: "client languages" },
];
const months = [26, 119, 201, 272, 154, 58, 83, 751, 718, 290, 1165, 183];
const busiest = Math.max(...months);

export async function GET() {
  const fonts = await loadFonts();

  return new ImageResponse(
    <div
      style={{
        width: "100%",
        height: "100%",
        display: "flex",
        flexDirection: "column",
        justifyContent: "space-between",
        padding: "48px 56px",
        backgroundColor: "#0A0C14",
        color: "#fff",
        fontFamily: "main_font",
      }}
    >
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <img src={logoDataUrl} width={150} height={50} style={{ display: "flex" }} />
        <span style={{ fontSize: "24px", color: "rgba(255,255,255,0.6)" }}>
          jazz.tools/wrapped/2026
        </span>
      </div>

      <div style={{ display: "flex", alignItems: "flex-end", justifyContent: "space-between" }}>
        <div style={{ display: "flex", flexDirection: "column" }}>
          <span
            style={{
              fontSize: "120px",
              fontWeight: 700,
              lineHeight: 0.95,
              letterSpacing: "-0.04em",
            }}
          >
            jazz wrapped
          </span>
          <span
            style={{
              fontSize: "120px",
              fontWeight: 700,
              lineHeight: 0.95,
              letterSpacing: "-0.04em",
              color: BLUE,
            }}
          >
            2026
          </span>
        </div>
        {/* Merged pull requests by month, January to December. */}
        <div style={{ display: "flex", alignItems: "flex-end", gap: "8px", height: "220px" }}>
          {months.map((count, i) => (
            <div
              key={i}
              style={{
                display: "flex",
                width: "22px",
                height: `${Math.max(6, Math.round((count / busiest) * 220))}px`,
                backgroundColor: count === busiest ? BLUE : "rgba(255,255,255,0.28)",
                borderRadius: "3px",
              }}
            />
          ))}
        </div>
      </div>

      <div style={{ display: "flex", gap: "56px" }}>
        {stats.map((stat) => (
          <div key={stat.label} style={{ display: "flex", flexDirection: "column" }}>
            <span style={{ fontSize: "56px", fontWeight: 700, letterSpacing: "-0.02em" }}>
              {stat.value}
            </span>
            <span style={{ fontSize: "24px", color: "rgba(255,255,255,0.7)" }}>{stat.label}</span>
          </div>
        ))}
      </div>
    </div>,
    { width: WIDTH, height: HEIGHT, fonts },
  );
}
