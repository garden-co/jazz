import { readFile } from "node:fs/promises";
import path from "node:path";
import { notFound } from "next/navigation";
import { ImageResponse } from "next/og";
import { jazzLogoDataUrl, loadOgFonts } from "@/lib/og";
import { blogSource } from "@/lib/source";

export const revalidate = false;

const WIDTH = 1200;
const HEIGHT = 630;

// A post's hero image (a path under `public/`) as a data URL, so the image
// renders at build time without fetching the site itself.
async function heroDataUrl(image: string): Promise<string> {
  const file = await readFile(path.join(process.cwd(), "public", image));
  const ext = path.extname(image).slice(1).toLowerCase();
  const mime = ext === "jpg" ? "jpeg" : ext;
  return `data:image/${mime};base64,${file.toString("base64")}`;
}

export async function GET(_req: Request, { params }: RouteContext<"/og/blog/[slug]">) {
  const { slug } = await params;
  const page = blogSource.getPage([slug]);
  if (!page || !page.data.image) notFound();

  const [fonts, hero] = await Promise.all([loadOgFonts(), heroDataUrl(page.data.image)]);
  const { title, description } = page.data;

  return new ImageResponse(
    <div
      style={{
        width: "100%",
        height: "100%",
        display: "flex",
        position: "relative",
        backgroundColor: "#000",
        fontFamily: "Inter",
      }}
    >
      <img
        src={hero}
        width={WIDTH}
        height={HEIGHT}
        style={{ position: "absolute", top: 0, left: 0, objectFit: "cover" }}
      />
      <div
        style={{
          position: "relative",
          width: "100%",
          height: "100%",
          display: "flex",
          flexDirection: "column",
          justifyContent: "space-between",
          padding: "56px 64px",
        }}
      >
        <img src={jazzLogoDataUrl} width={160} height={60} style={{ display: "flex" }} />
        <div style={{ display: "flex", flexDirection: "column", gap: "20px", maxWidth: "1000px" }}>
          <span
            style={{
              fontSize: title.length > 50 ? "56px" : "64px",
              fontWeight: 600,
              color: "#fff",
              lineHeight: 1.1,
              letterSpacing: "-0.025em",
              textShadow: "0 2px 16px rgba(0,0,0,0.6)",
            }}
          >
            {title}
          </span>
          {description ? (
            <span
              style={{
                fontSize: "26px",
                color: "rgba(255,255,255,0.85)",
                lineHeight: 1.4,
                textShadow: "0 1px 12px rgba(0,0,0,0.6)",
              }}
            >
              {description.length > 160 ? description.slice(0, 157) + "..." : description}
            </span>
          ) : null}
        </div>
      </div>
    </div>,
    { width: WIDTH, height: HEIGHT, fonts },
  );
}

export function generateStaticParams(): { slug: string }[] {
  return blogSource
    .getPages()
    .filter((page) => page.data.image)
    .map((page) => ({ slug: page.slugs[0] }));
}
