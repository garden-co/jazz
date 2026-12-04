import { getPageImage, source } from "@/lib/source";
import { notFound } from "next/navigation";
import { ImageResponse } from "next/og";
import { jazzLogoDataUrl, loadOgFonts } from "@/lib/og";

export const revalidate = false;

export async function GET(_req: Request, { params }: RouteContext<"/og/docs/[...slug]">) {
  const { slug } = await params;
  const page = source.getPage(slug.slice(0, -1));
  if (!page) notFound();

  const fonts = await loadOgFonts();

  const title = page.data.title;
  const description = page.data.description ?? "";

  // Build breadcrumb from slug segments
  const segments = slug.slice(0, -1);
  const breadcrumb = segments
    .map((s: string) => s.replace(/-/g, " ").replace(/\b\w/g, (c: string) => c.toUpperCase()))
    .join(" / ");

  return new ImageResponse(
    <div
      style={{
        width: "100%",
        height: "100%",
        display: "flex",
        position: "relative",
        overflow: "hidden",
        backgroundColor: "#0e0e11",
        fontFamily: "Inter",
      }}
    >
      {/* Ambient glow — top right */}
      <div
        style={{
          position: "absolute",
          top: "-120px",
          right: "-80px",
          width: "600px",
          height: "600px",
          borderRadius: "50%",
          background:
            "radial-gradient(circle, rgba(20,106,255,0.18) 0%, rgba(20,106,255,0.04) 50%, transparent 70%)",
          display: "flex",
        }}
      />

      {/* Secondary glow — bottom left */}
      <div
        style={{
          position: "absolute",
          bottom: "-200px",
          left: "-100px",
          width: "500px",
          height: "500px",
          borderRadius: "50%",
          background: "radial-gradient(circle, rgba(20,106,255,0.08) 0%, transparent 60%)",
          display: "flex",
        }}
      />

      {/* Sync arcs — concentric ring fragments */}
      {[220, 300, 390, 490].map((size, i) => (
        <div
          key={i}
          style={{
            position: "absolute",
            top: `${-size / 2 + 80}px`,
            right: `${-size / 2 + 160}px`,
            width: `${size}px`,
            height: `${size}px`,
            borderRadius: "50%",
            border: `1px solid rgba(20,106,255,${0.15 - i * 0.03})`,
            display: "flex",
          }}
        />
      ))}

      {/* Dotted grid — subtle texture */}
      <div
        style={{
          position: "absolute",
          top: "0",
          left: "0",
          width: "100%",
          height: "100%",
          display: "flex",
          flexWrap: "wrap",
          opacity: 0.25,
        }}
      >
        {Array.from({ length: 12 }).map((_, row) =>
          Array.from({ length: 24 }).map((_, col) => (
            <div
              key={`${row}-${col}`}
              style={{
                width: "50px",
                height: "52.5px",
                display: "flex",
                alignItems: "center",
                justifyContent: "center",
              }}
            >
              <div
                style={{
                  width: "1.5px",
                  height: "1.5px",
                  borderRadius: "50%",
                  backgroundColor: "rgba(255,255,255,0.15)",
                  display: "flex",
                }}
              />
            </div>
          )),
        )}
      </div>

      {/* Bottom border accent */}
      <div
        style={{
          position: "absolute",
          bottom: "0",
          left: "0",
          width: "100%",
          height: "3px",
          background:
            "linear-gradient(90deg, #146aff 0%, rgba(180,65,235,0.6) 50%, rgba(20,106,255,0.1) 100%)",
          display: "flex",
        }}
      />

      {/* Content layer */}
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
        {/* Top: Jazz logo */}
        <img src={jazzLogoDataUrl} width={160} height={60} style={{ display: "flex" }} />

        {/* Middle: Title + description */}
        <div
          style={{
            display: "flex",
            flexDirection: "column",
            gap: "16px",
            maxWidth: "900px",
          }}
        >
          {breadcrumb && (
            <span
              style={{
                fontSize: "15px",
                color: "rgba(20,106,255,0.8)",
                letterSpacing: "0.03em",
              }}
            >
              {breadcrumb}
            </span>
          )}
          <span
            style={{
              fontSize: title.length > 40 ? "42px" : "52px",
              fontWeight: 600,
              color: "#f9f8f7",
              lineHeight: 1.15,
              letterSpacing: "-0.025em",
            }}
          >
            {title}
          </span>
          {description && (
            <span
              style={{
                fontSize: "20px",
                color: "rgba(187,186,185,0.75)",
                lineHeight: 1.5,
                maxWidth: "750px",
              }}
            >
              {description.length > 140 ? description.slice(0, 137) + "..." : description}
            </span>
          )}
        </div>

        {/* Bottom: tagline */}
        <div
          style={{
            display: "flex",
            alignItems: "center",
            gap: "8px",
          }}
        >
          <span
            style={{
              fontSize: "14px",
              color: "rgba(187,186,185,0.35)",
              letterSpacing: "0.02em",
            }}
          >
            jazz.tools
          </span>
        </div>
      </div>
    </div>,
    {
      width: 1200,
      height: 630,
      fonts,
    },
  );
}

export function generateStaticParams() {
  return source.getPages().map((page) => ({
    lang: page.locale,
    slug: getPageImage(page).segments,
  }));
}
