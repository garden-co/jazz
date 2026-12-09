import type { Metadata } from "next";
import { Heading } from "@astryxdesign/core/Heading";
import { Link as AstryxLink } from "@astryxdesign/core/Link";
import { Text } from "@astryxdesign/core/Text";
import { AppLink } from "@/components/design/app-link";
import { CodeWindow } from "@/components/home/code-window";
import { FrameworkLogos } from "@/components/home/framework-logos";
import { HeroPattern } from "@/components/home/hero-pattern";

export const metadata: Metadata = {
  title: "Jazz Wrapped 2026",
  description:
    "Jazz's 2026 in one page: a rewrite, two engine swaps, 3,959 merged pull requests and the first 2.0 beta.",
};

/*
 * Every figure on this page comes from garden-co/jazz (git history and the
 * GitHub API), counted on 9 December 2026 for 1 January to 9 December 2026.
 * Release dates follow /docs/changelog and the GitHub releases.
 */

const pr = (n: number) => `https://github.com/garden-co/jazz/pull/${n}`;
const nf = new Intl.NumberFormat("en-GB");

const stats = [
  { value: 3959, label: "pull requests merged" },
  { value: 73, label: "versions of jazz-tools published" },
  { value: 220, label: "pull requests just for performance" },
  { value: 5, label: "client languages: TypeScript, Rust, Swift, Kotlin and Go" },
  { value: 4, label: "ways to host your backend" },
  { value: 33, label: "example apps in the repo" },
];

const months = [
  ["Jan", 26],
  ["Feb", 119],
  ["Mar", 201],
  ["Apr", 272],
  ["May", 154],
  ["Jun", 58],
  ["Jul", 83],
  ["Aug", 751],
  ["Sep", 718],
  ["Oct", 290],
  ["Nov", 1165],
  ["Dec", 122],
] as const;
const busiest = Math.max(...months.map(([, count]) => count));

const monthNotes = [
  {
    title: "751 in August",
    body: "The month the new relational core landed, in one pull request of 3,290 commits.",
  },
  {
    title: "1,165 in November",
    body: "Jazz on SQLite, native clients, Cloudflare, then 2.0.0-beta.0 on 22 November.",
  },
  {
    title: "215 on 16 November",
    body: "The busiest single day, as the Rust and Swift clients caught up with TypeScript.",
  },
];

const saga: { when: string; title: string; body: string; kind?: "big" | "cut" }[] = [
  {
    when: "January",
    title: "A Rust core from scratch",
    body: "Object storage, sync, live queries and a relationship-based policy system, all in the first month.",
  },
  {
    when: "14 Feb",
    title: "SurrealKV and an OPFS B-tree",
    body: "RocksDB makes way for SurrealKV on servers and a hand-rolled B-tree in the browser's private file system.",
  },
  {
    when: "10 Mar",
    title: "All in on Fjall",
    body: "Including a fork that skips file locks on Android. Gone again by 7 April.",
  },
  {
    when: "Early April",
    title: "RocksDB and SQLite backends",
    body: "Both arrive as options behind storage feature flags.",
  },
  {
    when: "25 Jun",
    title: "The OPFS B-tree gets fast",
    body: "alpha.52: about five times faster reads and four times faster writes in the browser.",
  },
  {
    when: "23 Aug",
    title: "A new relational core",
    body: "Groove, an in-process database whose only query engine is incremental view maintenance, with all of Jazz built on top. +715,761 / −650,653 lines.",
    kind: "big",
  },
  {
    when: "23 Aug",
    title: "One shared worker per browser session",
    body: "Tab leader election retires: a SharedWorker owns storage and sync for every tab.",
  },
  {
    when: "27 Oct",
    title: "SQLite, and only SQLite",
    body: "Groove and every dual code path go: 537,474 lines deleted in one pull request.",
    kind: "cut",
  },
  {
    when: "Today",
    title: "SQLite everywhere",
    body: "On your servers, in Durable Objects, on Rivet, and in the browser on IndexedDB.",
  },
];

const hits = [
  {
    title: "The thin client",
    body: "The same Db API and React hooks in about 86 KB gzipped, with queries evaluated on your server. Go local-first only when you want it.",
    href: "/docs/setup/web-client/thin-client",
    pr: 4508,
  },
  {
    title: "End-to-end encryption",
    body: "One Rust implementation for every binding: encrypted cells, key rotation, and recovery across devices.",
    href: "/docs/e2ee/getting-started",
    pr: 5896,
  },
  {
    title: "Edit history",
    body: "Every table gets a history companion, so every past version of a row is one query away.",
    href: "/docs/reading/history",
    pr: 4166,
  },
  {
    title: "Collaborative rich text",
    body: "Move-aware merges on the server and stable anchors on the client. Values stay plain Markdown or HTML.",
    href: "/docs/writing/text",
    pr: 4497,
  },
  {
    title: "Large values as columns",
    body: "Files, JSON and long text in ordinary columns, with streaming writes, partial reads and streaming inside transactions.",
    href: "/docs/writing/writing-data",
    pr: 1706,
  },
  {
    title: "Deny by default",
    body: "A table with no policy denies reads and writes. Permissions are explicit, checked per query and testable.",
    href: "/docs/schemas/policies",
    pr: 3083,
  },
  {
    title: "Two kinds of transaction",
    body: "Mergeable transactions for local-first edits, serializable ones for invariants like stock counts and unique names.",
    href: "/docs/writing/transactions",
    pr: 724,
  },
  {
    title: "Drafts and branches",
    body: "Write on a branch, capture snapshots, and merge back with an ordinary transaction.",
    href: "/docs/recipes/drafts-and-branches",
    pr: 1324,
  },
  {
    title: "Readable app files",
    body: "jazz.app.json and jazz.permissions.json: one source of schema and permissions for every language.",
    href: "/docs/reference/app-files",
    pr: 5576,
  },
  {
    title: "The Inspector",
    body: "Browse tables, run queries and view your data as any user.",
    href: "/docs/tooling/inspector",
    pr: 165,
  },
  {
    title: "npm create jazz",
    body: "A scaffolder with starter templates, from an empty folder to a synced app in one command.",
    href: "/docs/setup/run-locally",
    pr: 524,
  },
  {
    title: "Cursor pagination",
    body: "Pass the last row to .after() and the query resumes exactly where the previous page ended.",
    href: "/docs/reading/filters-and-sorting",
    pr: 6600,
  },
];

const historyCode = `// Every past version of a task, newest first
const versions = await db.all(
  app.$history.tasks
    .where({ id: taskId })
    .orderBy("$acceptedAt", "desc")
    .select("title", "$acceptedAt", "$transactionId"),
);`;

const pagingCode = `const newest = app.messages.orderBy("sentAt", "desc").limit(50);

const firstPage = await db.all(newest);
const lastRow = firstPage.at(-1);

// Resumes right after lastRow, even when timestamps tie
const nextPage = lastRow ? await db.all(newest.after(lastRow)) : [];`;

const biggest = [
  {
    pr: 1094,
    title: "A new relational core",
    meta: "23 Aug · 1,876 files · 3,290 commits",
    added: 715761,
    removed: 650653,
  },
  {
    pr: 4190,
    title: "SQLite engine only",
    meta: "27 Oct · 959 files",
    added: 71184,
    removed: 537474,
  },
  {
    pr: 6407,
    title: "End-to-end encryption joins main",
    meta: "27 Nov · 774 files",
    added: 166116,
    removed: 6226,
  },
  {
    pr: 5576,
    title: "App files as the single source of truth",
    meta: "15 Nov · 1,583 files",
    added: 51880,
    removed: 89000,
  },
  {
    pr: 316,
    title: "TypeScript-only schemas",
    meta: "29 Mar · 530 files",
    added: 17882,
    removed: 32665,
  },
];

const hosts = [
  { label: "Your own server", href: "/docs/setup/deployment/own-server" },
  { label: "Vercel", href: "/docs/setup/deployment/vercel" },
  {
    label: "Cloudflare Durable Objects",
    href: "/docs/setup/deployment/cloudflare-durable-objects",
  },
  { label: "Rivet", href: "/docs/setup/deployment/rivet" },
];

const releaseCount = { alphas: 64, betas: 9 };

const milestones = [
  { version: "alpha.7", date: "26 Feb", body: "The first release in the changelog." },
  {
    version: "alpha.60",
    date: "7 Nov",
    body: "Jazz on SQLite, the first step towards serverless and self-hosting.",
    href: "/blog/jazz-2-alpha-60",
  },
  {
    version: "alpha.66",
    date: "17 Nov",
    body: "Experimental clients in Rust, Swift, Kotlin and Go, from one code generator.",
  },
  { version: "beta.0", date: "22 Nov", body: "Jazz 2 goes beta." },
];

function SectionTitle({ kicker, title, id }: { kicker: string; title: string; id: string }) {
  return (
    <div className="grid gap-3">
      <p className="wrapped-kicker">{kicker}</p>
      <Heading level={2} type="display-2" id={id} className="home-anchor wrapped-title">
        {title}
      </Heading>
    </div>
  );
}

export default function Wrapped2026Page() {
  return (
    <div className="w-full">
      <section className="home-hero wrapped-hero w-full">
        <HeroPattern className="home-hero-pattern" />
        <div aria-hidden className="home-hero-fade" />
        <div className="home-container relative flex h-full items-end">
          <div className="w-full max-w-[52rem] space-y-6 pb-2 sm:space-y-10">
            <p className="wrapped-kicker">1 January to 9 December 2026</p>
            <Heading level={1} type="display-1">
              <span className="block">jazz</span>
              <span className="block -ml-[0.04em]">wrapped</span>
              <span className="block wrapped-year">2026</span>
            </Heading>
            <Text as="p" display="block" className="max-w-[40em] text-xl leading-relaxed">
              This year Jazz was rebuilt from an empty repository into a relational database that
              runs in your own cloud. One rewrite, two engine swaps, 3,959 merged pull requests and
              a beta. Here&apos;s how it went.
            </Text>
          </div>
        </div>
      </section>

      <section className="wrapped-band wrapped-band-blue" aria-labelledby="numbers">
        <div className="home-container">
          <SectionTitle id="numbers" kicker="The year in numbers" title="we shipped. a lot." />
          <div className="wrapped-stats">
            {stats.map((stat) => (
              <div key={stat.label} className="wrapped-stat">
                <span className="wrapped-stat-value">{nf.format(stat.value)}</span>
                <span className="wrapped-stat-label">{stat.label}</span>
              </div>
            ))}
          </div>
        </div>
      </section>

      <section className="home-section">
        <div className="home-container">
          <SectionTitle
            id="months"
            kicker="Merged pull requests by month"
            title="slow burn, then november"
          />
          <div
            className="wrapped-months"
            role="img"
            aria-label={`Merged pull requests per month in 2026: ${months
              .map(([month, count]) => `${month} ${nf.format(count)}`)
              .join(", ")} (December to the 9th).`}
          >
            {months.map(([month, count]) => (
              <div key={month} className="wrapped-month" data-hot={count > 700 || undefined}>
                <span className="wrapped-month-value">{nf.format(count)}</span>
                <span
                  className="wrapped-month-bar"
                  style={{ height: `${((count / busiest) * 85).toFixed(1)}%` }}
                />
                <span className="wrapped-month-label">{month}</span>
              </div>
            ))}
          </div>
          <div className="wrapped-notes">
            {monthNotes.map((note) => (
              <div key={note.title} className="wrapped-note">
                <Heading level={3}>{note.title}</Heading>
                <Text as="p" display="block" color="secondary" className="mt-2">
                  {note.body}
                </Text>
              </div>
            ))}
          </div>
        </div>
      </section>

      <section className="wrapped-band wrapped-band-ink" aria-labelledby="storage">
        <div className="home-container">
          <SectionTitle id="storage" kicker="The plot twist" title="the storage saga" />
          <p className="wrapped-lede">
            Most databases pick a storage engine once. Jazz went through RocksDB, SurrealKV, an OPFS
            B-tree, Fjall, Groove and IndexedDB this year, then landed on the one everyone already
            trusts.
          </p>
          <ol className="wrapped-saga">
            {saga.map((step) => (
              <li key={`${step.when}-${step.title}`} data-kind={step.kind}>
                <time>{step.when}</time>
                <div>
                  <h3>{step.title}</h3>
                  <p>{step.body}</p>
                </div>
              </li>
            ))}
          </ol>
        </div>
      </section>

      <section className="home-section">
        <div className="home-container">
          <SectionTitle id="hits" kicker="Headline features" title="the hits" />
          <div className="wrapped-cards">
            {hits.map((hit) => (
              <article key={hit.title} className="wrapped-card">
                <Heading level={3}>{hit.title}</Heading>
                <Text as="p" display="block" color="secondary">
                  {hit.body}
                </Text>
                <div className="wrapped-card-links">
                  <AppLink href={hit.href} className="font-medium">
                    Docs →
                  </AppLink>
                  <AstryxLink href={pr(hit.pr)} className="wrapped-mono">
                    #{hit.pr}
                  </AstryxLink>
                </div>
              </article>
            ))}
          </div>
        </div>
      </section>

      <section className="home-section home-section-continued">
        <div className="home-container">
          <Heading level={2} type="display-3" id="in-code" className="home-anchor">
            Two of them, in code
          </Heading>
          <div className="home-code-pair mt-6">
            <CodeWindow files={[{ name: "history.ts", language: "ts", code: historyCode }]} />
            <CodeWindow files={[{ name: "pagination.ts", language: "ts", code: pagingCode }]} />
          </div>
        </div>
      </section>

      <section className="wrapped-band wrapped-band-periwinkle" aria-labelledby="biggest">
        <div className="home-container">
          <SectionTitle id="biggest" kicker="Biggest pull requests" title="the top tracks" />
          <p className="wrapped-lede">
            By lines changed. Long-running branches inflate these, so read them as how much moved,
            not how much was typed.
          </p>
          <ol className="wrapped-top">
            {biggest.map((item) => (
              <li key={item.pr}>
                <div>
                  <h3>
                    <a href={pr(item.pr)}>{item.title}</a>
                  </h3>
                  <p>
                    #{item.pr} · {item.meta}
                  </p>
                </div>
                <div className="wrapped-diff">
                  <span className="wrapped-added">+{nf.format(item.added)}</span>
                  <span className="wrapped-removed">−{nf.format(item.removed)}</span>
                </div>
              </li>
            ))}
          </ol>
        </div>
      </section>

      <section className="home-section">
        <div className="home-container wrapped-split">
          <div>
            <SectionTitle id="runs-on" kicker="Runs on" title="everywhere, by december" />
            <Text as="p" display="block" type="large" color="secondary" className="mt-4">
              Jazz started the year as a Rust core with a TypeScript client. It ends it with
              clients for every major web framework, React Native and NitroUI, and experimental
              native clients in Rust, Swift, Kotlin and Go.
            </Text>
            <div className="mt-8">
              <FrameworkLogos />
            </div>
          </div>
          <div>
            <Heading level={3}>And your backend runs on</Heading>
            <ul className="wrapped-hosts">
              {hosts.map((host) => (
                <li key={host.href}>
                  <AppLink href={host.href}>{host.label} →</AppLink>
                </li>
              ))}
            </ul>
          </div>
        </div>
      </section>

      <section className="wrapped-band wrapped-band-ink" aria-labelledby="releases">
        <div className="home-container">
          <SectionTitle id="releases" kicker="Releases" title="73 versions later" />
          <p className="wrapped-lede">
            From 2.0.0-alpha.7 in February to 2.0.0-beta.8 in December. Each bar is one version;
            the mint ones are betas.
          </p>
          <div
            className="wrapped-releases"
            role="img"
            aria-label={`${releaseCount.alphas} alpha versions, then ${releaseCount.betas} beta versions`}
          >
            {Array.from({ length: releaseCount.alphas + releaseCount.betas }, (_, index) => (
              <span key={index} data-beta={index >= releaseCount.alphas || undefined} />
            ))}
          </div>
          <div className="wrapped-notes">
            {milestones.map((milestone) => (
              <div key={milestone.version} className="wrapped-note">
                <h3>{milestone.version}</h3>
                <p className="wrapped-mono">{milestone.date}</p>
                <p>
                  {milestone.body}{" "}
                  {milestone.href ? (
                    <AppLink href={milestone.href} color="inherit">
                      Read the post →
                    </AppLink>
                  ) : null}
                </p>
              </div>
            ))}
          </div>
          <p className="mt-8">
            <AppLink href="/docs/changelog" color="inherit" className="font-medium">
              Every release in the changelog →
            </AppLink>
          </p>
        </div>
      </section>

      <section className="home-section home-cta">
        <div className="home-container grid gap-6">
          <Heading level={2} type="display-2">
            see you in 2027
          </Heading>
          <Text as="p" display="block" type="large" color="secondary" className="max-w-[40em]">
            Start your next app with <code>npm create jazz</code>, read the{" "}
            <AppLink href="/docs/setup/run-locally">quickstart</AppLink>, follow the{" "}
            <AstryxLink href="https://github.com/garden-co/jazz/milestones">roadmap</AstryxLink>{" "}
            or come and say hello on the{" "}
            <AstryxLink href="https://discord.gg/RN9UKh52be">Jazz Discord</AstryxLink>.
          </Text>
          <Text as="p" display="block" type="supporting" color="secondary" className="max-w-[60em]">
            Figures come from the garden-co/jazz repository and the GitHub API, counted on 9
            December 2026 for pull requests merged from 1 January to 9 December 2026.
          </Text>
        </div>
      </section>
    </div>
  );
}
