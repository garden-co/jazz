import type { Metadata } from "next";
import { Heading } from "@astryxdesign/core/Heading";
import { Link as AstryxLink } from "@astryxdesign/core/Link";
import { Text } from "@astryxdesign/core/Text";
import { AppLink } from "@/components/design/app-link";
import { AgentPrompt } from "@/components/home/agent-prompt";
import { CodeWindow } from "@/components/home/code-window";
import { FrameworkLogos } from "@/components/home/framework-logos";
import { HeroPattern } from "@/components/home/hero-pattern";
import { quickstart, quickstartDisplay } from "@/lib/quickstart";

export const metadata: Metadata = {
  title: "Jazz Wrapped 2026",
  description:
    "Jazz's 2026 in one page: a rebuilt relational database, 4,020 merged pull requests and the first 2.0 beta.",
  openGraph: {
    title: "Jazz Wrapped 2026",
    url: "/wrapped/2026",
    type: "article",
    images: [{ url: "/og/wrapped/2026", width: 1200, height: 630, alt: "Jazz Wrapped 2026" }],
  },
  twitter: { card: "summary_large_image", images: ["/og/wrapped/2026"] },
};

/*
 * Every figure on this page comes from garden-co/jazz (git history and the
 * GitHub API), counted on 15 December 2026 for 1 January to 15 December 2026.
 * Release dates follow /docs/changelog and the GitHub releases.
 */

const pr = (n: number) => `https://github.com/garden-co/jazz/pull/${n}`;
const nf = new Intl.NumberFormat("en-GB");

const stats = [
  { value: 4020, label: "pull requests merged" },
  { value: 75, label: "versions of jazz-tools published" },
  { value: 231, label: "pull requests just for performance" },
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
  ["Dec", 183],
] as const;
const busiest = Math.max(...months.map(([, count]) => count));

const monthNotes = [
  {
    title: "751 in August",
    body: "The summer of speed: new query, storage and browser runtimes, benchmarked side by side.",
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

const saga: { when: string; title: string; body: string; kind?: "big" }[] = [
  {
    when: "January",
    title: "A Rust core from scratch",
    body: "Storage, sync, live queries and relation-based permissions, all in the first month.",
  },
  {
    when: "February",
    title: "Purpose-built stores",
    body: "SurrealKV on servers and our own B-tree on the browser's private file system, to see how far a store built for Jazz could go.",
  },
  {
    when: "March",
    title: "Embedded Rust storage",
    body: "Fjall, an embedded store written in Rust, running all the way down to Android.",
  },
  {
    when: "April",
    title: "RocksDB and SQLite, head to head",
    body: "Both behind feature flags, benchmarked against each other on real app workloads.",
  },
  {
    when: "June",
    title: "Browser storage, tuned",
    body: "alpha.52 made our browser B-tree about five times faster to read and four times faster to write.",
  },
  {
    when: "August",
    title: "Incremental view maintenance",
    body: "Groove, an engine that keeps every live query up to date incrementally, with all of Jazz built on top of it.",
  },
  {
    when: "October",
    title: "Everything we learnt, on SQLite",
    body: "The fastest ideas from every experiment, rebuilt on the most battle-tested database there is, with one code path to make fast.",
  },
  {
    when: "Today",
    title: "SQLite everywhere",
    body: "The same tuned engine on your servers, in Durable Objects, on Rivet, and in the browser on IndexedDB.",
    kind: "big",
  },
];

const hits = [
  {
    title: "A fast storage engine",
    body: "SQLite, tuned for Jazz, under every core: on your servers, in Durable Objects and in the browser, with one code path to keep fast.",
    href: "/docs/how-jazz-works",
  },
  {
    title: "Reactive queries",
    body: "Live queries from your backend or straight from a component, with filters, joins and includes. Results update the moment anyone writes.",
    href: "/docs/reading/queries",
  },
  {
    title: "Relation-based access control",
    body: "Policies follow your data's relations, such as who is in a chat or owns a project. Checked on every query, denied by default, and testable.",
    href: "/docs/schemas/policies",
  },
  {
    title: "Post-quantum end-to-end encryption",
    body: "One Rust implementation in every client, with post-quantum keys by default for new apps, so traffic recorded today can't be decrypted later. Key rotation and recovery across devices included.",
    href: "/docs/e2ee/getting-started",
  },
  {
    title: "Large values, streamed",
    body: "Files, JSON and long text are ordinary columns. Stream them in and out, or read just part of one, even inside a transaction.",
    href: "/docs/writing/writing-data",
  },
  {
    title: "Simpler infrastructure",
    body: "Jazz runs inside your backend as a library, on Vercel, Cloudflare, Rivet or your own server. No database server to run, and no extra vendors for blobs or real-time.",
    href: "/docs/why-jazz",
  },
  {
    title: "The thin client",
    body: "The same Db API and React hooks in about 86 KB gzipped, with queries run on your server. Go local-first only where you want it.",
    href: "/docs/setup/web-client/thin-client",
  },
  {
    title: "Rich text that merges",
    body: "Concurrent edits merge on the server, moves included, while values stay plain Markdown or HTML for any editor.",
    href: "/docs/writing/text",
  },
];

const alsoNew = [
  {
    title: "Edit history",
    body: "Every past version of a row, one query away, and you choose who can see it",
    href: "/docs/reading/history",
  },
  {
    title: "Two kinds of transaction",
    body: "Mergeable for local-first, serializable for invariants",
    href: "/docs/writing/transactions",
  },
  {
    title: "Drafts and branches",
    body: "Write on a branch, then merge it back",
    href: "/docs/recipes/drafts-and-branches",
  },
  {
    title: "Cursor pagination",
    body: "Resume a sorted query exactly where the last page ended",
    href: "/docs/reading/filters-and-sorting",
  },
  {
    title: "The Inspector",
    body: "Browse your data and view it as any user",
    href: "/docs/tooling/inspector",
  },
  {
    title: "Hard delete",
    body: "Erase a row and every past version of it, for erasure requests",
    href: "/docs/writing/truncate-and-erase",
  },
  {
    title: "A lighter browser build",
    body: "About 24% smaller gzipped for local-first apps without encryption",
    href: "/docs/setup/web-client/local-first-client",
  },
];

const stackSchemaCode = `import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  projects: s.table({ name: s.string(), owner_id: s.uuid() }),
  tasks: s.table(
    { title: s.string(), done: s.boolean(), projectId: s.uuid() },
    { project: s.rel("projects", "projectId") },
  ),
});

const { definePermissions, session, allowedTo } = schema;

export const permissions = definePermissions({
  projects: {
    read: { owner_id: session.user },
    insert: { owner_id: session.user },
  },
  // Tasks follow their project: no separate rules to keep in sync
  tasks: {
    read: (task) => allowedTo.read(task.project),
    insert: (task) => allowedTo.read(task.project),
    update: (task) => allowedTo.read(task.project),
  },
});`;

const stackComponentCode = `import { useAll } from "jazz-tools/react";
import { app } from "./jazz.generated";

export function OpenTasks() {
  // Live: updates as anyone writes, and only ever
  // returns tasks this user is allowed to read
  const { data: tasks = [], db } = useAll(
    app.tasks.where({ done: false }).include({ project: true }),
  );

  return tasks.map((task) => (
    <label key={task.id}>
      <input type="checkbox"
        onChange={() => db.update(app.tasks, task.id, { done: true })} />
      {task.title} <small>{task.project?.name}</small>
    </label>
  ));
}`;

const biggest = [
  {
    pr: 4190,
    title: "Jazz on SQLite",
    meta: "27 Oct · 959 files",
    added: 71184,
    removed: 537474,
  },
  {
    pr: 6407,
    title: "End-to-end encryption",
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
    pr: 4166,
    title: "Edit history",
    meta: "22 Oct · 107 files",
    added: 7789,
    removed: 868,
  },
  {
    pr: 4497,
    title: "Rich text merging",
    meta: "3 Nov · 67 files",
    added: 6204,
    removed: 44,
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

const releaseCount = { alphas: 64, betas: 11 };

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
            <p className="wrapped-kicker">1 January to 15 December 2026</p>
            <Heading level={1} type="display-1">
              <span className="block">jazz</span>
              <span className="block -ml-[0.04em]">wrapped</span>
              <span className="block wrapped-year">2026</span>
            </Heading>
            <Text
              as="p"
              display="block"
              className="wrapped-hero-lede max-w-[40em] text-xl leading-relaxed"
            >
              This year Jazz was rebuilt from an empty repository into a relational database that
              runs in your own cloud: reactive, permissioned, post-quantum encrypted end to end,
              and fast on every platform. 4,020 merged pull requests and a beta later, here&apos;s
              how it went.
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
              .join(", ")} (December to the 15th).`}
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
          <SectionTitle id="storage" kicker="Under the hood" title="the search for speed" />
          <p className="wrapped-lede">
            We wanted the fastest way to run Jazz on every platform, so we didn&apos;t stop at the
            first engine that worked. This year we built and benchmarked purpose-built stores,
            embedded Rust databases, RocksDB, SQLite and an incremental query engine, then put
            everything we learnt into one engine on SQLite.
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
          <SectionTitle id="hits" kicker="What Jazz does today" title="the hits" />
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
                </div>
              </article>
            ))}
          </div>
          <Heading level={3} className="mt-12">
            And also new this year
          </Heading>
          <ul className="wrapped-also">
            {alsoNew.map((item) => (
              <li key={item.title}>
                <AppLink href={item.href} className="font-medium">
                  {item.title} →
                </AppLink>
                <Text as="p" display="block" color="secondary">
                  {item.body}
                </Text>
              </li>
            ))}
          </ul>
        </div>
      </section>

      <section className="home-section home-section-continued">
        <div className="home-container">
          <Heading level={2} type="display-3" id="in-code" className="home-anchor">
            The year in one app
          </Heading>
          <Text as="p" display="block" className="mt-4 max-w-[40em]">
            A schema, permissions that follow its relations, and a live query from a component.
          </Text>
          <div className="mt-6">
            <CodeWindow
              files={[
                { name: "schema.ts", language: "ts", code: stackSchemaCode },
                { name: "open-tasks.tsx", language: "tsx", code: stackComponentCode },
              ]}
            />
          </div>
        </div>
      </section>

      <section className="wrapped-band wrapped-band-periwinkle" aria-labelledby="biggest">
        <div className="home-container">
          <SectionTitle id="biggest" kicker="Big pull requests" title="the top tracks" />
          <p className="wrapped-lede">
            Five of the biggest pull requests behind what ships today, by lines changed.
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
          <SectionTitle id="releases" kicker="Releases" title="75 versions later" />
          <p className="wrapped-lede">
            From 2.0.0-alpha.7 in February to 2.0.0-beta.10 in December. Each bar is one version;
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
        <div className="home-container grid gap-8 lg:grid-cols-12 lg:items-start">
          <div className="lg:col-span-6">
            <Heading level={2} type="display-2">
              see you in 2027
            </Heading>
            <Text as="p" display="block" type="large" color="secondary" className="mt-4">
              Start your next app with your coding agent: paste this in and it sets Jazz up in your
              backend, for a new project or one you already have.
            </Text>
            <Text as="p" display="block" color="secondary" className="mt-4">
              Or have it run <code>npm create jazz</code>. Read the{" "}
              <AppLink href="/docs/setup/run-locally">quickstart</AppLink>, follow the{" "}
              <AstryxLink href="https://github.com/garden-co/jazz/milestones">roadmap</AstryxLink>{" "}
              or come and say hello on the{" "}
              <AstryxLink href="https://discord.gg/RN9UKh52be">Jazz Discord</AstryxLink>.
            </Text>
          </div>
          <div className="flex flex-col gap-4 lg:col-span-6 lg:items-end">
            <AgentPrompt quickstart={quickstart} display={quickstartDisplay} />
          </div>
          <Text
            as="p"
            display="block"
            type="supporting"
            color="secondary"
            className="lg:col-span-12"
          >
            Figures come from the garden-co/jazz repository and the GitHub API, counted on 15
            December 2026 for pull requests merged from 1 January to 15 December 2026.
          </Text>
        </div>
      </section>
    </div>
  );
}
