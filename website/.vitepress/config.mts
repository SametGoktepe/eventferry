import { copyFileSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { defineConfig, type HeadConfig, type PageData } from "vitepress";

const BASE = "/eventferry/";
const SITE_URL = `https://sametgoktepe.github.io${BASE}`;
const REPO_URL = "https://github.com/SametGoktepe/eventferry";
const DESCRIPTION =
  "Transactional outbox for Node.js and TypeScript: write data and events in one database transaction and relay them to Kafka or Redpanda.";

/** Absolute URL of a page, matching the clean URLs GitHub Pages serves. */
const pageUrl = (relativePath: string): string =>
  SITE_URL + relativePath.replace(/(^|\/)index\.md$/, "$1").replace(/\.md$/, "");

const SOFTWARE = {
  "@type": "SoftwareSourceCode",
  "@id": `${SITE_URL}#software`,
  name: "eventferry",
  description: DESCRIPTION,
  url: SITE_URL,
  codeRepository: REPO_URL,
  programmingLanguage: "TypeScript",
  runtimePlatform: "Node.js",
  license: "https://opensource.org/licenses/MIT",
  author: { "@type": "Person", name: "Samet GOKTEPE", url: "https://github.com/SametGoktepe" },
};

/** schema.org JSON-LD: the library on the home page, an article with breadcrumbs everywhere else. */
function jsonLd(pageData: PageData, url: string, title: string, description: string): string {
  const website = { "@type": "WebSite", "@id": `${SITE_URL}#website`, name: "eventferry", url: SITE_URL };
  const graph =
    pageData.relativePath === "index.md"
      ? [website, SOFTWARE]
      : [
          {
            "@type": "TechArticle",
            headline: title,
            description,
            url,
            ...(pageData.lastUpdated ? { dateModified: new Date(pageData.lastUpdated).toISOString() } : {}),
            author: SOFTWARE.author,
            isPartOf: { "@id": website["@id"] },
            about: { "@id": SOFTWARE["@id"] },
          },
          {
            "@type": "BreadcrumbList",
            itemListElement: [
              { "@type": "ListItem", position: 1, name: "eventferry", item: SITE_URL },
              { "@type": "ListItem", position: 2, name: title, item: url },
            ],
          },
        ];
  // Escape "<" so page text can never close the <script> tag early.
  return JSON.stringify({ "@context": "https://schema.org", "@graph": graph }).replace(/</g, "\\u003c");
}

/** Every page's Markdown source, for llms-full.txt and the per-page .md copies AI tools fetch. */
function publishMarkdown(srcDir: string, outDir: string): void {
  const pages = readdirSync(srcDir).filter((f) => f.endsWith(".md")).sort();
  for (const f of pages) copyFileSync(join(srcDir, f), join(outDir, f));
  const full = pages
    .map((f) => `<!-- Source: ${pageUrl(f)} -->\n\n${readFileSync(join(srcDir, f), "utf8")}`)
    .join("\n\n---\n\n");
  writeFileSync(join(outDir, "llms-full.txt"), full);
}

export default defineConfig({
  lang: "en-US",
  title: "eventferry",
  titleTemplate: ":title | eventferry",
  description: DESCRIPTION,
  base: BASE,
  cleanUrls: true,
  // Git dates feed <lastmod> in the sitemap, the visible "Last updated" line and JSON-LD dateModified.
  lastUpdated: true,
  sitemap: { hostname: SITE_URL },

  head: [
    ["link", { rel: "icon", type: "image/svg+xml", href: `${BASE}logo.svg` }],
    ["link", { rel: "icon", type: "image/png", href: `${BASE}icon.png` }],
    ["meta", { name: "theme-color", content: "#103F40" }],
    ["meta", { property: "og:type", content: "website" }],
    ["meta", { property: "og:site_name", content: "eventferry" }],
    ["meta", { property: "og:image", content: `${SITE_URL}og-image.png` }],
    ["meta", { property: "og:image:width", content: "1200" }],
    ["meta", { property: "og:image:height", content: "630" }],
    ["meta", { name: "twitter:card", content: "summary_large_image" }],
    ["meta", { name: "twitter:image", content: `${SITE_URL}og-image.png` }],
  ],

  // Per-page canonical URL and social tags, merged into the page's frontmatter.
  transformPageData(pageData) {
    const url = pageUrl(pageData.relativePath);
    const title = pageData.frontmatter.title ?? pageData.title;
    const description = pageData.frontmatter.description ?? DESCRIPTION;
    const head: HeadConfig[] = [
      ...(pageData.frontmatter.head ?? []),
      ["link", { rel: "canonical", href: url }],
      ["meta", { property: "og:url", content: url }],
      ["meta", { property: "og:title", content: title }],
      ["meta", { property: "og:description", content: description }],
      ["meta", { name: "twitter:title", content: title }],
      ["meta", { name: "twitter:description", content: description }],
      ["link", { rel: "alternate", type: "text/markdown", href: `${SITE_URL}${pageData.relativePath}` }],
      ["script", { type: "application/ld+json" }, jsonLd(pageData, url, title, description)],
    ];
    return { frontmatter: { ...pageData.frontmatter, head } };
  },

  // llms.txt lives at the repo root; publish it at the site root next to the Markdown copies.
  buildEnd({ outDir, srcDir }) {
    copyFileSync(resolve(__dirname, "../../llms.txt"), join(outDir, "llms.txt"));
    publishMarkdown(srcDir, outDir);
  },

  themeConfig: {
    logo: { src: "/logo.svg", alt: "" },
    nav: [
      { text: "Guide", link: "/getting-started" },
      { text: "vs Debezium", link: "/eventferry-vs-debezium" },
      { text: "API", link: "/api-reference" },
      { text: "npm", link: "https://www.npmjs.com/package/@eventferry/core" },
    ],
    sidebar: [
      {
        text: "Introduction",
        items: [
          { text: "Transactional outbox in Node.js", link: "/transactional-outbox-nodejs" },
          { text: "Getting started", link: "/getting-started" },
          { text: "Packages", link: "/packages" },
          { text: "eventferry vs Debezium", link: "/eventferry-vs-debezium" },
        ],
      },
      {
        text: "Databases",
        items: [
          { text: "PostgreSQL", link: "/postgres-to-kafka" },
          { text: "MySQL / MariaDB", link: "/mysql-binlog-to-kafka" },
          { text: "SQL Server", link: "/sql-server-cdc-to-kafka" },
          { text: "Migrations and upgrades", link: "/migrations-and-upgrades" },
        ],
      },
      {
        text: "Kafka",
        items: [
          { text: "Kafka publisher", link: "/kafka-publisher" },
          { text: "Authentication and TLS", link: "/authentication-and-tls" },
          { text: "AWS MSK IAM", link: "/aws-msk-iam" },
          { text: "Transactions and EOS", link: "/transactions-and-eos" },
          { text: "Admin operations", link: "/admin-operations" },
        ],
      },
      {
        text: "Events",
        items: [
          { text: "Type-safe events", link: "/type-safe-events" },
          { text: "Schema Registry", link: "/schema-registry" },
          { text: "Consuming events", link: "/consuming-events" },
        ],
      },
      {
        text: "Reliability",
        items: [
          { text: "Delivery guarantees", link: "/delivery-guarantees" },
          { text: "Retries and error handling", link: "/reliability-and-error-handling" },
          { text: "Dead-letter queues", link: "/dead-letter-queue" },
          { text: "Observability", link: "/observability" },
        ],
      },
      {
        text: "Operations",
        items: [
          { text: "Running in production", link: "/operations-guide" },
          { text: "Troubleshooting", link: "/troubleshooting" },
        ],
      },
      {
        text: "Reference",
        items: [
          { text: "API reference", link: "/api-reference" },
          { text: "FAQ", link: "/faq" },
          { text: "Roadmap", link: "/roadmap" },
        ],
      },
    ],
    socialLinks: [{ icon: "github", link: REPO_URL }],
    editLink: {
      pattern: `${REPO_URL}/edit/main/website/:path`,
      text: "Edit this page on GitHub",
    },
    search: { provider: "local" },
    footer: {
      message: "Released under the MIT License.",
      copyright: "© Samet GOKTEPE",
    },
  },
});
