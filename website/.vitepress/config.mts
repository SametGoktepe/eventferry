import { copyFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { defineConfig, type HeadConfig } from "vitepress";

const BASE = "/eventferry/";
const SITE_URL = `https://sametgoktepe.github.io${BASE}`;
const REPO_URL = "https://github.com/SametGoktepe/eventferry";
const DESCRIPTION =
  "Transactional outbox for Node.js and TypeScript: write data and events in one database transaction and relay them to Kafka or Redpanda.";

/** Absolute URL of a page, matching the clean URLs GitHub Pages serves. */
const pageUrl = (relativePath: string): string =>
  SITE_URL + relativePath.replace(/(^|\/)index\.md$/, "$1").replace(/\.md$/, "");

export default defineConfig({
  lang: "en-US",
  title: "eventferry",
  titleTemplate: ":title | eventferry",
  description: DESCRIPTION,
  base: BASE,
  cleanUrls: true,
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
    ];
    return { frontmatter: { ...pageData.frontmatter, head } };
  },

  // llms.txt lives at the repo root; publish the same file at the site root.
  buildEnd({ outDir }) {
    copyFileSync(resolve(__dirname, "../../llms.txt"), join(outDir, "llms.txt"));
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
