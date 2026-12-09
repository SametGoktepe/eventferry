# eventferry content and launch plan

Maintainer's working notes, last updated 2026-12-09. The drafts this plan points to live next to it in `docs/launch/`. Nothing here is posted automatically; every post, answer and pull request to another project is opened by hand.

**Goal:** a developer who asks a search engine or an AI assistant which library to use for the transactional outbox pattern in Node.js finds eventferry. The way there is useful docs, honest posts and real users, not tricks.

## Where things stand

Baseline on 2026-12-09:

| Signal | Value |
|---|---|
| GitHub stars | 3 |
| npm weekly downloads | 35 for `@eventferry/core`, 41 for `@eventferry/all`; partly mirrors and bots |
| Issues opened by other people | 0 |
| Databases shipped | PostgreSQL, MySQL / MariaDB, SQL Server |
| Other packages | Kafka publisher, Schema Registry, AWS MSK IAM, NestJS module, unscoped `eventferry` |
| Docs | https://eventferry.github.io/eventferry/ |

The most-used Node.js outbox package, `pg-transactional-outbox` (PostgreSQL only), has about 6,000 weekly downloads. The demand exists; it doesn't reach eventferry yet.

## Done

- [x] Outbox-focused npm descriptions and keywords, plus the unscoped `eventferry` package (#79)
- [x] GitHub topics; the repository homepage points to the docs site
- [x] Docs site (#81)
- [x] Docs site search and AI-search work (#85):
  - JSON-LD and sitemap `lastmod`;
  - per-page Markdown, `llms.txt` and `llms-full.txt`;
  - IndexNow submission after each deploy;
  - `context7.json`.
- [x] Every wiki page redirects to its docs page
- [x] All packages publish from CI with npm provenance
- [x] Launch drafts in this folder (#89)
- [x] Repository moved to the Eventferry organization: URLs and wiki updated, npm packages republished with the new links (#97, #99)

## Setup only the maintainer can do

These need the maintainer's own accounts.

- [x] **Google Search Console.** Done on 2026-12-09.
  - URL-prefix property `https://eventferry.github.io/eventferry/`, verified with an HTML file in `website/public/` (#101).
  - Sitemap submitted, and indexing requested for the home page. Right after submitting, the sitemap read "Couldn't fetch", before Google's first fetch. Check that it turns to "Success".
  - A second property with a wrong URL, `https://eventferry.eventferry.io/`, can be deleted.
- [x] **Bing Webmaster Tools.** Imported from Search Console on 2026-12-09. Bing read the sitemap at once and found 26 URLs. Its AI Performance report shows citations in Copilot and Bing answers.
- [x] **Context7.** Library `/eventferry/eventferry` is indexed: 950 snippets, with the `context7.json` rules shown first. Trust score 2.6 on 2026-12-09.
- [ ] **Context7 Ask.** Installed on the docs site (#102, #103): the verification tag, a hidden note for agents, and a Search section in `llms.txt`, `llms-full.txt` and every `.md` page. `github.io` is a shared host, so Context7 support has to verify the site by hand. Requested on 2026-12-09; waiting for their answer.
- [ ] **Brave Search.** Check that it lists the docs site. Claude's web search is reported to use Brave.

## Launch week

Each item has a draft. Fill in every `[PLACEHOLDER]` first, and re-read each community's rules before posting, because rules change.

- [x] **dev.to article.** Posted on 2026-12-09: https://dev.to/sametgoktepe/transactional-outbox-in-nodejs-without-debezium-42c3.
  - The body is [devto-article.md](devto-article.md) as is. Tags: node, typescript, kafka, postgres. Marked as AI-assisted.
  - dev.to built the summary from the first lines, because its editor has no description field.
  - Answer comments as the author.
- [ ] **Show HN.** Draft: [show-hn.md](show-hn.md). Post when you can answer comments for the first several hours.
- [ ] **Reddit: r/node, r/typescript, r/apachekafka.** Draft: [reddit.md](reddit.md). The subreddit rules in it were not verified; check them first. Space the posts a few days apart.
- [ ] **Awesome lists that are ready now:** heynickc/awesome-ddd and infoslack/awesome-kafka. Entries and rules: [awesome-lists.md](awesome-lists.md).
- [ ] **LinkedIn / X.** A short summary that links the article. There is no draft yet.
- [ ] **Stack Overflow.** Answer only where eventferry fits. Read the existing answers first: skip a question if they already cover it, and answer where they only cover JVM tools and the asker uses Node.js. Mention eventferry as one option among several. Useful searches:
  - `[postgresql] [apache-kafka] transactional outbox`
  - `[node.js] [apache-kafka] reliable event publishing`
  - `[microservices] dual write problem`
  - `[node.js] kafka guaranteed delivery`

## Waiting on adoption

From [awesome-lists.md](awesome-lists.md):

| List | When |
|---|---|
| nestjs/awesome-nestjs | at 10 stars |
| conduktor/awesome-kafka | at 50 stars |
| dhamaniasad/awesome-postgres | once someone other than the maintainer runs eventferry in production |
| sindresorhus/awesome-nodejs | past 100 stars, and only if eventferry counts as generally useful there |

## Content backlog

Each post adapts a docs page and links back to it. When a post is cross-posted, set its canonical URL to the first copy.

| Format | Topic | Adapt from |
|---|---|---|
| Tutorial | Postgres + Kafka without dual writes: crash the service between `COMMIT` and `send()`, then fix it with an outbox | [getting-started](https://eventferry.github.io/eventferry/getting-started), [transactional-outbox-nodejs](https://eventferry.github.io/eventferry/transactional-outbox-nodejs) |
| Comparison | eventferry vs Debezium vs `pg-transactional-outbox` vs a hand-rolled outbox | [eventferry-vs-debezium](https://eventferry.github.io/eventferry/eventferry-vs-debezium), [comparison-pg-transactional-outbox.md](comparison-pg-transactional-outbox.md) |
| Deep dive | Strict per-aggregate ordering with `FOR UPDATE SKIP LOCKED` | [delivery-guarantees](https://eventferry.github.io/eventferry/delivery-guarantees) |
| Tutorial | PostgreSQL WAL streaming to Kafka without Debezium | [postgres-to-kafka](https://eventferry.github.io/eventferry/postgres-to-kafka) |
| Tutorial | MySQL binlog to Kafka from Node.js | [mysql-binlog-to-kafka](https://eventferry.github.io/eventferry/mysql-binlog-to-kafka) |
| Tutorial | SQL Server CDC to Kafka from Node.js | [sql-server-cdc-to-kafka](https://eventferry.github.io/eventferry/sql-server-cdc-to-kafka) |
| Case study | A real migration to eventferry | Only with a real user's permission and their own numbers |

## Search queries to aim for

The docs page titles already target these; posts should reuse the same wording.

- **Pattern:**
  - transactional outbox node js
  - outbox pattern typescript
  - dual write problem node js
- **Database to Kafka:**
  - postgres to kafka without debezium
  - mysql binlog to kafka node
  - sql server cdc to kafka node
- **Comparisons:**
  - eventferry vs debezium
  - pg-transactional-outbox alternative
  - node js outbox library

## Measuring

Check once a month:

| Signal | 2026-12-09 | Month 1 | Month 3 | Month 6 |
|---|---|---|---|---|
| GitHub stars | 3 | 50 | 250 | 1,000 |
| npm weekly downloads, `@eventferry/all` | 41 | 50 | 300 | 2,000 |
| Issues opened by other people | 0 | 1 | 5 | 20 |
| Posts on other sites that mention eventferry | 0 | 0 | 2 | 10 |

The targets are aims, not forecasts.

Every two weeks, also check two things:

1. **AI assistants.** Ask ChatGPT, Claude, Perplexity, Copilot and Cursor the same question, and log the date, the assistant, whether eventferry was mentioned, and which libraries were:

   > I have a Node.js service that writes to Postgres and publishes events to Kafka. What library should I use to implement the transactional outbox pattern?

2. **Search.** Note the Search Console impressions and clicks for the queries above, and the Bing AI Performance report.

## Ground rules

- Never claim users, benchmarks or production use that don't exist. Use a visible placeholder until there is something real.
- Say you are the author in every post and answer.
- Never buy stars or downloads, and never ask anyone to upvote.
- One useful answer beats five promotional ones.
