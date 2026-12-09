# Awesome-list candidates

Not submitted. One pull request per list, opened by you. Each list's contributing guide and current README were read on 2026-12-09; re-check them before submitting, because rules change.

Where eventferry stood when this was written: **3 GitHub stars**, repo created **2026-06-15** (so older than 30 days), and 10-41 weekly npm downloads per package, 35 for `@eventferry/core` (npm API, week of 2026-12-01 to 2026-12-07). No production users are documented anywhere in the repo, so don't claim any.

## Summary

| List | Stars | Threshold eventferry misses | Status |
| --- | ---: | --- | --- |
| [heynickc/awesome-ddd](https://github.com/heynickc/awesome-ddd) | ~12.4k | none written | **Ready** |
| [infoslack/awesome-kafka](https://github.com/infoslack/awesome-kafka) | ~590 | none written | **Ready** (slow-moving list) |
| [semantalytics/awesome-kafka](https://github.com/semantalytics/awesome-kafka) | ~290 | none written | **Ready**, but last commit May 2025; may sit unmerged |
| [mfornos/awesome-microservices](https://github.com/mfornos/awesome-microservices) | ~14.6k | none written | **Weak fit**: no section suits a library like this |
| [nestjs/awesome-nestjs](https://github.com/nestjs/awesome-nestjs) | ~13.2k | needs ≥ 10 stars | **Blocked** until 10 stars |
| [conduktor/awesome-kafka](https://github.com/conduktor/awesome-kafka) | ~50 | needs 50+ stars or significant industry use | **Blocked** |
| [dhamaniasad/awesome-postgres](https://github.com/dhamaniasad/awesome-postgres) | ~12.2k | "reasonably recognized and adopted", "active in some production environment" | **Blocked** until there's real adoption |
| [sindresorhus/awesome-nodejs](https://github.com/sindresorhus/awesome-nodejs) | ~67.8k | needs ≥ 100 stars; "packages that most users would need", not niche | **Blocked**, and likely out of scope even past 100 stars |

Not worth a PR:

- [lutzh/awesome-event-driven-architecture](https://github.com/lutzh/awesome-event-driven-architecture): articles and videos only, "highly curated". There's no place for a library. The dev.to article could only go in if it becomes a standout explainer, which is the maintainer's call.
- [dzharii/awesome-typescript](https://github.com/dzharii/awesome-typescript): archived.
- [monksy/awesome-kafka](https://github.com/monksy/awesome-kafka): no real structure or sections to place an entry in.

Suggested order: awesome-ddd and infoslack/awesome-kafka now; awesome-nestjs at 10 stars; conduktor/awesome-kafka at 50 stars; awesome-postgres once someone other than you is running it in production; awesome-nodejs only past 100 stars, and only if you can argue it is "generally useful".

---

## Ready now

### heynickc/awesome-ddd

**Rules (from [contributing.md](https://github.com/heynickc/awesome-ddd/blob/master/contributing.md)):**

- Search previous suggestions first; one pull request per suggestion.
- Add links in alphabetical order within the category.
- Use title-casing (AP style). The template applies this to list names; for a package name, keep the project's own spelling.
- The PR title must be useful. The guide says PRs titled `Update readme.md` "will be closed right away".
- The commit message body must contain a link to the repository.
- Remove trailing whitespace; check spelling and grammar.
- The guide's format line (`[List Name](link)`) is the generic awesome template. Entries in the README actually use `[Name](link) - Description.`; match those.

**Section:** Libraries and Frameworks → JavaScript / TypeScript. Precedent: [`txob`](https://github.com/osbytes/txob), a Postgres/MongoDB outbox processor, is already listed (under Sample Projects → JavaScript / TypeScript). The existing library entries are not in alphabetical order, so put it where alphabetical order would place it.

**Entry:**

```markdown
- [eventferry](https://github.com/SametGoktepe/eventferry) - Transactional outbox for publishing domain events from PostgreSQL, MySQL or SQL Server to Kafka, with strict per-aggregate ordering.
```

**PR title:** `Add eventferry (transactional outbox for Node.js / TypeScript)`

**Commit body:** `https://github.com/SametGoktepe/eventferry`

### infoslack/awesome-kafka

**Rules:** no contributing guide. The README says "You can help by sending Pull Requests to add more information." Entries use `[Name](link) - Description.`

**Section:** Tools (append to the list of `[Name](link) - Description` entries, before the block of bare URLs).

**Entry:**

```markdown
- [eventferry](https://github.com/SametGoktepe/eventferry) - Transactional outbox for Node.js that relays events from PostgreSQL, MySQL or SQL Server to Kafka, with per-aggregate ordering, retries and a dead-letter topic.
```

### semantalytics/awesome-kafka

**Rules (from [contributing.md](https://github.com/semantalytics/awesome-kafka/blob/master/contributing.md)):**

- Search previous suggestions first; one pull request per suggestion.
- Suggested packages should be tested and documented (eventferry is: CI unit and integration tests, docs site).
- Format: `[package](link) - Description.`, descriptions short, ending with a period.
- The PR should include a link to the package and why it should be included.

**Section:** Libraries → Kafka (append at the end).

**Caveat:** the repo's last push was 2025-05-21, so a PR may never be reviewed.

**Entry:**

```markdown
- [eventferry](https://github.com/SametGoktepe/eventferry) - Transactional outbox for Node.js and TypeScript that publishes events from PostgreSQL, MySQL or SQL Server to Kafka without Kafka Connect.
```

---

## Weak fit

### mfornos/awesome-microservices

**Rules (from [CONTRIBUTING.md](https://github.com/mfornos/awesome-microservices/blob/master/CONTRIBUTING.md)):**

- One pull request per suggestion.
- Format: `[Resource Name](link) - Short description.`; don't repeat the resource name in the description.
- Add links in alphabetical order to the relevant category; capitalized titles.
- New categories or recategorization are welcome.

**Problem:** the closest section, Capabilities → Messaging, lists brokers (Kafka, RabbitMQ, NATS, Redpanda) and Bull. There's no outbox or data-integration section, and nothing outbox-related is listed. Expect pushback, or propose a new category in a separate PR first.

**Section if you try anyway:** Capabilities → Messaging, alphabetically between `Crossbar` and `Kafka`. The guide asks for capitalized titles, so the entry uses `Eventferry`.

**Entry:**

```markdown
- [Eventferry](https://github.com/SametGoktepe/eventferry) - Transactional outbox for Node.js that relays events from PostgreSQL, MySQL or SQL Server to Kafka in per-aggregate order.
```

---

## Blocked for now

### nestjs/awesome-nestjs: needs ≥ 10 stars

**Rules (from [CONTRIBUTING.md](https://github.com/nestjs/awesome-nestjs/blob/master/CONTRIBUTING.md)):**

- **Repositories must have at least 10 GitHub stars** (eventferry: 3). The NestJS module lives in the eventferry monorepo, so that is the repository a reviewer will look at.
- Actively maintained (within the last year), documented, "well-tested and production-ready", in English.
- Format for libraries, with a stars badge: ``- ![](https://img.shields.io/github/stars/<user>/<repo>.svg?style=flat-square) [`package-name`](link) - Description.``
- Description: one sentence, capital first letter, ending with a period; don't start with "A" / "An" unless necessary; don't say "NestJS" when it's obvious.

**Section:** Components & Libraries → Microservice (the closest fit; it holds transports and event buses).

**Entry:**

```markdown
- ![](https://img.shields.io/github/stars/SametGoktepe/eventferry.svg?style=flat-square) [`@eventferry/nestjs`](https://github.com/SametGoktepe/eventferry/tree/main/packages/nestjs) - Transactional outbox module that relays events from PostgreSQL, MySQL or SQL Server to Kafka.
```

### conduktor/awesome-kafka: needs 50+ stars or significant industry use

**Rules (from [CONTRIBUTING.md](https://github.com/conduktor/awesome-kafka/blob/main/CONTRIBUTING.md)):**

- Active (updated within 2 years), **50+ GitHub stars OR significant industry use**, well documented.
- Format: `- [Project Name](https://github.com/org/project) - What it does and what sets it apart, in one sentence.`
- Append at the end of the category. Factual, no promotional language. One project per line.
- Contributions are licensed CC0.

**Section:** Best Practices & Patterns → Transactional Outbox Pattern. It currently holds five articles (Debezium's outbox guides, a CDC how-to and two production write-ups) and no libraries, so whether a library belongs there is the maintainer's call. The alternative is Clients → Node.js / TypeScript, but eventferry isn't a client.

**Entry:**

```markdown
- [eventferry](https://github.com/SametGoktepe/eventferry) - Node.js transactional outbox library that relays events from PostgreSQL, MySQL or SQL Server to Kafka without Kafka Connect, keeping per-aggregate order.
```

### dhamaniasad/awesome-postgres: needs recognized adoption and production use

**Rules (from [CONTRIBUTING.md](https://github.com/dhamaniasad/awesome-postgres/blob/master/CONTRIBUTING.md)):**

- "Must be reasonably recognized and adopted. Please do not add your newly created untested scripts."
- "The code must have been active in some production environment and must be in a reasonably GA quality."
- Open source with an acknowledged license (MIT is fine); not abandoned.
- One PR per item; format `[item](link) - description.`; no superlatives; don't capitalize the description like a title; English only.

**Why blocked:** there's no documented production use and very little adoption yet. Don't submit until both are true and you can point to them.

**Section:** Utilities (alphabetically between `ERAlchemy` and `flyway`). The list uses `*` bullets.

**Entry:**

```markdown
* [eventferry](https://github.com/SametGoktepe/eventferry) - Transactional outbox for Node.js that relays events from a Postgres table to Kafka using SKIP LOCKED polling, LISTEN/NOTIFY or logical replication.
```

### sindresorhus/awesome-nodejs: needs ≥ 100 stars, and is likely out of scope

**Rules (from [contributing.md](https://github.com/sindresorhus/awesome-nodejs/blob/main/contributing.md)):**

- **"The submitted project should be more than 30 days old and the repo should have at least 100 stars."** Age is met (created 2026-06-15); stars are not (3).
- The list gathers "packages that most users would need", "not the place for niche things". A transactional outbox for Kafka users is arguably niche; you'd have to argue otherwise in the PR.
- If similar to something already listed, argue how it's better. (Nothing outbox-related is listed today.)
- Format: `[package](link) - Description.` Link the GitHub repo, not npm or the docs. Add to the **bottom** of the category.
- Description: not a marketing tagline, not title case, starts with a capital and ends with a period, doesn't start with "A" / "An", doesn't mention "Node.js".
- No draft / WIP PRs; the PR must be fully compliant when opened, with a useful title and a reason for inclusion.

**Section:** Packages → Database → Other (bottom).

**Entry:**

```markdown
	- [eventferry](https://github.com/SametGoktepe/eventferry) - Transactional outbox that relays events from PostgreSQL, MySQL and SQL Server to Kafka.
```

(The Database section nests entries under sub-bullets with a tab, as above.)
