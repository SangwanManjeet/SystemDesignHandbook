# Guide

This handbook has three kinds of content, kept separate so explanations are written once and linked everywhere else.

| Section | Path | Contains | Example |
|---------|------|----------|---------|
| Fundamentals | `docs/fundamentals/` | Reusable distributed-systems concepts, independent of any product | Consistent hashing, quorum replication |
| Building Blocks | `docs/building-blocks/` | Internals of real databases, caches and infrastructure | LSM trees, Kafka log segments |
| System Designs | `docs/systems/<system-name>/` | End-to-end designs that *use* the above | Distributed rate limiter |

## Two flavours per system

Every system has exactly two independently readable documents:

| Document | File | Reading time | Purpose |
|----------|------|--------------|---------|
| Quick Revision | `quick-revision.md` | 5–10 min | Refresh the design right before an interview |
| Interview Deep Dive | `deep-dive.md` | 20–30 min | Understand, explain and defend every decision |

Plus an `index.md` overview that states scope and status and links to both.

## Adding a new system

```bash
# 1. Create the directory (kebab-case)
mkdir -p docs/systems/url-shortener

# 2. Copy the templates
cp docs/templates/quick-revision.md docs/systems/url-shortener/quick-revision.md
cp docs/templates/deep-dive.md      docs/systems/url-shortener/deep-dive.md

# 3. Create docs/systems/url-shortener/index.md (copy an existing system's index.md)
# 4. Add the three pages under "System Designs" in mkdocs.yml
# 5. Add a row to the tables in docs/index.md and docs/systems/index.md
# 6. Validate
mkdocs build --strict
```

## Templates

- [Quick Revision Template](../templates/quick-revision.md)
- [Interview Deep Dive Template](../templates/deep-dive.md)
- [Writing Conventions](conventions.md)
