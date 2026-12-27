# System Design Interview Handbook

First-principles study and revision notes for senior system design interviews, published as a documentation site with [MkDocs](https://www.mkdocs.org/) and [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/).

**Live site:** https://YOUR-GITHUB-USERNAME.github.io/System-Design-Interview-Handbook/

## What's inside

| Section | Path | Purpose |
|---------|------|---------|
| Fundamentals | `docs/fundamentals/` | Reusable distributed-systems concepts |
| Building Blocks | `docs/building-blocks/` | Internals of databases, caches and infrastructure |
| System Designs | `docs/systems/<system-name>/` | `index.md`, `quick-revision.md`, `deep-dive.md` per system |
| Templates | `docs/templates/` | Starting points for the two document flavours |

Systems: Distributed Cache, Rate Limiter, Message Queue, Pub/Sub, Blob Store, Search System, Monitoring System, Task Scheduler, Sharded Counter, URL Shortener, YouTube-like Video Platform, Twitter-like System, Quora-like Q&A Platform, WhatsApp-like Messaging System, Typeahead Suggestion System, Google Maps-like Navigation System, Yelp-like Local Business Search, Uber-like Ride-Hailing System, Distributed Web Crawler, Google Docs-like Collaborative Editor, CI/CD Code Deployment System and LeetCode-like Online Judge. Search System, Task Scheduler, Sharded Counter, URL Shortener, YouTube-like Video Platform, Twitter-like System, Quora-like Q&A Platform, WhatsApp-like Messaging System, Typeahead Suggestion System, Google Maps-like Navigation System, Yelp-like Local Business Search, Uber-like Ride-Hailing System, Distributed Web Crawler, Google Docs-like Collaborative Editor, CI/CD Code Deployment System and LeetCode-like Online Judge are drafts; the rest are **placeholders** until their designs are written.

## Site features

Light / dark / system theme, responsive layout, full-text search, Mermaid diagrams, syntax highlighting with copy buttons, previous / next page links, and Quick Revision ↔ Deep Dive switch buttons on every system page.

## Repository layout

```text
.
├── .github/workflows/deploy.yml   # Build on PRs, build + deploy on push to main
├── docs/
│   ├── index.md                   # Homepage
│   ├── guide/                     # How to use the handbook, conventions
│   ├── templates/                 # quick-revision.md, deep-dive.md
│   ├── fundamentals/
│   ├── building-blocks/
│   ├── systems/<system-name>/     # index.md, quick-revision.md, deep-dive.md
│   ├── stylesheets/extra.css
│   └── assets/favicon.svg
├── mkdocs.yml                     # Site config and navigation
└── requirements.txt
```

## Run locally

Requires Python 3.9+.

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

mkdocs serve                       # http://127.0.0.1:8000, live reload
mkdocs build --strict              # same check CI runs; fails on broken links
```

## Deploy to GitHub Pages

1. Replace `YOUR-GITHUB-USERNAME` in `mkdocs.yml` and this README with your GitHub username.
2. Create an empty repository named `System-Design-Interview-Handbook` on GitHub, then push:

    ```bash
    git init -b main
    git add .
    git commit -m "Initialize handbook scaffold"
    git remote add origin https://github.com/YOUR-GITHUB-USERNAME/System-Design-Interview-Handbook.git
    git push -u origin main
    ```

3. On GitHub, open **Settings → Pages** and set **Source** to **GitHub Actions**.
4. Open the **Actions** tab. The *Build and deploy docs* workflow runs on every push to `main`; re-run it once if the first run happened before step 3.
5. The site is published at `https://YOUR-GITHUB-USERNAME.github.io/System-Design-Interview-Handbook/`.

Pull requests against `main` run a strict build only, so broken links are caught before merging.

## Adding a system design

```bash
mkdir -p docs/systems/url-shortener
cp docs/templates/quick-revision.md docs/systems/url-shortener/quick-revision.md
cp docs/templates/deep-dive.md      docs/systems/url-shortener/deep-dive.md
cp docs/systems/distributed-cache/index.md docs/systems/url-shortener/index.md   # then edit
```

Then add the three pages to `nav` in `mkdocs.yml`, add a row to the tables in `docs/index.md` and `docs/systems/index.md`, and run `mkdocs build --strict`.

When a page has real content, change its front matter `status: planned` to `status: draft` (or remove it when complete) and update the status chips.

See [docs/guide/conventions.md](docs/guide/conventions.md) for writing rules.
