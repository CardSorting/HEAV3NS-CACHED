<!-- [LAYER: UI] -->
# Roadmap Horizon Index

Authoritative horizon slices synchronized atomically into root [`ROADMAP.md`](../../ROADMAP.md) by [`bin/docs-roll.mjs`](../../bin/docs-roll.mjs). Edit individual horizon files—never hand-edit inside the `AUTOROLL` block below.

<!-- AUTOROLL:START -->
## Horizon Files

| File | Purpose | Active Items |
|---|---|---:|
| [`now.md`](now.md) | Immediate active engineering & verification priorities | 3 |
| [`next.md`](next.md) | Upcoming queued work ready for promotion | 3 |
| [`later.md`](later.md) | Longer-term architecture & scale investments | 3 |
| [`discovery.md`](discovery.md) | Open technical investigations & questions | 3 |
| [`decision-log.md`](decision-log.md) | Durable strategic & governance decisions | 4 |
| [`archive.md`](archive.md) | Rolled & completed milestones | 7 |
<!-- AUTOROLL:END -->

---

## Synchronization Commands

```bash
node bin/docs-roll.mjs
node bin/docs-roll.mjs --check --json
```
