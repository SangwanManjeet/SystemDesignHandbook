---
status: draft
tags:
  - geospatial
  - matching
  - payments
---

# Uber-like Ride-Hailing System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** show nearby drivers, quote fare and ETA, request a ride, match and assign a driver, track the trip live, complete it, charge the rider and pay the driver. Location data is eventually consistent; driver assignment and money require strong correctness. Pooled and scheduled rides are extensions. This is an independent interview design, not Uber's infrastructure.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity numbers, thresholds and timeouts are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| Why H3 cells for moving drivers instead of a quadtree? | [Deep Dive §4](deep-dive.md#4-h3-versus-quadtree) |
| How are driver locations stored and sharded in Redis? | [Deep Dive §5](deep-dive.md#5-redis-data-layout-and-sharding) |
| How does a driver move between cells without a cross-slot transaction? | [Deep Dive §6](deep-dive.md#6-ingestion-and-movement-correctness) |
| How are drivers who stop reporting removed safely? | [Deep Dive §7](deep-dive.md#7-stale-cleanup) |
| How do offers avoid spamming one driver with many requests? | [Deep Dive §10](deep-dive.md#10-matching-offers-and-notification-bombardment) |
| How is it guaranteed that one driver gets one trip, and one trip one driver? | [Deep Dive §12](deep-dive.md#12-postgresql-schema-and-assignment) |
| How are surge prices computed? | [Deep Dive §16](deep-dive.md#16-pricing-and-surge) |
| How is a rider never charged twice when the payment provider times out? | [Deep Dive §17](deep-dive.md#17-payments-and-ledger) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~5 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~18 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Yelp-like Local Business Search](../yelp-local-business-search/index.md): quadtree geospatial routing for static places, the contrast to H3 for moving drivers.
- [Google Maps-like Navigation System](../maps-navigation-system/index.md): routing, ETA and traffic behind pickup ETAs.
- [WhatsApp-like Messaging System](../whatsapp-messaging-system/index.md): the WebSocket connection registry pattern used for live tracking.
