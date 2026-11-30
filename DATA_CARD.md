# Social Confluence synthetic fixture dataset

The distributed example data is generated locally by `demo.py`. All accounts, post identifiers and community updates are fictional. Shared destinations use example.org; no real user profile or live social-media post is distributed.

## Shape and expected outcomes

- Two platform adapters: Reddit submission listings and Bluesky author feeds.
- Four pages containing 62 raw observations.
- Fifty-four distinct valid post keys, of which one has a source-observed deletion tombstone.
- Fifty-three active posts and sixteen platform-scoped account keys.
- Two malformed rows: an invalid Reddit epoch and a Bluesky timestamp without a timezone.
- Deliberate repeated snapshots, two updates, one deletion and one late-arriving post.
- One HTML-like post string for testing inert text rendering.
- Four shared example destinations for demonstrating URL normalization and SQL aggregates.

The first Reddit score is negative on purpose: Reddit score is signed and is not equivalent to a nonnegative like count. Missing metrics must remain null. Repeated posts do not multiply canonical post counts.

Facet byte offsets in the synthetic Bluesky records are placeholders. The collector reads structured link URIs and does not render or validate byte-offset rich text. The fixture is for this data-engineering contract, not a complete AT Protocol conformance suite.

## What it can establish

It supports tests for schema mapping, timestamp normalization, deduplication, snapshot reconciliation, transaction rollback, checkpoint resume, quarantine, replay, lineage, typed exports and dashboard behavior.

It cannot establish platform coverage, representativeness, campaign attribution, coordinated behavior, harmful intent, persuasion, source truthfulness or production throughput. Shared links in the fixtures are ordinary fictional community sharing.

## Live-source validation

A small two-post Bluesky author-feed request was successfully normalized during development. The raw response was not saved as a distributed artifact. Reddit's connector was tested with synthetic HTTP responses because approved API credentials were not supplied. See `benchmarks/connector_validation.json`.

## Data lifecycle

Current tombstones and manual suppression exclude content from serving. Raw archives retain earlier content, including malformed records. Suppression is not physical erasure; a fresh replay must also receive the suppression policy if exclusions are to persist. A real deployment needs source-appropriate retention, deletion reconciliation and erasure procedures.
