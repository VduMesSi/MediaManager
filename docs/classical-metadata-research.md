# Classical Music Metadata Research

## Goal

Evaluate metadata sources for a classical-music-first library before integrating any provider into the production application. This work is isolated from `main`; it must not modify the production database or write tags into audio files.

## Provider responsibilities

| Provider | Primary evidence | Not authoritative for |
|---|---|---|
| Open Opus | Composer, canonical work title, work hierarchy, opus/catalogue identifiers | Specific recording, performers, release edition |
| MusicBrainz | Recording, release, track, artist-credit, performer/conductor/orchestra relationships where curated | Scholarly work catalogue completeness |
| Discogs | Physical/digital release edition, label, catalogue number, format, track listing | Canonical work identity and scholarly performer authority |
| Wikidata | Composer identity, aliases, dates, authority identifiers, selected work links | Recording-level metadata |
| IMSLP | Composer/work identity, score/edition and catalogue references | Commercial recording and release identity |

## Evaluation protocol

1. Use a manually selected sample of 20–30 classical tracks, spanning solo, chamber, orchestral, vocal/opera, compilation and multi-movement works.
2. Query providers using only safe descriptive metadata (filename/folder-derived title and any readable tags). Do not fingerprint audio or upload audio.
3. Store every provider response as a separate, timestamped evidence record with provider, query, result identifier, source URL, returned fields and retrieval status.
4. Keep raw local tags unchanged. Keep provider candidates separate from accepted/verified metadata.
5. Do not auto-accept the first result. Present alternatives and explain match signals and conflicts.
6. Record per-provider hit rate, correct top candidate rate, ambiguity rate, missing-field coverage, latency and transient/permanent error counts.
7. Test throttling and failures with mocks (429, 503, timeout, malformed response); do not stress public services.

## Matching model

Use a work/recording/release separation:

- Work: composer, normalized work title, work type, opus/catalogue number, key, movement.
- Recording: performers, conductor, orchestra/ensemble, recording date/place when available.
- Release: label, catalogue number, release date, format, barcode, track/disc position.
- Evidence: provider, external ID, source URL, query, raw response, retrieved_at, confidence signals.
- Review: candidate status (pending/accepted/rejected), reviewer decision and decision timestamp.

A track may map to one work, one recording, and one release, but those links must remain independently reviewable. A work match must not imply a recording or release match.

## Candidate scoring signals

- Exact external identifier or catalogue number: strong positive signal.
- Composer + distinctive work title + opus/catalogue number: strong work-level signal.
- Movement number/title and key: supporting signal.
- Performer/conductor/orchestra agreement: recording-level supporting signal.
- Label + catalogue number + track position: strong release-level signal.
- Generic title, filename similarity, or composer-only match: weak signal.
- Conflicting composer, work number, movement, or release catalogue number: explicit conflict; never hide it inside an aggregate score.

Scores are advisory and must be accompanied by their underlying evidence.

## Safety and operational constraints

- No production database upload to this public repository.
- No production database migrations during the research phase.
- No automatic changes to `music_metadata`, embedded tags, CUE files, filenames or folders.
- No audio upload, fingerprinting, or full-library bulk query.
- Respect provider terms, rate limits and attribution requirements; cache responses to avoid repeated requests.
- Keep API keys (if any) out of source control and test fixtures.
- Use synthetic fixtures for automated tests. A sanitized, user-approved sample may be used later for compatibility testing.

## Exit criteria

Proceed to implementation only after the sample test establishes which providers add distinct value. The first implementation should add provider adapters and an evidence/candidate store, while preserving the current metadata extraction pipeline and existing database records.
