# Metadata written by released versions

Each directory is named after the Chronicle Queue release that wrote its `metadata.cq4t`, on Linux with Java 8.
`ReleasedMetadataTest` opens copies of them.

The writer built the queue with `testBlockSize()`, `rollCycle(RollCycles.FAST_HOURLY)` and `sourceId(7)`, appended five
messages and read two of them with a tailer named `reader`. The roll files are not needed and are not kept.

5.26.11 still writes the retired `deltaCheckpointInterval` field. 5.25.18 wrote the same bytes as 5.26.11 when it ran in the
same hour, and 2026.2, 2026.5 and 2026.8 wrote the same bytes as 2026.9.
