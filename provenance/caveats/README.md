# Caveats for published versions

Notes added to the Zenodo description of a published version after publication, when a problem
in the archived data becomes known. The files of a published version are not changed. Each note
is applied with

    uv run python -m src.zenodo_upload --add-description-note RECORD_ID provenance/caveats/FILE.html --dry-run

(prints the description before and after, and changes nothing), and then without `--dry-run`, or
through the manually started workflow `.github/workflows/zenodo-caveat.yml` (dry run by default).
Start one run at a time and wait for it to finish: the workflow shares the archive's concurrency group, which
keeps only one waiting run, so a second dispatch would replace the waiting one (and could displace a
scheduled archive run). After applying a note, run the dry run again: it should report that the note is
already there. If it does not, Zenodo changed the HTML when it stored it; do not apply it a second time.

| File | Record | Problem |
|---|---|---|
| `2026-12-05-raw-gb-bods.html` | 24860758 (unprocessed, 2026-12-05) | Great Britain BODS feed: `stop_times.txt` and `shapes.txt` cut at about 6 GB by the publisher |
| `2026-12-05-processed-gb-bods.html` | 24858425 (processed, 2026-12-05) | the same feed after Transitous processing |
