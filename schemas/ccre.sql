-- One row per ENCODE cCRE registry V4 element (GRCh38), with the biosamples it is active in and
-- the transcription factors whose ChIP-seq peaks it overlaps.
--
-- `activity` keeps only the biosamples where the element is something other than Unclassified
-- or Low-DNase: every per-biosample file carries every element, so loading them whole would be
-- one copy of this table per biosample, nearly all of it inactive. An element absent from `activity` for
-- a biosample that encode_biosamples_v lists under layer 'cCRE' is therefore Unclassified or
-- Low-DNase there, not unmeasured.
--
-- Arrays rather than one row per (element, biosample): a region lookup reads one row per
-- element, and a query that reads only `class` or `tfs` is not billed for `activity`, because
-- every struct leaf is its own column.
--
-- Loaded from newline-delimited JSON (JSON_SCHEMAS in scripts/load_data.py), the arrays as JSON
-- arrays of objects whose keys are the struct fields; scripts/load_encode.sh replaces this table
-- together with the other three ENCODE tables, because a newer release can hold biosample ids
-- an older encode_biosamples lacks.
CREATE TABLE IF NOT EXISTS `genetics_results.ccre`
(
  chr INT64 NOT NULL OPTIONS(description="Chromosome (INT64; X=23, Y=24)"),
  ccre_start INT64 NOT NULL OPTIONS(description="Element start, 0-based (BED, as in the ENCODE registry file); clustering key"),
  ccre_end INT64 NOT NULL OPTIONS(description="Element end, exclusive (BED half-open, as in the ENCODE registry file): a 1-based position p is inside when ccre_start < p AND p <= ccre_end"),
  ccre_id STRING NOT NULL OPTIONS(description="ENCODE cCRE accession (EH38E...), stable across registry releases"),
  class STRING NOT NULL OPTIONS(description="Registry (biosample-agnostic) class: dELS, pELS, PLS, CA, CA-CTCF, CA-H3K4me3, CA-TF or TF"),
  n_active_biosamples INT64 NOT NULL OPTIONS(description="Number of entries in activity"),
  activity ARRAY<STRUCT<
    biosample_id INT64 NOT NULL OPTIONS(description="encode_biosamples_v.biosample_id (a layer 'cCRE' row)"),
    class STRING NOT NULL OPTIONS(description="Class in this biosample. Full-classification biosamples use the registry classes with CA-only in place of CA, never TF and never a High-* label; partial-data biosamples use whichever of those classes their assays allow plus High-H3K27ac, High-H3K4me3, High-CTCF and comma-joined High-* combinations. No biosample uses bare CA or TF")
  >> OPTIONS(description="Biosamples where the element is other than Unclassified / Low-DNase; empty when there are none"),
  n_tfs INT64 NOT NULL OPTIONS(description="Number of entries in tfs"),
  tfs ARRAY<STRUCT<
    tf STRING NOT NULL OPTIONS(description="Transcription factor (ChIP-seq target) whose representative peak overlaps the element"),
    n_biosamples_bound INT64 NOT NULL OPTIONS(description="Distinct biosample term names in which the factor's peak is called (donors of one term count once)"),
    n_biosamples_tested INT64 NOT NULL OPTIONS(description="Distinct biosample term names in which the factor was assayed; constant per factor")
  >> OPTIONS(description="Transcription factors bound at the element (ENCODE TF ChIP-seq representative peaks); empty when there are none")
)
PARTITION BY RANGE_BUCKET(chr, GENERATE_ARRAY(1, 25, 1))
CLUSTER BY ccre_start
OPTIONS(
  description="ENCODE cCRE registry V4 elements with per-biosample activity and TF binding",
  labels=[("domain", "genetics"), ("data_type", "ccre")]
);
