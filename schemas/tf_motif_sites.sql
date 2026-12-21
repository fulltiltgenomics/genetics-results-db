-- One row per JASPAR 2026 motif site that lies inside an ENCODE TF ChIP-seq representative
-- peak of the same factor: a genome-wide motif scan alone is billions of matches, nearly all of
-- them unbound, so only sites with binding evidence for their own factor are kept.
--
-- Loaded from TSV, together with the other three ENCODE tables (scripts/load_encode.sh).
CREATE TABLE IF NOT EXISTS `genetics_results.tf_motif_sites`
(
  chr INT64 NOT NULL OPTIONS(description="Chromosome (INT64; X=23, Y=24)"),
  site_start INT64 NOT NULL OPTIONS(description="Site start, 0-based (BED, as in the JASPAR track); clustering key"),
  site_end INT64 NOT NULL OPTIONS(description="Site end, exclusive (BED half-open, as in the JASPAR track): a 1-based position p is inside when site_start < p AND p <= site_end"),
  strand STRING NOT NULL OPTIONS(description="Strand of the motif match: + or -"),
  tf STRING NOT NULL OPTIONS(description="Transcription factor, as named by the ChIP-seq peak it lies in"),
  motif_id STRING NOT NULL OPTIONS(description="JASPAR matrix ID (e.g. MA0139.2)"),
  score INT64 NOT NULL OPTIONS(description="JASPAR track match score (0-1000, higher is a better match)"),
  ccre_id STRING OPTIONS(description="cCRE the site lies in (joins ccre_v); NULL when outside every cCRE")
)
PARTITION BY RANGE_BUCKET(chr, GENERATE_ARRAY(1, 25, 1))
CLUSTER BY site_start
OPTIONS(
  description="JASPAR 2026 motif sites inside ChIP-seq peaks of the same factor",
  labels=[("domain", "genetics"), ("data_type", "tf_motif_sites")]
);
