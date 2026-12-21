-- One row per (cCRE, gene): ENCODE-rE2G thresholded enhancer-gene predictions, mapped from the
-- rE2G element onto the cCREs it overlaps and aggregated over biosamples.
--
-- `biosamples` holds every biosample whose thresholded prediction links the element to the
-- gene; a biosample absent from it either did not predict the link or was not assayed.
-- encode_biosamples_v (layer 'rE2G') lists the ones that were.
--
-- Clustered by symbol first because the gene-keyed lookup ("which elements regulate G") is the
-- one that cannot be pruned by chr alone; a region lookup still prunes on chr and ccre_start.
--
-- Loaded from newline-delimited JSON (JSON_SCHEMAS in scripts/load_data.py), together with the
-- other three ENCODE tables (scripts/load_encode.sh).
CREATE TABLE IF NOT EXISTS `genetics_results.ccre_gene_links`
(
  chr INT64 NOT NULL OPTIONS(description="Chromosome (INT64; X=23, Y=24)"),
  ccre_start INT64 NOT NULL OPTIONS(description="cCRE start, 0-based (BED, as in ccre_v)"),
  ccre_end INT64 NOT NULL OPTIONS(description="cCRE end, exclusive (BED half-open, as in ccre_v)"),
  ccre_id STRING NOT NULL OPTIONS(description="ENCODE cCRE accession (EH38E...); joins ccre_v"),
  symbol STRING NOT NULL OPTIONS(description="Target gene symbol, as rE2G names it; clustering key"),
  ensembl_gene_id STRING OPTIONS(description="Target gene Ensembl ID, without version; NULL when the symbol does not map to one"),
  gene_tss INT64 OPTIONS(description="Target gene TSS used by rE2G (GRCh38); NULL with ensembl_gene_id when it is unknown"),
  distance_to_tss INT64 OPTIONS(description="Distance in bp between the cCRE and gene_tss, 0 when the TSS lies inside the cCRE; NULL with gene_tss"),
  is_self_promoter BOOL NOT NULL OPTIONS(description="rE2G isSelfPromoter: the element is the target gene's own promoter"),
  is_nearest_gene BOOL OPTIONS(description="The target is the gene whose TSS is nearest the cCRE; NULL with gene_tss"),
  n_biosamples INT64 NOT NULL OPTIONS(description="Number of entries in biosamples"),
  max_score FLOAT64 NOT NULL OPTIONS(description="Largest rE2G score over biosamples"),
  biosamples ARRAY<STRUCT<
    biosample_id INT64 NOT NULL OPTIONS(description="encode_biosamples_v.biosample_id (a layer 'rE2G' row)"),
    score FLOAT64 NOT NULL OPTIONS(description="rE2G score in this biosample (above the model's threshold)"),
    abc_score FLOAT64 OPTIONS(description="ABC score of the element-gene pair in this biosample; NULL when the prediction file gives none")
  >> OPTIONS(description="Biosamples with a thresholded rE2G link of this cCRE to this gene")
)
PARTITION BY RANGE_BUCKET(chr, GENERATE_ARRAY(1, 25, 1))
CLUSTER BY symbol, ccre_start
OPTIONS(
  description="ENCODE-rE2G thresholded enhancer-gene links per cCRE and gene, aggregated over biosamples",
  labels=[("domain", "genetics"), ("data_type", "ccre_gene_links")]
);
