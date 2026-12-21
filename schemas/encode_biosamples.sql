-- One row per ENCODE annotation set per layer: the biosamples behind ccre.activity (layer
-- 'cCRE') and ccre_gene_links.biosamples (layer 'rE2G'). biosample_id is stable across
-- releases and unique over the whole table, so a join from either array needs no layer filter.
-- A newer release can hold ids an older table lacks, which is why the four ENCODE tables are
-- only ever replaced together (scripts/load_encode.sh).
CREATE TABLE IF NOT EXISTS `genetics_results.encode_biosamples`
(
  biosample_id INT64 NOT NULL OPTIONS(description="Stable key for an annotation set, never reused or renumbered between releases; joins ccre_v.activity.biosample_id and ccre_gene_links_v.biosamples.biosample_id"),
  layer STRING NOT NULL OPTIONS(description="Annotation layer: rE2G or cCRE"),
  annotation_accession STRING NOT NULL OPTIONS(description="ENCODE annotation set accession (ENCSR...)"),
  file_accession STRING NOT NULL OPTIONS(description="ENCODE file accession the rows were read from (ENCFF...)"),
  biosample_term STRING NOT NULL OPTIONS(description="ENCODE biosample term name (e.g. K562, thoracic aorta)"),
  ontology_id STRING OPTIONS(description="Biosample ontology term (UBERON, CL or EFO)"),
  classification STRING OPTIONS(description="ENCODE biosample classification (tissue, primary cell, cell line, in vitro differentiated cells, organoid)"),
  organ STRING OPTIONS(description="ENCODE organ slims, semicolon-separated"),
  life_stage STRING OPTIONS(description="Donor life stage (e.g. adult, embryonic, child)"),
  donor_accession STRING OPTIONS(description="ENCODE donor accession (ENCDO...)"),
  model STRING OPTIONS(description="rE2G model: extended or DNase-only; NULL for cCRE"),
  classification_completeness STRING OPTIONS(description="cCRE: All-data/Full-classification or Missing-data/Partial-classification; NULL for rE2G"),
  description STRING OPTIONS(description="ENCODE annotation set description")
)
CLUSTER BY biosample_id
OPTIONS(
  description="ENCODE biosamples (annotation sets) behind the cCRE activity and rE2G link layers",
  labels=[("domain", "genetics"), ("data_type", "encode_biosamples")]
);
