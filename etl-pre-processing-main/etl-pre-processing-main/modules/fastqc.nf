#!/usr/bin/env nextflow

process fastQC {
  tag "$sample_id"
  publishDir "${params.outdir}/qc/fastqc_${qc_type}", mode: 'copy', pattern: '*_fastqc.{zip,html}'

  input:
  tuple val(sample_id), path(fastq)
  val qc_type

  output:
  path("*_fastqc.zip"), emit: fastqc_zip
  path("*_fastqc.html"), emit: fastqc_html
  path("fastqc_out"), emit: qc_dir

  script:
  """
  mkdir fastqc_out
  fastqc ${fastq}
  cp *_fastqc.zip *_fastqc.html fastqc_out
  """
}