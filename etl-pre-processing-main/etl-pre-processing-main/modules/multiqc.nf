#!/usr/bin/env nextflow

process multiQC {
  publishDir "${params.outdir}/qc/multiqc", mode: 'copy'

  input:
  path(report_dirs)

  output:
  path("multiqc_report.html"), emit: report

  script:
  """
  multiqc ${report_dirs} --outdir . --force
  """
}