#!/usr/bin/env nextflow

process trimFastq {
    tag "$sample_id"
    publishDir "${params.outdir}/trimmed", mode: 'copy', pattern: "*.fastq.gz"
    publishDir "${params.outdir}/qc/fastp", mode: 'copy', pattern: "*{html,json}"


    input:
    tuple val(sample_id), path(read)

    output:
     tuple val(sample_id),path("${sample_id}.trimmed.fastq.gz"), emit: trimmed_reads
     path("${sample_id}.fastp.html"), emit: html_report
     path("${sample_id}.fastp.json"), emit: json_report

    script:
    """
  fastp \\
    -i ${read} \\
    -o ${sample_id}.trimmed.fastq.gz \\
    --html ${sample_id}.fastp.html \\
    --json ${sample_id}.fastp.json \\
    --detect_adapter_for_pe
  """
}