#!/usr/bin/env nextflow

process bwaAlign {
    tag "$sample_id"
    publishDir "${params.outdir}/aligned", mode: 'copy'
    
    input:
    tuple val(sample_id), path(read)
    path bwa_index
    path reference
    
    output:
    tuple val(sample_id), path("${sample_id}.sam"), emit: sam
    
    script:
    """
    bwa-mem2 mem -t ${task.cpus} $reference ${read} > ${sample_id}.sam
    """
}
