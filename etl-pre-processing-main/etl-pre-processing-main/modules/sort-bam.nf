#!/usr/bin/env nextflow
process sortBam {
    tag "$sample_id"
    publishDir "${params.outdir}/sorted", mode: 'copy'
    // container 'community.wave.seqera.io/library/samtools:1.22--d3d0176a603eb4f8'
    
    input:
    tuple val(sample_id), path(bam)
    
    output:
    tuple val(sample_id), path("${sample_id}.sorted.bam"), emit: sorted_bam
    
    script:
    """
    samtools sort $bam -o ${sample_id}.sorted.bam
    """
}
