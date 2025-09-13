#!/usr/bin/env nextflow

process samToBam {
    tag "$sample_id"
    publishDir "${params.outdir}/bam", mode: 'copy'
    // container 'community.wave.seqera.io/library/samtools:1.22--d3d0176a603eb4f8'
    
    input:
    tuple val(sample_id), path(sam)
    
    output:
    tuple val(sample_id), path("${sample_id}.bam"), emit: bam
    
    script:
    """
    samtools view -b $sam > ${sample_id}.bam
    """
}
