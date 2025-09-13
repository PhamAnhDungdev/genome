#!/usr/bin/env nextflow

process indexReference {
    tag "$reference"
    publishDir "${params.outdir}/index", mode: 'copy'
    
    input:
    path reference
    
    output:
    path "${reference.baseName}.*", emit: bwa_index
    path reference, emit: reference_fasta
    
    script:
    """
    bwa-mem2 index $reference
    """
}