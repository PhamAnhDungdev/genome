#!/usr/bin/env nextflow
params.reads = "data/fastq/*.fastq.gz" 
params.reference = "data/ref/*.fasta"  
params.outdir = "results"

include {indexReference} from './modules/index-reference'
include {bwaAlign} from './modules/bwa-align'
include {samToBam} from './modules/sam-to-bam'
include {sortBam} from './modules/sort-bam'
include {trimFastq} from './modules/trim-fastq'
include { fastQC as fastQC_raw } from './modules/fastqc'
include { fastQC as fastQC_trimmed } from './modules/fastqc'
include {multiQC} from './modules/multiqc'


workflow {
    reads_ch = Channel.fromPath(params.reads)
                      .map { file -> def id = file.getBaseName().replaceFirst(/_1?\.fastq$/, '').replaceFirst(/\.fastq$/, '').replaceFirst(/\.gz$/, '')
                            return [id, file]}.view {v -> "After view ${v}"}
    ref_ch = Channel.fromPath(params.reference)

    indexReference(ref_ch)

    bwaAlign(reads_ch, indexReference.out.bwa_index.collect(), indexReference.out.reference_fasta)

    samToBam(bwaAlign.out.sam)

    sortBam(samToBam.out.bam)

    trimFastq(reads_ch)

    // fastq raw 
    fastQC_raw(reads_ch, "raw")

    //fastq trimmed
    fastQC_trimmed(trimFastq.out.trimmed_reads,"trimmed")

    qc_dirs_ch = fastQC_raw.out.qc_dir.mix(fastQC_trimmed.out.qc_dir).view{v -> "View qc ${v}"}
    multiQC(qc_dirs_ch)
}