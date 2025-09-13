# CLI
nextflow run main.nf -profile docker -resume

# Param-file.json (Change input - optional)
nextflow run -params-file param-files.json main.nf -profile docker -resume

# Clean files
sudo rm -rf ./work/ ./results/ .nextflow

# Link download GRCh38 fasta (Human genome - optional)
https://ftp.ncbi.nlm.nih.gov/genomes/all/GCF/000/001/405/GCF_000001405.26_GRCh38/

Click link GCF_000001405.26_GRCh38_genomic.fna.gz

gunzip GCF_000001405.26_GRCh38_genomic.fna.gz

mv GCF_000001405.26_GRCh38_genomic.fna GRCh38.fa

# Link download fastq (Human genome - optional)
https://drive.google.com/file/d/17agabs3gVeVhUEwdm9xqxBxtkHwRKSTu/view?usp=drive_link
