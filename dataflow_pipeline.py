import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

class CleanData(beam.DoFn):
    def process(self, element):
        import csv
        row = next(csv.reader([element]))
        if row[1].isdigit():  # keep only valid ages
            yield {
                'name': row[0],
                'age': int(row[1]),
                'email': row[2]
            }

options = PipelineOptions(
    project='testingcloud001',
    runner='DataflowRunner',
    temp_location='gs://div-migration-lab-bucket/temp',
    region = 'us-central1'
    )

with beam.Pipeline(options=options) as p:
    (p
     | 'Read CSV' >> beam.io.ReadFromText('gs://div-migration-lab-bucket/sample_data.csv', skip_header_lines=1)
     | 'Clean Data' >> beam.ParDo(CleanData())
     | 'Write to BQ' >> beam.io.WriteToBigQuery(
         'testingcloud001:div_migration_dataset.div_table',
         write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
         create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
     ))

