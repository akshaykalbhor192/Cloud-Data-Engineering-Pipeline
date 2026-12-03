output "s3_bucket" {
  value = aws_s3_bucket.lake.id
}

output "glue_job_name" {
  value = aws_glue_job.transform.name
}

output "redshift_iam_role_arn" {
  value = aws_iam_role.redshift.arn
}

output "redshift_endpoint" {
  value = aws_redshiftserverless_workgroup.this.endpoint[0].address
}
