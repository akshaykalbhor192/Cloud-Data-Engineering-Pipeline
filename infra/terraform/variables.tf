variable "region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type    = string
  default = "weather-pipeline"
}

variable "redshift_admin_username" {
  type    = string
  default = "admin"
}

variable "redshift_admin_password" {
  type      = string
  sensitive = true
}

variable "redshift_publicly_accessible" {
  description = "Expose the workgroup endpoint so a local Airflow can reach it (also open port 5439 in its security group)."
  type        = bool
  default     = false
}
