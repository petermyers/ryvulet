variable "subsys" {
  description = "The subsystem whose event hub this is."
  type        = string
  default     = "template"
}

variable "stage" {
  description = "The stage (dev, prd, ...)."
  type        = string
}

variable "region" {
  type    = string
  default = "us-west-2"
}

variable "archive_retention_days" {
  type    = number
  default = 30
}

variable "enable_kinesis" {
  description = "Add a Kinesis stream fed from the bus."
  type        = bool
  default     = false
}

variable "shard_count" {
  type    = number
  default = 1
}

variable "enable_logs" {
  description = "Log every event, and every fault separately, to CloudWatch Logs."
  type        = bool
  default     = false
}

locals {
  service = "${var.subsys}-event-hub"
  prefix  = "${local.service}-${var.stage}"
}
