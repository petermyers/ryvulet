variable "subsys" {
  description = "The subsystem the service belongs to: names it and finds its event hub."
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

variable "log_retention_days" {
  type    = number
  default = 3
}

locals {
  service = "${var.subsys}-bff-service"
  prefix  = "${local.service}-${var.stage}"
  # The event hub's bus (examples/event-hub), found by name, whichever tool deployed it.
  bus_name = "${var.subsys}-event-hub-${var.stage}-bus"
}

data "aws_cloudwatch_event_bus" "hub" {
  name = local.bus_name
}
