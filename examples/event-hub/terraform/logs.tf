# Optional (enable_logs): log every event, and every fault separately, to CloudWatch Logs,
# to see what flows through the hub.
locals {
  # The event pattern of each log group.
  log_patterns = {
    events = jsonencode({ detail = { type = [{ "anything-but" = "fault" }] } })
    faults = jsonencode({ detail = { type = ["fault"] } })
  }
  log_groups = { for name, pattern in local.log_patterns : name => pattern if var.enable_logs }
}

resource "aws_cloudwatch_log_group" "hub" {
  for_each          = local.log_groups
  name              = "/aws/events/${local.prefix}-${each.key}"
  retention_in_days = 30
}

resource "aws_cloudwatch_log_resource_policy" "hub" {
  count       = var.enable_logs ? 1 : 0
  policy_name = "${local.prefix}-log"
  policy_document = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = ["delivery.logs.amazonaws.com", "events.amazonaws.com"] }
      Action    = ["logs:CreateLogStream", "logs:PutLogEvents"]
      Resource  = [for g in aws_cloudwatch_log_group.hub : "${g.arn}:*"]
    }]
  })
}

resource "aws_cloudwatch_event_rule" "logs" {
  for_each       = local.log_groups
  name           = "${local.prefix}-log-${each.key}"
  event_bus_name = aws_cloudwatch_event_bus.bus.name
  event_pattern  = each.value
}

resource "aws_cloudwatch_event_target" "logs" {
  for_each       = local.log_groups
  rule           = aws_cloudwatch_event_rule.logs[each.key].name
  event_bus_name = aws_cloudwatch_event_bus.bus.name
  target_id      = "Log"
  arn            = aws_cloudwatch_log_group.hub[each.key].arn
}
