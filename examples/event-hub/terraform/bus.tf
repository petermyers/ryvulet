# The bus. Services find it by name: <subsys>-event-hub-<stage>-bus.
resource "aws_cloudwatch_event_bus" "bus" {
  name = "${local.prefix}-bus"
}

# Every domain event (not faults), kept for replay: to rebuild a service's materialized
# views, or to backfill a new service.
resource "aws_cloudwatch_event_archive" "archive" {
  name             = "${local.prefix}-archive"
  event_source_arn = aws_cloudwatch_event_bus.bus.arn
  retention_days   = var.archive_retention_days
  event_pattern = jsonencode({
    detail = { type = [{ "anything-but" = "fault" }] }
  })
}
