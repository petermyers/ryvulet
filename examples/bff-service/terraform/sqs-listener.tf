# The bus delivers thing-* events to the listener through this queue.
resource "aws_sqs_queue" "listener" {
  name                       = "${local.prefix}-listener"
  visibility_timeout_seconds = 180 # at least 6x the function timeout
}

resource "aws_cloudwatch_event_rule" "listener" {
  name           = "${local.prefix}-listener"
  event_bus_name = data.aws_cloudwatch_event_bus.hub.name
  event_pattern = jsonencode({
    detail = { type = [{ prefix = "thing-" }] }
  })
}

resource "aws_cloudwatch_event_target" "listener" {
  rule           = aws_cloudwatch_event_rule.listener.name
  event_bus_name = data.aws_cloudwatch_event_bus.hub.name
  target_id      = "Listener"
  arn            = aws_sqs_queue.listener.arn
  # The queue gets the domain event itself, which fromSqsEvent parses.
  input_path = "$.detail"
}

resource "aws_sqs_queue_policy" "listener" {
  queue_url = aws_sqs_queue.listener.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.listener.arn
      Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.listener.arn } }
    }]
  })
}
