# Optional (enable_kinesis): a Kinesis stream fed from the bus, for consumers that want
# ordered, batched, replayable delivery (fromKinesis). Domain events from inside the
# subsystem only.
resource "aws_kinesis_stream" "stream1" {
  count            = var.enable_kinesis ? 1 : 0
  name             = "${local.prefix}-s1"
  shard_count      = var.shard_count
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"
}

resource "aws_iam_role" "bus" {
  count = var.enable_kinesis ? 1 : 0
  name  = "${local.prefix}-bus"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "bus" {
  count = var.enable_kinesis ? 1 : 0
  name  = "${local.prefix}-stream1"
  role  = aws_iam_role.bus[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["kinesis:PutRecord", "kinesis:PutRecords"]
      Resource = aws_kinesis_stream.stream1[0].arn
    }]
  })
}

resource "aws_cloudwatch_event_rule" "stream1" {
  count          = var.enable_kinesis ? 1 : 0
  name           = "${local.prefix}-stream1"
  event_bus_name = aws_cloudwatch_event_bus.bus.name
  event_pattern = jsonencode({
    source = [{ "anything-but" = "external" }]
    detail = { type = [{ "anything-but" = "fault" }] }
  })
}

resource "aws_cloudwatch_event_target" "stream1" {
  count          = var.enable_kinesis ? 1 : 0
  rule           = aws_cloudwatch_event_rule.stream1[0].name
  event_bus_name = aws_cloudwatch_event_bus.bus.name
  target_id      = "Stream1"
  arn            = aws_kinesis_stream.stream1[0].arn
  role_arn       = aws_iam_role.bus[0].arn
  # The record is the domain event itself, which fromKinesis parses.
  input_path = "$.detail"
  kinesis_target {
    partition_key_path = "$.detail.partitionKey"
  }
}
