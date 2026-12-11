# The handlers, bundled by bundle.mjs (run it first).
locals {
  functions = toset(["listener", "trigger"])
}

data "archive_file" "fn" {
  for_each    = local.functions
  type        = "zip"
  source_dir  = "${path.module}/.build/${each.key}"
  output_path = "${path.module}/.build/${each.key}.zip"
}

resource "aws_cloudwatch_log_group" "fn" {
  for_each          = local.functions
  name              = "/aws/lambda/${local.prefix}-${each.key}"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "fn" {
  for_each         = local.functions
  function_name    = "${local.prefix}-${each.key}"
  role             = aws_iam_role.lambda.arn
  runtime          = "nodejs26.x"
  architectures    = ["arm64"]
  handler          = "index.handle"
  memory_size      = 1024
  timeout          = 30
  filename         = data.archive_file.fn[each.key].output_path
  source_code_hash = data.archive_file.fn[each.key].output_base64sha256

  environment {
    variables = {
      PROJECT           = local.service
      STAGE             = var.stage
      NODE_OPTIONS      = "--enable-source-maps"
      ENTITY_TABLE_NAME = aws_dynamodb_table.entities.name
      BUS_NAME          = data.aws_cloudwatch_event_bus.hub.name
      BUS_ARN           = data.aws_cloudwatch_event_bus.hub.arn
    }
  }

  depends_on = [aws_cloudwatch_log_group.fn, aws_iam_role_policy_attachment.logs]
}

resource "aws_lambda_event_source_mapping" "listener" {
  function_name    = aws_lambda_function.fn["listener"].arn
  event_source_arn = aws_sqs_queue.listener.arn
  batch_size       = 10
}

resource "aws_lambda_event_source_mapping" "trigger" {
  function_name     = aws_lambda_function.fn["trigger"].arn
  event_source_arn  = aws_dynamodb_table.entities.stream_arn
  starting_position = "TRIM_HORIZON"
  batch_size        = 100
}
