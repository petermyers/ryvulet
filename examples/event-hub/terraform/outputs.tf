output "bus_name" {
  value = aws_cloudwatch_event_bus.bus.name
}

output "bus_arn" {
  value = aws_cloudwatch_event_bus.bus.arn
}

output "stream1_arn" {
  value = var.enable_kinesis ? aws_kinesis_stream.stream1[0].arn : null
}
