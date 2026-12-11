output "listener_queue_url" {
  value = aws_sqs_queue.listener.id
}

output "entities_table_name" {
  value = aws_dynamodb_table.entities.name
}
