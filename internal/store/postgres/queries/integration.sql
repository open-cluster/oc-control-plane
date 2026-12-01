-- name: LastAcceptedDelivery :one
SELECT received_at
FROM webhook_delivery
WHERE org_id = sqlc.arg(org_id)
  AND integration_id = sqlc.arg(integration_id)
ORDER BY received_at DESC, delivery_id DESC
LIMIT 1;
