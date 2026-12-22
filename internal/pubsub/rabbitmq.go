package pubsub

import (
	"context"
	"encoding/json"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {

	jsonValue, err := json.Marshal(val)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	msg := amqp.Publishing{
		ContentType: "application/json",
		Body:        jsonValue,
	}

	ch.PublishWithContext(ctx, exchange, key, false, false, msg)
	return nil
}
