package pubsub

import (
	"context"
	"encoding/json"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

const (
	SimpleQueue  SimpleQueueType = "transient"
	DurableQueue SimpleQueueType = "durable"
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

func DeclareAndBind(
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
) (*amqp.Channel, amqp.Queue, error) {

	newCh, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	var durable, autoDelete, exclusive bool

	if queueType == "transient" { //Transient and exclusive
		durable = true
		autoDelete = true
		exclusive = true
	}

	queue, err := newCh.QueueDeclare(queueName, durable, autoDelete, exclusive, false, nil)
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	err = newCh.QueueBind(queueName, key, exchange, false, nil)
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	return newCh, queue, nil

}
