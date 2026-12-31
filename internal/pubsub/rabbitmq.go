package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

const (
	SimpleQueue  SimpleQueueType = "transient"
	DurableQueue SimpleQueueType = "durable"
)

type AckType string

var Ack, NackRequeue, NackDiscard AckType = "Ack", "NackRequeue", "NackDiscard"

//var Ack AckType = amqp.Delivery{}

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

	err = ch.PublishWithContext(ctx, exchange, key, false, false, msg)
	if err != nil {
		fmt.Println("error publishing json: ", err)
		return err
	}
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
		autoDelete = true
		exclusive = true
	}
	if queueType == "durable" {
		durable = true
	}

	var letterExch amqp.Table = amqp.Table{"x-dead-letter-exchange": "peril_dlx"}
	queue, err := newCh.QueueDeclare(queueName, durable, autoDelete, exclusive, false, letterExch)
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	err = newCh.QueueBind(queueName, key, exchange, false, nil)
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	return newCh, queue, nil

}

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
) error {
	queueCh, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}

	delivery, err := queueCh.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	go func() {
		for msg := range delivery {
			var jsonMsg T
			err = json.Unmarshal(msg.Body, &jsonMsg)
			if err != nil {
				fmt.Println("invalid msg in delivery body", err)
			}
			ackType := handler(jsonMsg)

			switch ackType {
			case Ack:
				fmt.Println("ack...")
				msg.Ack(false)
			case NackRequeue:
				fmt.Println("nack... requeuing")
				msg.Nack(false, true)
			case NackDiscard:
				fmt.Println("nack... discard")
				msg.Nack(false, false)
			}
			//queueCh.Ack(msg.DeliveryTag, false)
		}

	}()

	return nil
}

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {

	var gobData bytes.Buffer
	enc := gob.NewEncoder(&gobData)

	err := enc.Encode(val)
	if err != nil {
		fmt.Println("error in encoding: ", err)
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	msg := amqp.Publishing{
		ContentType: "application/gob",
		Body:        gobData.Bytes(),
	}

	err = ch.PublishWithContext(ctx, exchange, key, false, false, msg)
	if err != nil {
		fmt.Println("error publishing json: ", err)
		return err
	}
	return nil

}

func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
) error {
	queueCh, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}

	delivery, err := queueCh.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for msg := range delivery {

			msgData := bytes.NewBuffer(msg.Body)

			var gobMsg T
			dec := gob.NewDecoder(msgData)
			err := dec.Decode(&gobMsg)
			if err != nil {
				fmt.Println("invalid msg in delivery body", err)
				continue
			}

			handler(gobMsg)

			ackType := handler(gobMsg)

			switch ackType {
			case Ack:
				fmt.Println("ack...")
				msg.Ack(false)
			case NackRequeue:
				fmt.Println("nack... requeuing")
				msg.Nack(false, true)
			case NackDiscard:
				fmt.Println("nack... discard")
				msg.Nack(false, false)
			}
			queueCh.Ack(msg.DeliveryTag, false)
		}

	}()

	return nil
}

//helper to avoid duplicate code between suscbribejson and subscribegob
// func subscribe[T any](
// 	conn *amqp.Connection,
// 	exchange,
// 	queueName,
// 	key string,
// 	simpleQueueType SimpleQueueType,
// 	handler func(T) Acktype,
// 	unmarshaller func([]byte) (T, error),
// ) error
