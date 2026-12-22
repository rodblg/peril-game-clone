package main

import (
	"os/signal"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"

	amqp "github.com/rabbitmq/amqp091-go"

	"fmt"
	"os"
)

func main() {
	fmt.Println("Starting Peril server...")

	rabbitURL := "amqp://guest:guest@localhost:5672/"

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		fmt.Println("err publisher:", err)
	}
	defer conn.Close()

	rabbitCh, err := conn.Channel()
	if err != nil {
		fmt.Println("err publisher:", err)
	}

	playingState := routing.PlayingState{IsPaused: true}

	pubsub.PublishJSON(rabbitCh, routing.ExchangePerilDirect, routing.PauseKey, playingState)

	fmt.Println("Successful connection...")

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan

	fmt.Println()
	fmt.Println("Signal to exit program received...")
	fmt.Println("Closing connection...")
	conn.Close()
}
