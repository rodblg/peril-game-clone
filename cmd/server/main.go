package main

import (
	"os/signal"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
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

	pausePlayingState := routing.PlayingState{IsPaused: true}
	resumePlayingState := routing.PlayingState{IsPaused: false}

	pubsub.PublishJSON(rabbitCh, routing.ExchangePerilDirect, routing.PauseKey, pausePlayingState)

	fmt.Println("Successful connection...")

	gamelog := routing.GameLog{}
	err = pubsub.SubscribeGob(conn, routing.ExchangePerilTopic, "game_logs", "game_logs.*", "durable", handlerLogs(gamelog))
	if err != nil {
		fmt.Println("error in logs subscriber: ", err)
	}

	// _, _, err = pubsub.DeclareAndBind(conn, routing.ExchangePerilTopic, "game_logs", "game_logs.*", "durable")
	// if err != nil {
	// 	fmt.Println("err declaring and binding new queue:", err)
	// }
	fmt.Println()
	gamelogic.PrintServerHelp()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			input := gamelogic.GetInput()

			if len(input) == 0 {
				continue
			}

			switch input[0] {
			case "pause":
				fmt.Println("sending a pause message")
				pubsub.PublishJSON(rabbitCh, routing.ExchangePerilDirect, routing.PauseKey, pausePlayingState)
			case "resume":
				fmt.Println("sending a resume message")
				pubsub.PublishJSON(rabbitCh, routing.ExchangePerilDirect, routing.PauseKey, resumePlayingState)
			case "quit":
				return
			default:
				fmt.Println("couldn't understand command")
			}

		}
	}()
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)

	fmt.Println()

	select {
	case <-signalChan:
		fmt.Println("Signal to exit program received...")
	case <-done:
		fmt.Print("Quit command received")
	}

	fmt.Println()
	fmt.Println("Closing connection...")
}

func handlerLogs(gamelog routing.GameLog) func(routing.GameLog) pubsub.AckType {
	defer fmt.Print("> ")

	return func(gamelog routing.GameLog) pubsub.AckType {
		err := gamelogic.WriteLog(gamelog)
		if err != nil {
			return pubsub.NackDiscard
		}
		return pubsub.Ack
	}
}
